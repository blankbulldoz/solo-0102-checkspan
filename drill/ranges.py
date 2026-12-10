"""Concurrent disjoint-range confirmation drill against the live gateway.

Eight producers cross-select shards and report completed ranges through the
single HTTP entry point.  The planner groups work into ordered waves of
consecutive blocks; a wave is fully settled before the next begins, which
structurally bounds disconnected fragments below the server cap while
preserving full out-of-order concurrency inside each wave.

The drill drives an open-gap cutover to the peer database, resumes from the
pre-gap watermark there, fills the gap before cutting back, and finally
reconciles both durable ledgers.
"""
import json
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from threading import Event, Lock
from time import perf_counter
from uuid import uuid4

from checkspan.spans import MAX_PENDING_RANGES

from .client import Client
from .control import cut, reload_policy, wait_mirror
from .observations import require
from .planner import (BASE, BLOCK, FIRST_NORMAL, LEGACY_BLOCKS, NORMAL_BLOCKS, RESEND_BLOCKS,
                      SHARDS, WAVE, Job, Planner, block_span)
from .workload import push


class Scheduler:
    """Runs every job of one gate concurrently, gate by gate in planned order."""

    def __init__(self, make_client, jobs, gates, producers=8):
        self.make_client = make_client
        self.jobs = jobs
        self.gates = gates
        self.producers = producers
        self.queues = {gate: [job for job in jobs if job.gate == gate] for gate in gates}
        self.lock = Lock()
        self.revision = {}                 # (subscription, shard) -> last revision
        self.stop = Event()
        self.clients = []

    def expected_revision(self, key):
        with self.lock:
            return self.revision.get(key, 0)

    def note_revision(self, key, revision):
        with self.lock:
            self.revision[key] = max(revision, self.revision.get(key, 0))

    def producer(self, gate):
        client = self.make_client()
        self.clients.append(client)
        try:
            queue = self.queues[gate]
            while not self.stop.is_set():
                with self.lock:
                    if not queue:
                        return
                    job = queue.pop()
                key = (job.payload['subscription'], job.payload['shard'])
                payload = dict(job.payload)
                if job.kind != 'resend':
                    payload['expected_revision'] = self.expected_revision(key)
                sample = push(client, payload)
                # A competing producer won the revision: refresh and retry the
                # same request identity until the server accepts it.  Replays
                # keep their original revision because the server resolves the
                # stored identity before applying revision guards.
                while (job.kind != 'resend' and sample['status'] == 409
                       and sample['received'].get('error') == 'revision_conflict'):
                    payload['expected_revision'] = self.expected_revision(key)
                    sample = push(client, payload)
                job.record = sample
                if sample['status'] == 200 and not sample['received'].get('duplicate'):
                    self.note_revision(key, sample['received']['receipt']['revision'])
        finally:
            client.close()

    def add_replays(self, replay_jobs):
        self.jobs.extend(replay_jobs)
        self.queues['replay'] = list(replay_jobs)

    def run_gate(self, gate):
        with ThreadPoolExecutor(max_workers=self.producers) as pool:
            futures = [pool.submit(self.producer, gate) for _ in range(self.producers)]
            for future in futures:
                future.result()

    def run_gates(self, gates):
        for gate in gates:
            if self.queues.get(gate):
                self.run_gate(gate)

    def finish(self):
        self.stop.set()
        return [job for job in self.jobs if job.record is not None]


def percentile(samples, pct):
    if not samples:
        return 0.0
    ordered = sorted(samples)
    return ordered[ceil(len(ordered) * pct) - 1]


def exercise():
    client = Client()
    run = 'range-' + uuid4().hex[:10]
    origin = client.ok('/span/watch')['routing']['active']
    reload_policy(client, True)

    planner = Planner(run)
    jobs = planner.build()
    gates = planner.gates
    scheduler = Scheduler(Client, jobs, gates)
    snapshot = {}

    try:
        # Base ranges run alone so every shard has a proven watermark of 100.
        scheduler.run_gate('phaseA-base')
        for shard in range(SHARDS):
            view = client.ok(f'/span/position/{run}/{shard}')
            require(view['position']['offset_value'] == BASE and not view['pending_ranges'],
                    f'shard {shard} base watermark wrong: {view}')

        # Phase A: blocks 0 and 2 land while block 1 (121-140) stays open.
        scheduler.run_gate('phaseA')
        for shard in range(SHARDS):
            view = client.ok(f'/span/position/{run}/{shard}')
            require(view['position']['offset_value'] == BASE + BLOCK, f'phase A watermark wrong: {view}')
            require(view['pending_ranges'] == [list(block_span(2))],
                    f'phase A pending ranges wrong: {view}')
        snapshot['gap_open'] = client.ok('/span/watch')

        # Cut over with the gap still open.  Promotion only succeeds once the
        # mirror has drained, proving the candidate holds the same watermark.
        forward = cut(client)
        active = client.ok('/span/watch')['routing']['active']
        require(active != origin, 'authority did not change on forward cut')
        for shard in range(SHARDS):
            view = client.ok(f'/span/position/{run}/{shard}')
            require(view['position']['offset_value'] == BASE + BLOCK,
                    f'successor lost the pre-gap watermark: {view}')
            require(view['pending_ranges'] == [list(block_span(2))],
                    f'successor lost pending evidence: {view}')

        # Phase C: the successor fills the missing 121-140 block.
        scheduler.run_gate('phaseC')
        for shard in range(SHARDS):
            view = client.ok(f'/span/position/{run}/{shard}')
            joined_end = block_span(2)[1]
            require(view['position']['offset_value'] == joined_end and not view['pending_ranges'],
                    f'gap fill did not converge on successor: {view}')

        # Heavy concurrent body, wave by wave (out-of-order inside each wave).
        wave_gates = [gate for gate in gates if gate.startswith('wave')]
        d_start = perf_counter()
        scheduler.run_gates(wave_gates)

        # Original-request replays: resend the exact body of accepted requests,
        # preferred from deterministic blocks, one RESEND_BLOCKS set per shard.
        preferred = planner.replay_block_preferences()
        replay_jobs = []
        for shard in range(SHARDS):
            accepted = [job for job in jobs
                        if job.shard == shard and job.kind == 'normal'
                        and job.record and job.record['status'] == 200
                        and not job.record['received'].get('duplicate')]
            chosen = [job for job in accepted if job.block in preferred]
            if len(chosen) < RESEND_BLOCKS:
                chosen += [job for job in accepted if job not in chosen]
            for original in chosen[:RESEND_BLOCKS]:
                exact_body = dict(original.record['sent'])
                replay_jobs.append(Job(original.shard, original.request_id, exact_body,
                                       'resend', original.block, 'replay'))
        scheduler.add_replays(replay_jobs)
        scheduler.run_gate('replay')
        d_elapsed = perf_counter() - d_start

        # Cut back only after the gap is closed; both sides must reconcile.
        wait_mirror(client)
        returning = cut(client)
        require(client.ok('/span/watch')['routing']['active'] == origin, 'cutback did not restore origin')

        # Legacy single-offset confirmations still advance positions.
        scheduler.run_gate('phaseE')
    finally:
        scheduler.finish()
        client.close()

    # ---- Evidence and invariants -------------------------------------------
    all_records = [job.record for job in jobs if job.record is not None]
    require(len(all_records) == len(jobs), 'not every planned job was attempted')
    # offset_not_forward is a documented business outcome when a wider or equal
    # range already covered the block; everything else is fatal.
    covered_early = [job for job in jobs
                     if job.record and job.record['status'] == 409
                     and job.record['received'].get('error') == 'offset_not_forward']
    failures = [r for r in all_records
                if r['status'] != 200 and not (r['status'] == 409
                                               and r['received'].get('error') == 'offset_not_forward')]
    require(not failures, f'unexpected failed confirmations: {failures[:3]}')

    per_shard = defaultdict(list)
    kinds = defaultdict(int)
    duplicates = 0
    for job in jobs:
        if job.record is None:
            continue
        kinds[job.kind] += 1
        per_shard[job.shard].append(job)
        if job.record['received'].get('duplicate'):
            duplicates += 1
    require(all(len(per_shard[s]) >= 96 for s in range(SHARDS)),
            {s: len(per_shard[s]) for s in range(SHARDS)})
    require(duplicates == SHARDS * RESEND_BLOCKS, f'expected {SHARDS * RESEND_BLOCKS} replays, got {duplicates}')
    require(kinds['overlap'] == SHARDS and kinds['adjacent'] == 2 * SHARDS
            and kinds['legacy'] == SHARDS * LEGACY_BLOCKS, dict(kinds))

    # End-to-end P95 over the reporting requests (fresh and replay alike).
    latency = [job.record['ms'] for job in jobs if job.record and job.kind != 'base']
    p95 = percentile(latency, .95)
    require(p95 <= 200, f'range report end-to-end P95 {p95}ms exceeds 200ms')
    fresh = [job.record['ms'] for job in jobs
             if job.record and job.record['status'] == 200
             and not job.record['received'].get('duplicate') and job.kind != 'base']

    # Replays returned the original receipt and never consumed a revision.
    for job in jobs:
        if job.kind == 'resend':
            require(job.record['received']['duplicate'], 'replay was not marked duplicate')

    # Both durable ledgers reconcile after the cutback.
    verifier = Client()
    try:
        wait_mirror(verifier)
        stores = [verifier.ok('/span/inventory/' + side) for side in ('east', 'west')]
    finally:
        verifier.close()
    require(all(store['complete'] for store in stores), 'inventory truncated')
    require(stores[0]['fingerprint'] == stores[1]['fingerprint'], 'receipt fingerprints differ after cutback')
    require(stores[0]['positions'] == stores[1]['positions'], 'positions differ after cutback')
    require(stores[0]['pending_ranges'] == stores[1]['pending_ranges'], 'pending ranges differ after cutback')

    final_block = FIRST_NORMAL + NORMAL_BLOCKS + 2 + LEGACY_BLOCKS - 1
    expected_watermark = block_span(final_block)[1]
    check_client = Client()
    try:
        for shard in range(SHARDS):
            view = check_client.ok(f'/span/position/{run}/{shard}')
            require(view['position']['offset_value'] == expected_watermark,
                    f'shard {shard} final watermark {view} != {expected_watermark}')
            require(view['pending_ranges'] == [], f'shard {shard} left fragments: {view}')
    finally:
        check_client.close()

    return {
        'subscription': run,
        'shards': SHARDS,
        'base_offset': BASE,
        'block_size': BLOCK,
        'wave_openings_bound': WAVE,
        'server_span_cap': MAX_PENDING_RANGES,
        'jobs': len(jobs),
        'per_shard_reports': {str(s): len(per_shard[s]) for s in range(SHARDS)},
        'kinds': dict(kinds),
        'replays_duplicate': duplicates,
        'covered_early_409': len(covered_early),
        'p95_ms': round(p95, 3),
        'max_ms': round(max(fresh), 3),
        'phase_d_seconds': round(d_elapsed, 3),
        'cuts': [forward, returning],
        'gap_open_sample': snapshot['gap_open'],
        'final_watermark': expected_watermark,
        'stores': stores,
    }


def main():
    print(json.dumps(exercise(), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
