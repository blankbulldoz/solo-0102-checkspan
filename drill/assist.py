"""Recovery-pacing drill: low gear versus automatic catch-up.

Both runs start from a paused mirror with 256 confirmations parked in the
authority. The saved rhythm is 8 receipts per batch and 100 ms between
batches. The low-gear run keeps that rhythm. The automatic run lets the
mirror worker borrow a larger batch and drop the gap until the queue drains,
then return to the saved values.

Each run continues with eight clients at roughly 24 receipts per second and a
16-receipt burst every second. During catch-up the exchange is briefly stalled
to prove the backlog survives and lands once. Both runs finish with a loaded
hand-over and hand-back.

The start-time check reads the candidate database directly rather than the
inventory API: the whole drill store may exceed the inventory row limit, and
the parked identities in particular must be found without truncation.
"""

import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from time import monotonic, sleep, time_ns
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row

from checkspan.config import peer
from checkspan.exchange import Exchange

from .client import Client
from .control import cut, reload_policy, wait_mirror, wait_until
from .observations import invariants, require, window
from .workload import intent, push

LANES = 8
RATE = 24
ACCUMULATE = 256
BURST = 16
SAVED = {'quota': 8, 'gap_ms': 100}
STALL_MS = 800
# Interrupt once the catch-up has visibly started; STALL_AFTER_LANDED is less
# than ACCUMULATE so the interruption always lands in the middle of a drain.
STALL_AFTER_LANDED = 128
READY_DEADLINE_MS = 3000
P95_LIMIT_MS = 120
STEADY_S = 2.0
# The authority queue may still hold the in-flight burst; a small residue is
# a safe steady state, but a catch-up-sized backlog is not.
STEADY_BACKLOG = 32


def side_connection(side):
    return psycopg.connect(os.environ[f'SPAN_{side.upper()}'], row_factory=dict_row, connect_timeout=2)


def pending(conn):
    return conn.execute('SELECT count(*) AS waiting FROM confirmations WHERE mirror_due').fetchone()['waiting']


def present(conn, request_ids):
    found = conn.execute('SELECT request_id FROM confirmations WHERE request_id = ANY(%s)',
                         (request_ids,)).fetchall()
    return {row['request_id'] for row in found}


class Fleet:
    """Eight steady lanes plus a once-a-second burst lane."""

    def __init__(self, name, lanes=LANES, rate=RATE, burst=BURST):
        self.name, self.lanes, self.rate, self.burst_size = name, lanes, rate, burst
        self.period = lanes / rate
        self.stop, self.armed, self.quiet = Event(), Event(), Event()
        self.lock, self.records = Lock(), []
        self.pool = ThreadPoolExecutor(max_workers=lanes + 1)
        self.futures = [self.pool.submit(self.lane, shard) for shard in range(lanes)]
        self.futures.append(self.pool.submit(self.bursts, lanes))

    def record(self, sample):
        with self.lock:
            self.records.append(sample)

    def snapshot(self):
        with self.lock:
            return sorted(self.records, key=lambda sample: sample['start_us'])

    def lane(self, shard):
        client, revision, sequence = Client(), 0, 0
        try:
            # Stagger the lanes across the period so input stays smooth rather
            # than arriving in one cluster per period.
            self.stop.wait(self.period * shard / max(1, self.lanes))
            while not self.stop.is_set():
                sequence += 1
                sample = push(client, intent(self.name, shard, f'{self.name}-{shard}:{sequence}',
                                             revision, sequence * 3))
                self.record(sample)
                if sample['status'] == 200:
                    revision = sample['received']['receipt']['revision']
                self.stop.wait(self.period)
        finally:
            client.close()

    def bursts(self, shard):
        client, revision, sequence = Client(), 0, 0
        try:
            self.armed.wait()
            tick = monotonic()
            while not self.stop.is_set() and not self.quiet.is_set():
                for _ in range(self.burst_size):
                    if self.stop.is_set() or self.quiet.is_set():
                        break
                    sequence += 1
                    sample = push(client, intent(self.name, shard, f'{self.name}-burst:{sequence}',
                                                 revision, sequence * 3))
                    self.record(sample)
                    if sample['status'] == 200:
                        revision = sample['received']['receipt']['revision']
                tick += 1.0
                deadline = tick
                while not self.stop.is_set() and not self.quiet.is_set() and monotonic() < deadline:
                    sleep(min(0.05, deadline - monotonic()))
        finally:
            client.close()

    def finish(self):
        self.stop.set()
        self.quiet.set()
        self.pool.shutdown()
        for future in self.futures:
            future.result()
        return self.snapshot()


def latency_summary(records, limit):
    attempts = [r for r in records if r['status'] == 200]
    require(attempts, 'no successful first attempts')
    durations = sorted(r['ms'] for r in attempts)
    firsts = {}
    for record in attempts:
        firsts.setdefault(record['sent']['shard'], record['ms'])
    summary = {'attempts': len(attempts), 'failures': len(records) - len(attempts),
               'p95_ms': durations[-(-len(durations) * 95 // 100) - 1],
               'p99_ms': durations[-(-len(durations) * 99 // 100) - 1],
               'max_ms': durations[-1], 'first_lane_ms': sorted(firsts.values())}
    require(summary['failures'] == 0, 'a first attempt failed')
    if limit is not None:
        require(summary['p95_ms'] <= limit, f'first-attempt p95 {summary["p95_ms"]}ms exceeds {limit}ms')
    return summary


def stall(exchange, origin, milliseconds):
    """Pause message transport without stopping the authority.

    The two samples are taken inside the pause window, so they show what the
    interruption itself parked in the authority queue. Landing continues after
    the pause expires; the drain checks below prove that.
    """
    exchange.bus.client_pause(milliseconds, all=True)
    started = time_ns() // 1000
    sleep(milliseconds * 0.5 / 1000)
    with side_connection(origin) as source:
        midway = pending(source)
    sleep(milliseconds * 0.4 / 1000)
    with side_connection(origin) as source:
        held = pending(source)
    sleep(milliseconds * 0.1 / 1000 + 0.05)
    return {'requested_us': started, 'duration_ms': milliseconds,
            'backlog_midway': midway, 'backlog_during_ms': held}


def hold_steady(client, seconds):
    """Keep sampling the worker's reported rhythm for a fixed window."""
    samples, deadline = [], monotonic() + seconds
    while monotonic() < deadline:
        watch = client.ok('/span/watch')
        samples.append(watch['pace'])
        sleep(0.1)
    return samples


def replay(exchange, client, record):
    """Re-send one landed identity over the stream; nothing may change.

    A stalled transport leaves delivered-but-unacknowledged messages that the
    worker reads again on resume. Replaying a finished receipt is the strongest
    cheap check that the same identity still lands only once.
    """
    request_id = record['sent']['request_id']
    holder = record['received']['served_by']
    sides = {side: client.ok('/span/inventory/' + side) for side in ('east', 'west')}
    before = {side: entry['fingerprint'] for side, entry in sides.items()}
    with side_connection(holder) as conn:
        row = conn.execute('SELECT request_id, subscription, shard, offset_value, revision, epoch, origin '
                           'FROM confirmations WHERE request_id=%s', (request_id,)).fetchone()
    require(row is not None, 'replayed identity is not durable on its authority')
    exchange.publish([row])
    wait_until(lambda: exchange.state()['lag'] == 0 and exchange.state()['pending'] == 0, 10)
    sleep(0.2)
    after = {side: client.ok('/span/inventory/' + side) for side in ('east', 'west')}
    require({side: entry['fingerprint'] for side, entry in after.items()} == before,
            'replayed identity changed the receipt set')
    for side, store in after.items():
        require([entry for entry in store['receipts'] if entry['request_id'] == request_id] == [row],
                f'replayed identity was landed twice or altered on {side}')
    return {'request_id': request_id, 'receipts_unchanged': True, 'positions_unchanged': True}


def exercise(mode, lanes=LANES, rate=RATE):
    """Run one pacing rehearsal: mode is 'manual' (low gear) or 'auto'."""
    client = Client()
    run = 'assist-' + uuid4().hex[:10]
    origin = client.ok('/span/watch')['routing']['active']
    candidate = peer(origin)
    try:
        reload_policy(client, False, **SAVED, assist=(mode == 'auto'))
        baseline = client.ok('/span/watch')['stores'][origin]['receipts']
        fleet = Fleet(run, lanes, rate)
        try:
            wait_until(lambda: client.ok('/span/watch')['stores'][origin]['receipts'] >= baseline + ACCUMULATE, 25)
            sleep(0.2)
            parked = fleet.snapshot()
            require(len(parked) >= ACCUMULATE, f'only {len(parked)} confirmations parked')
            require(all(sample['status'] == 200 for sample in parked), 'parked confirmation failed')
            start_ids = [sample['sent']['request_id'] for sample in parked]
            # Parked identities must not already exist on the candidate; otherwise
            # a stall that caught the very first landing would look like success.
            with side_connection(candidate) as replica:
                require(not present(replica, start_ids), 'candidate already held parked identities')
            recovery = reload_policy(client, True, **SAVED, assist=(mode == 'auto'))
            started = recovery['effective_us']
            fleet.armed.set()

            # Let recovery begin, then stall transport briefly so the resumed
            # drain is observed rather than a stall before the first landing.
            progress = []
            with side_connection(candidate) as replica:
                while len(present(replica, start_ids)) < STALL_AFTER_LANDED:
                    require(time_ns() // 1000 - started < 3_000_000, 'recovery never started landing')
                    sleep(0.02)
            interruption = stall(Exchange(), origin, STALL_MS)

            with side_connection(candidate) as replica:
                while True:
                    found = present(replica, start_ids)
                    elapsed = (time_ns() // 1000 - started) // 1000
                    progress.append({'after_ms': elapsed, 'landed': len(found)})
                    if len(found) == len(start_ids):
                        break
                    require(elapsed < READY_DEADLINE_MS + 10000, 'candidate never caught up')
                    sleep(0.05)
            ready_ms = (time_ns() // 1000 - started) // 1000

            def drained():
                with side_connection(origin) as source:
                    return pending(source) == 0
            wait_until(drained, 25)
            catchup_ms = (time_ns() // 1000 - started) // 1000

            # The fleet keeps its full rhythm, burst included, while the desk
            # confirms the worker has settled back to the saved pace.
            steady = hold_steady(client, STEADY_S)
            with side_connection(origin) as source:
                steady_backlog = pending(source)
            require(steady_backlog <= STEADY_BACKLOG,
                    f'{steady_backlog} confirmations still queued after {STEADY_S}s of steady input')
            before_cut = client.ok('/span/watch')['pace']
            forward = cut(client)
            sleep(0.5)
            back = cut(client)
            sleep(0.5)
        finally:
            records = fleet.finish()

        wait_mirror(client)
        stores = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
        summary = invariants(records, stores)
        require(summary['per_side'][origin], 'no confirmations landed on the starting authority')
        require(summary['per_side'][candidate], 'no confirmations landed on the candidate')
        windows = {'forward': window(records, forward), 'return': window(records, back)}
        require(all(row['near_before'] and row['near_after'] for row in windows.values()),
                'client did not run around the hand-over')
        require(client.ok('/span/watch')['routing']['active'] == origin, 'hand-back did not return authority')
        replay_check = replay(Exchange(), client, records[0])

        latencies = latency_summary(records, P95_LIMIT_MS if mode == 'auto' else None)
        if mode == 'auto':
            require(ready_ms <= READY_DEADLINE_MS, f'candidate took {ready_ms}ms to expose all parked requests')
            require(latencies['p95_ms'] <= P95_LIMIT_MS, 'automatic recovery slowed first attempts')
        require(interruption['backlog_midway'] > 0 and interruption['backlog_during_ms'] > 0,
                'transport stall did not leave a backlog')
        require(any(sample['mode'] == 'steady' for sample in steady), 'no steady sample after catch-up')
        last = steady[-1]
        if mode == 'auto':
            require(last['mode'] != 'catchup', f'rhythm stayed in catch-up after the backlog drained: {last}')
        require(last['effective_quota'] == SAVED['quota'] and last['effective_gap_ms'] == SAVED['gap_ms'],
                f'saved rhythm not restored: {last}')
        require(last['saved_quota'] == SAVED['quota'] and last['saved_gap_ms'] == SAVED['gap_ms'],
                'saved rhythm is not queryable')
        changes = [change for change in last.get('changes', []) if change['at_us'] >= started]
        if mode == 'auto':
            require(any(change['mode'] == 'catchup' for change in changes),
                    'no catch-up was reported to the desk after recovery began')
            require(any(change['mode'] == 'steady' and change.get('from') == 'catchup'
                        for change in changes),
                    'no return to steady was reported to the desk after catch-up')
        elif changes:
            require(not any(change['mode'] == 'catchup' for change in changes),
                    'low gear was reported as automatic catch-up')
        return {'mode': mode, 'subscription': run, 'authority': origin, 'candidate': candidate,
                'parked': len(parked), 'saved': SAVED, 'recovery': recovery, 'ready_ms': ready_ms,
                'ready_progress': progress[-4:], 'candidate_all_present': True,
                'interruption': interruption,
                'catchup_ms': catchup_ms, 'steady_window_s': STEADY_S, 'steady_backlog': steady_backlog,
                'steady_samples': [{'mode': s['mode'], 'backlog': s['backlog'],
                                    'effective_quota': s['effective_quota'],
                                    'effective_gap_ms': s['effective_gap_ms'],
                                    'saved_quota': s.get('saved_quota'),
                                    'saved_gap_ms': s.get('saved_gap_ms')} for s in steady],
                'steady_before_handover': before_cut,
                'transitions': changes, 'latency': latencies, 'replay': replay_check,
                'windows': windows, 'summary': summary, 'stores': stores}
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description='镜写恢复节奏演练')
    parser.add_argument('--mode', choices=('manual', 'auto', 'both'), default='both')
    parser.add_argument('--lanes', type=int, default=LANES, choices=range(2, 17), metavar='2..16')
    parser.add_argument('--rate', type=int, default=RATE, choices=range(8, 121), metavar='8..120',
                        help='confirmations per second across all lanes')
    parser.add_argument('--evidence', action='store_true', help='输出双侧账项等完整证据')
    options = parser.parse_args()
    modes = ('manual', 'auto') if options.mode == 'both' else (options.mode,)
    results = [exercise(mode, options.lanes, options.rate) for mode in modes]
    if not options.evidence:
        results = [{key: result[key] for key in
                    ('mode', 'subscription', 'parked', 'ready_ms', 'catchup_ms', 'latency',
                     'steady_samples', 'steady_backlog', 'interruption', 'replay', 'summary', 'windows')}
                   for result in results]
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
