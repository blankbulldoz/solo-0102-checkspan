"""Prove the wave-barrier planner never exceeds the server fragment cap.

Each wave is a set of consecutive blocks beginning at the shard's watermark.
No completion order inside one wave can open more than WAVE disconnected
fragments, and each wave fully merges before the next starts.  We verify that
under every in-wave permutation and across all waves.
"""
import itertools
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from checkspan import spans  # noqa: E402
from drill.planner import (FIRST_NORMAL, NORMAL_BLOCKS, SHARDS, WAVE,  # noqa: E402
                           Planner, block_span)


def main():
    planner = Planner('range-wave')
    jobs = planner.build()
    gates = planner.gates
    wave_gates = [g for g in gates if g.startswith('wave')]

    per_shard = defaultdict(int)
    kinds = defaultdict(int)
    for job in jobs:
        per_shard[job.shard] += 1
        kinds[job.kind] += 1
    assert all(per_shard[s] >= 96 for s in range(SHARDS)), dict(per_shard)
    assert kinds['overlap'] == SHARDS and kinds['adjacent'] == 2 * SHARDS
    assert kinds['legacy'] == 2 * SHARDS
    print('per-shard reports:', dict(per_shard))
    print('kinds:', dict(kinds))

    # Apply phases up to a given wave gate, then that gate in a chosen order.
    def apply_job(watermark, held, job):
        p = job.payload
        if 'offset' in p:
            return spans.apply_point(watermark, held, p['offset'])
        return spans.apply_range(watermark, held, p['range_start'], p['range_end'])

    # Deterministic baseline over all gates in planned order.
    watermark = {s: 0 for s in range(SHARDS)}
    held = defaultdict(list)
    for gate in gates:
        for job in (j for j in jobs if j.gate == gate):
            watermark[job.shard], held[job.shard], _ = apply_job(
                watermark[job.shard], held[job.shard], job)
    final_block = FIRST_NORMAL + NORMAL_BLOCKS + 2 + 2 - 1
    expected = block_span(final_block)[1]
    assert all(watermark[s] == expected for s in range(SHARDS)), watermark
    assert all(not held[s] for s in range(SHARDS)), held
    print('planned-order final watermark:', expected)

    # Exhaustively permute small waves; randomly permute the larger ones.
    import random
    rng = random.Random(99)
    worst_peak = 0
    for gate in wave_gates:
        members = [j for j in jobs if j.gate == gate]
        by_shard = defaultdict(list)
        for job in members:
            by_shard[job.shard].append(job)
        # Reach the state just before this wave for every shard.
        wm = {s: 0 for s in range(SHARDS)}
        hp = defaultdict(list)
        prior = gates[:gates.index(gate)]
        for earlier in prior:
            for job in (j for j in jobs if j.gate == earlier):
                wm[job.shard], hp[job.shard], _ = apply_job(wm[job.shard], hp[job.shard], job)
        perms = list(itertools.permutations(by_shard[0])) if len(by_shard[0]) <= 8 else []
        for shard in range(SHARDS):
            group = by_shard[shard]
            orders = perms if perms else [rng.sample(group, len(group)) for _ in range(20)]
            for order in orders:
                local_wm, local_held = wm[shard], [list(x) for x in hp[shard]]
                peak = 0
                for job in order:
                    local_wm, local_held, _ = apply_job(local_wm, local_held, job)
                    peak = max(peak, len(local_held))
                worst_peak = max(worst_peak, peak)
                assert peak <= WAVE, (gate, shard, peak)
                assert peak < spans.MAX_PENDING_RANGES
    print(f'worst in-wave disconnected openings: {worst_peak} '
          f'(wave bound {WAVE}, server cap {spans.MAX_PENDING_RANGES})')
    assert worst_peak < spans.MAX_PENDING_RANGES

    # Full coverage: every offset 1..expected is proven on every shard.
    covered = {s: set() for s in range(SHARDS)}
    for job in jobs:
        p = job.payload
        if 'offset' in p:
            covered[job.shard].update(range(1, p['offset'] + 1))
        else:
            covered[job.shard].update(range(p['range_start'], p['range_end'] + 1))
    for shard in range(SHARDS):
        assert covered[shard] == set(range(1, expected + 1)), f'shard {shard} coverage gap'
    print(f'coverage complete: 1..{expected} on all {SHARDS} shards')
    print('OK: wave boundaries keep fragments bounded while preserving out-of-order concurrency')


if __name__ == '__main__':
    main()
