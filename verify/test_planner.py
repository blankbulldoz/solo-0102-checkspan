"""Offline validation of drill/planner.py against the real span state machine."""
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from checkspan import spans  # noqa: E402
from drill.planner import (FIRST_NORMAL, NORMAL_BLOCKS, SHARDS,  # noqa: E402
                           Planner, block_span)


def main():
    planner = Planner('range-test')
    jobs = planner.build()
    gates = planner.gates
    per_shard = defaultdict(int)
    kinds = defaultdict(int)
    for job in jobs:
        per_shard[job.shard] += 1
        kinds[job.kind] += 1

    assert all(per_shard[s] >= 96 for s in range(SHARDS)), dict(per_shard)
    print('per-shard report counts (planned body, replays added at runtime):', dict(per_shard))
    print('job kinds:', dict(kinds))
    assert kinds['overlap'] == SHARDS and kinds['adjacent'] == 2 * SHARDS
    assert kinds['legacy'] == 2 * SHARDS
    assert len(planner.replay_block_preferences()) >= 14

    # The replay gate is reserved even though its jobs are injected at runtime.
    assert 'replay' in gates
    assert gates == sorted(gates, key=gates.index)
    assert all(job.gate in gates for job in jobs)

    # Planned-order replay through the real state machine.
    watermark = {s: 0 for s in range(SHARDS)}
    held = {s: [] for s in range(SHARDS)}
    for gate in gates:
        for job in (j for j in jobs if j.gate == gate):
            payload = job.payload
            if 'offset' in payload:
                watermark[job.shard], held[job.shard], _ = spans.apply_point(
                    watermark[job.shard], held[job.shard], payload['offset'])
            else:
                watermark[job.shard], held[job.shard], _ = spans.apply_range(
                    watermark[job.shard], held[job.shard],
                    payload['range_start'], payload['range_end'])
            assert len(held[job.shard]) < spans.MAX_PENDING_RANGES
    final_block = FIRST_NORMAL + NORMAL_BLOCKS + 2 + 2 - 1
    expected = block_span(final_block)[1]
    assert all(watermark[s] == expected for s in range(SHARDS)), watermark
    assert all(not held[s] for s in range(SHARDS)), held
    print('final watermark:', expected, 'with no residual fragments')

    # Coverage: no gaps and no missing offsets.
    covered = {s: set() for s in range(SHARDS)}
    for job in jobs:
        p = job.payload
        if 'offset' in p:
            covered[job.shard].update(range(1, p['offset'] + 1))
        else:
            covered[job.shard].update(range(p['range_start'], p['range_end'] + 1))
    for shard in range(SHARDS):
        assert covered[shard] == set(range(1, expected + 1)), f'shard {shard} coverage mismatch'
    print('OK: planner yields 96+ reports/shard, full coverage, replay mix and sub-cap fragments')


if __name__ == '__main__':
    main()
