"""Deterministic planning for the disjoint-range confirmation drill.

Each shard owns blocks of 20 offsets above the proven base (100).  Phase D work
is divided into ordered *waves* of at most ``WAVE`` consecutive blocks.  Because
the blocks inside a wave are consecutive and begin next to the shard's current
watermark, no completion order can open more than ``WAVE`` disconnected
fragments, and every wave merges fully into the contiguous prefix before the
next wave is dispatched.  Eight producers still cross-select shards and finish
jobs out of order; only wave boundaries are synchronized.
"""
from dataclasses import dataclass, field

SHARDS = 8
BASE = 100
BLOCK = 20
WAVE = 8                  # max disconnected openings per shard, well under the cap of 32
NORMAL_BLOCKS = 86
RESEND_BLOCKS = 14
LEGACY_BLOCKS = 2
FIRST_NORMAL = 3


def block_span(index):
    start = BASE + 1 + index * BLOCK
    return start, start + BLOCK - 1


def wave_of(block):
    return (block - FIRST_NORMAL) // WAVE


@dataclass
class Job:
    shard: int
    request_id: str
    payload: dict
    kind: str = 'normal'          # normal | adjacent | overlap | resend | legacy | base
    block: int = -1
    gate: str = ''
    done: bool = False
    record: object = field(default=None, repr=False)


class Planner:
    def __init__(self, run):
        self.run = run
        self.rid = 0
        self.jobs = []
        self.by_identity = {}
        self.gates = []

    def new_id(self, shard, label):
        self.rid += 1
        return f'{self.run}-s{shard}-{label}-{self.rid}'

    def add(self, shard, payload, kind, block, gate):
        job = Job(shard, payload['request_id'], payload, kind, block, gate)
        self.jobs.append(job)
        self.by_identity[job.request_id] = job
        if gate not in self.gates:
            self.gates.append(gate)
        return job

    def range_payload(self, shard, label, start, end):
        return {'subscription': self.run, 'shard': shard,
                'request_id': self.new_id(shard, label),
                'expected_revision': 0, 'range_start': start, 'range_end': end}

    def base_jobs(self):
        """One proven-base range per shard so recovery starts at offset 100."""
        for shard in range(SHARDS):
            self.add(shard, self.range_payload(shard, 'base', 1, BASE), 'base', -1, 'phaseA-base')

    def gap_jobs(self):
        """Leave block 1 (121-140) open while blocks 0 and 2 land first."""
        for shard in range(SHARDS):
            for block in (0, 2):
                start, end = block_span(block)
                self.add(shard, self.range_payload(shard, f'b{block}', start, end), 'normal', block, 'phaseA')
        for shard in range(SHARDS):
            start, end = block_span(1)
            self.add(shard, self.range_payload(shard, 'gap', start, end), 'normal', 1, 'phaseC')

    def wave_jobs(self):
        """Consecutive-block waves, plus adjacency and overlap variants."""
        last_normal = FIRST_NORMAL + NORMAL_BLOCKS - 1           # block 86
        adjacent_block = last_normal + 1                          # 87
        overlap_block = last_normal + 2                           # 88
        for shard in range(SHARDS):
            for block in range(FIRST_NORMAL, last_normal + 1):
                start, end = block_span(block)
                self.add(shard, self.range_payload(shard, f'b{block}', start, end),
                         'normal', block, f'wave{wave_of(block)}')
            # Adjacent ranges split one block into two touching halves.
            a_start, a_end = block_span(adjacent_block)
            mid = a_start + 9
            self.add(shard, self.range_payload(shard, 'adj-a', a_start, mid),
                     'adjacent', adjacent_block, f'wave{wave_of(adjacent_block)}')
            self.add(shard, self.range_payload(shard, 'adj-b', mid + 1, a_end),
                     'adjacent', adjacent_block, f'wave{wave_of(adjacent_block)}')
            # A base block plus a wider overlapping report.
            o_start, o_end = block_span(overlap_block)
            self.add(shard, self.range_payload(shard, f'b{overlap_block}', o_start, o_end),
                     'normal', overlap_block, f'wave{wave_of(overlap_block)}')
            self.add(shard, self.range_payload(shard, 'ovl', o_start + 4, o_end + 7),
                     'overlap', overlap_block, f'wave{wave_of(overlap_block)}')
        return max(wave_of(b) for b in range(FIRST_NORMAL, overlap_block + 1))

    def replay_block_preferences(self):
        """Deterministic block choices for original-request replays."""
        return {block for block in range(FIRST_NORMAL, FIRST_NORMAL + NORMAL_BLOCKS)
                if (block - FIRST_NORMAL) % 6 == 5}

    def legacy_jobs(self):
        """Legacy single-offset confirmations on the trailing blocks."""
        first_legacy = FIRST_NORMAL + NORMAL_BLOCKS + 2
        for shard in range(SHARDS):
            for offset in range(LEGACY_BLOCKS):
                block = first_legacy + offset
                _, end = block_span(block)
                payload = {'subscription': self.run, 'shard': shard,
                           'request_id': self.new_id(shard, 'legacy'),
                           'expected_revision': 0, 'offset': end}
                self.add(shard, payload, 'legacy', block, 'phaseE')

    def build(self):
        self.base_jobs()
        self.gap_jobs()
        last_wave = self.wave_jobs()
        self.legacy_jobs()
        ordered = ['phaseA-base', 'phaseA', 'phaseC']
        ordered += [f'wave{index}' for index in range(last_wave + 1)]
        ordered += ['replay', 'phaseE']
        self.gates = ordered
        return self.jobs
