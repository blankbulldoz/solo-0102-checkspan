"""Pure state-machine tests for checkspan.spans (run: python3 verify/test_spans.py)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from checkspan import spans  # noqa: E402

failures = []


def check(got, want, label):
    if got != want:
        failures.append(f'{label}: got {got} want {want}')


# --- Scenario from the task statement: watermark 100, fan-out ranges -------
w, s, moved = spans.apply_range(100, [], 101, 120)
check((w, s, moved), (120, [], True), 'first contiguous range advances watermark')
w, s, moved = spans.apply_range(w, s, 141, 160)
check((w, s, moved), (120, [[141, 160]], True), 'disjoint later range stays pending, watermark held at 120')
w, s, moved = spans.apply_range(w, s, 121, 140)
check((w, s, moved), (160, [], True), 'filling 121-140 bridges gap and counts the earlier 141-160 once')

# Out of order: pending fragments first, contiguous prefix later.
w, s, _ = spans.apply_range(100, [], 141, 160)
check((w, s), (100, [[141, 160]]), 'pending fragment with open gap 101-140')
w, s, _ = spans.apply_range(w, s, 101, 120)
check((w, s), (120, [[141, 160]]), 'prefix 101-120 advances only to 120, later range still pending')
w, s, _ = spans.apply_range(w, s, 121, 140)
check((w, s), (160, []), 'final gap fill reaches 160 with no duplicates')

# Adjacent ranges merge; a gap from the virtual watermark keeps them pending.
w, s, _ = spans.apply_range(0, [], 5, 9)
check((w, s), (0, [[5, 9]]), 'range above the virtual zero stays pending')
w, s, _ = spans.apply_range(w, s, 10, 12)
check((w, s), (0, [[5, 12]]), 'adjacent pending ranges merge, watermark still 0')
w, s, _ = spans.apply_range(w, s, 1, 4)
check((w, s), (12, []), 'filling 1-4 bridges to the watermark, counts everything once')

# Overlapping ranges: inside, partial, fully covered.
w, s, _ = spans.apply_range(0, [], 1, 10)
w, s, moved = spans.apply_range(w, s, 5, 8)
check((w, s, moved), (10, [], False), 'fully covered range does not move')
w, s, moved = spans.apply_range(w, s, 8, 14)
check((w, s, moved), (14, [], True), 'overlapping tail extends watermark')
w, s, _ = spans.apply_range(100, [], 200, 210)
w, s, moved = spans.apply_range(w, s, 205, 208)
check((w, s), (100, [[200, 210]]), 'overlap inside pending fragment leaves watermark and spans unchanged')
w, s, moved = spans.apply_range(w, s, 211, 220)
check((w, s, moved), (100, [[200, 220]], True), 'adjacent pending fragments merge')
# Partial overlap across multiple fragments and a gap.
w, s, _ = spans.apply_range(100, [], 150, 160)
w, s, _ = spans.apply_range(w, s, 180, 190)
check(s, [[150, 160], [180, 190]], 'two disjoint fragments held')
w, s, moved = spans.apply_range(w, s, 155, 185)
check((w, s, moved), (100, [[150, 190]], True), 'one report overlaps and merges both fragments')

# Filling a gap that only reaches partway leaves remaining fragments intact.
w, s, _ = spans.apply_range(100, [], 150, 160)
w, s, _ = spans.apply_range(w, s, 180, 190)
w, s, _ = spans.apply_range(w, s, 101, 149)
check((w, s), (160, [[180, 190]]), 'watermark chains through first fragment, second still pending')

# Legacy point confirmations coexist with fragments.
w, s, moved = spans.apply_point(100, [[141, 160]], 120)
check((w, s, moved), (120, [[141, 160]], True), 'legacy point advances watermark, fragment preserved')
w, s, moved = spans.apply_point(w, s, 170)
check((w, s, moved), (170, [], True), 'legacy point jumps the gap and consumes the proven fragment once')
w, s, moved = spans.apply_point(170, [], 170)
check((w, s, moved), (170, [], False), 'legacy point not forward is a no-op')
w, s, moved = spans.apply_range(170, [], 100, 170)
check((w, s, moved), (170, [], False), 'range fully under watermark is a no-op')

# Fragment cap: 32 disconnected ranges, the 33rd is refused unless it merges.
fragments = [[1000 + 100 * i, 1000 + 100 * i + 10] for i in range(spans.MAX_PENDING_RANGES)]
w32, s32, _ = spans.apply_range(0, [], 1, 1)  # watermark 1
for lo, hi in fragments:
    w32, s32, _ = spans.apply_range(w32, s32, lo, hi)
check(len(s32), spans.MAX_PENDING_RANGES, 'cap fragments accepted')
try:
    spans.apply_range(w32, s32, 9000, 9010)
    failures.append('SpanLimit not raised past cap')
except spans.SpanLimit:
    pass
# A 33rd report that joins an existing fragment is still accepted.
w33, s33, moved = spans.apply_range(w32, s32, fragments[0][0] - 1, fragments[0][1] + 1)
check((len(s33), moved), (spans.MAX_PENDING_RANGES, True), 'merging report accepted at cap')
# A report that bridges everything back to the watermark is accepted at cap.
bridge_end = fragments[-1][1]
wb, sb, moved = spans.apply_range(w33, s33, w33 + 1, bridge_end)
check((wb, sb, moved), (bridge_end, [], True), 'gap fill at cap advances through all fragments once')

# Determinism: replay the same sequence must converge to the identical state.
import random  # noqa: E402

rng = random.Random(7)
watermark, held = 0, []
for _ in range(400):
    lo = rng.randrange(1, 500)
    hi = lo + rng.randrange(0, 25)
    try:
        watermark, held, _ = spans.apply_range(watermark, held, lo, hi)
    except spans.SpanLimit:
        continue
replay_w, replay_s = 0, []
rng = random.Random(7)
for _ in range(400):
    lo = rng.randrange(1, 500)
    hi = lo + rng.randrange(0, 25)
    try:
        replay_w, replay_s, _ = spans.apply_range(replay_w, replay_s, lo, hi)
    except spans.SpanLimit:
        continue
check((replay_w, replay_s), (watermark, held), 'replay converges identically')
# Invariant: held spans are disjoint, sorted, above watermark.
prev = watermark
for lo, hi in held:
    if lo <= prev or hi < lo:
        failures.append(f'fragment invariant broken at {lo},{hi} after {prev}')
    prev = hi

if failures:
    print('FAIL')
    for item in failures:
        print(' -', item)
    sys.exit(1)
print(f'OK: all span merge checks passed (final watermark {watermark}, {len(held)} pending)')

# --- Explicit task-statement boundary checks -------------------------------
# Exactly the 101-120 / 141-160 / 121-140 sequence from the request.
w, s, _ = spans.apply_range(100, [], 101, 120)
w, s, _ = spans.apply_range(w, s, 141, 160)
w, s, _ = spans.apply_range(w, s, 121, 140)
assert (w, s) == (160, []), (w, s)
# Integer adjacency: 121 starts immediately after 120, so they connect.
w, s, _ = spans.apply_range(120, [], 121, 130)
assert (w, s) == (130, []), (w, s)
# A one-unit gap keeps the later range pending.
w, s, _ = spans.apply_range(120, [], 122, 130)
assert (w, s) == (120, [[122, 130]]), (w, s)
# Cap boundary: exactly 32 fragments allowed, 33rd refused, merge still works.
held32 = [[1000 + 100 * i, 1000 + 100 * i + 5] for i in range(32)]
w2, s2, _ = spans.apply_range(10, [], 1000, 1005)
for i in range(1, 32):
    w2, s2, _ = spans.apply_range(w2, s2, 1000 + 100 * i, 1000 + 100 * i + 5)
assert len(s2) == 32
try:
    spans.apply_range(w2, s2, 9000, 9005)
    raise SystemExit('cap boundary not enforced')
except spans.SpanLimit:
    pass
print('OK: task-statement sequence, integer adjacency and 32/33 cap boundary verified')

