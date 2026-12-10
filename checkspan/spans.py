"""Disjoint completed ranges above a shard's contiguous watermark.

The watermark (``positions.offset_value``) is the only value a consumer may
resume from: it never crosses an unproven gap.  Everything proven complete but
not yet contiguous is kept as a bounded set of disjoint, merged intervals.
The same pure merge logic runs on the authority side and on the mirror side.
"""

# At most this many not-yet-connected completed ranges may be held per shard.
MAX_PENDING_RANGES = 32


class SpanLimit(Exception):
    """Raised when accepting a range would exceed the per-shard fragment cap."""


def absorb(spans, start, end):
    """Merge inclusive integer range ``[start, end]`` into disjoint spans.

    ``spans`` is a sequence of ``(lo, hi)`` pairs sorted by ``lo`` and touching
    no neighbours, all strictly above the watermark.  Returns
    ``(merged, attached)`` where ``attached`` is True when the resulting union
    reaches the watermark boundary (its low edge is 1).  Ranges already covered
    by the watermark never reach this function.
    """
    merged, attached = [], start == 1
    index, total = 0, len(spans)
    while index < total and spans[index][1] + 1 < start:
        merged.append([spans[index][0], spans[index][1]])
        index += 1
    while index < total and spans[index][0] <= end + 1:
        start, end = min(start, spans[index][0]), max(end, spans[index][1])
        if start == 1:
            attached = True
        index += 1
    merged.append([start, end])
    while index < total:
        merged.append([spans[index][0], spans[index][1]])
        index += 1
    return merged, attached


def apply_range(watermark, spans, start, end):
    """Apply a range confirmation to a shard.

    Returns ``(new_watermark, new_spans, moved)``.  A range already covered by
    the watermark does not move anything; callers reject it as
    ``offset_not_forward``.  Raises :class:`SpanLimit` when the shard already
    holds :data:`MAX_PENDING_RANGES` disconnected fragments and the new range
    neither joins one nor extends the contiguous prefix.
    """
    if end <= watermark:
        return watermark, [list(span) for span in spans], False
    if start <= watermark + 1:
        # Reaches the proven boundary (or lands inside the watermark): it
        # extends the contiguous prefix directly and may chain into fragments.
        new_watermark = max(watermark, end)
        kept = []
        for lo, hi in spans:
            if hi <= new_watermark:
                continue
            if lo <= new_watermark + 1:
                new_watermark = max(new_watermark, hi)
            else:
                kept.append([lo, hi])
        return new_watermark, kept, True
    merged, attached = absorb(spans, start, end)
    if attached:
        # Union bridged all the way back to the watermark.
        return merged[0][1], [[lo, hi] for lo, hi in merged[1:]], True
    if len(merged) > MAX_PENDING_RANGES:
        raise SpanLimit(MAX_PENDING_RANGES)
    return watermark, merged, True


def apply_point(watermark, spans, offset):
    """Legacy single-target confirmation semantics."""
    if offset <= watermark:
        return watermark, [list(span) for span in spans], False
    new_watermark = offset
    kept = []
    for lo, hi in spans:
        if hi <= new_watermark:
            continue
        if lo <= new_watermark + 1:
            new_watermark = max(new_watermark, hi)
        else:
            kept.append([lo, hi])
    return new_watermark, kept, True
