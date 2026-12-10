from . import positions, receipts, spans
from .receipts import FIELDS


class MirrorConflict(Exception):
    pass


def apply(conn, row):
    prior = receipts.get(conn, row['request_id'])
    if prior is not None:
        identity = [field.strip() for field in FIELDS.split(',')]
        if {field: prior[field] for field in identity} != {field: row[field] for field in identity}:
            raise MirrorConflict('receipt_disagreement')
        return False
    current = positions.lock(conn, row['subscription'], row['shard'])
    # Revisions are still a strictly sequential per-shard ledger.
    if row['revision'] != current['revision'] + 1:
        raise MirrorConflict('position_gap')
    pending = positions.pending_ranges(conn, row['subscription'], row['shard'])
    if row.get('range_start') is not None:
        watermark, merged, moved = spans.apply_range(current['offset_value'], pending,
                                                     row['range_start'], row['range_end'])
        # The receipt's stored watermark must match what the merge produces here.
        if row['offset_value'] != watermark or not moved:
            raise MirrorConflict('position_gap')
    else:
        watermark, merged, moved = spans.apply_point(current['offset_value'], pending, row['offset_value'])
        if not moved:
            raise MirrorConflict('position_gap')
    positions.advance(conn, row['subscription'], row['shard'], watermark, row['revision'])
    positions.replace_ranges(conn, row['subscription'], row['shard'], merged)
    receipts.save(conn, row, mirror_due=False)
    return True
