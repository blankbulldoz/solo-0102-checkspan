from . import positions, receipts, rollbacks

STORED = rollbacks.STORED.split(', ')


class MirrorConflict(Exception):
    """A message the candidate cannot apply yet; it stays due and is retried."""


def rewind(conn, row):
    prior = rollbacks.get(conn, row['request_id'])
    if prior is not None:
        if prior != {field: row[field] for field in STORED}:
            raise MirrorConflict('rollback_disagreement')
        return False
    current = positions.lock(conn, row['subscription'], row['shard'])
    # Apply the recorded from/to pair in order.  A reversal that arrives while the
    # candidate still trails it (or already passed it) stays due instead of guessing.
    if row['from_revision'] != current['revision']:
        raise MirrorConflict('position_gap')
    positions.advance(conn, row['subscription'], row['shard'], row['to_offset'], row['to_revision'])
    rollbacks.save(conn, row, mirror_due=False)
    return True


def apply(conn, row):
    prior = receipts.get(conn, row['request_id'])
    if prior is not None:
        if prior != {field.strip(): row[field.strip()] for field in receipts.FIELDS.split(',')}:
            raise MirrorConflict('receipt_disagreement')
        return False
    current = positions.lock(conn, row['subscription'], row['shard'])
    # A confirmation only lands on the exact predecessor revision.  A reversal raises the
    # revision without advancing the offset, so a confirmation issued before it can never
    # satisfy this check and can never re-advance the recovered boundary.
    if row['revision'] != current['revision'] + 1 or row['offset_value'] <= current['offset_value']:
        raise MirrorConflict('position_gap')
    positions.advance(conn, row['subscription'], row['shard'], row['offset_value'], row['revision'])
    receipts.save(conn, row, mirror_due=False)
    return True
