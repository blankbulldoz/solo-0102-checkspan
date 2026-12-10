from . import positions, receipts


class MirrorConflict(Exception):
    pass


def apply(conn, row):
    prior = receipts.get(conn, row['request_id'])
    if prior is not None:
        if prior != row:
            raise MirrorConflict('receipt_disagreement')
        return False
    current = positions.lock(conn, row['subscription'], row['shard'])
    if row['revision'] != current['revision'] + 1 or row['offset_value'] <= current['offset_value']:
        raise MirrorConflict('position_gap')
    positions.advance(conn, row['subscription'], row['shard'], row['offset_value'], row['revision'])
    receipts.save(conn, row, mirror_due=False)
    return True
