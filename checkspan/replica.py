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
    if row.get('target_mark'):
        # A satisfied mark never owns a revision: it attaches to the position that
        # already met its target.  Rows are delivered in commit order, so the covering
        # confirmation has landed; if it is somehow still absent, leave the message
        # pending rather than move the position twice.
        stored = receipts.covering(conn, row['subscription'], row['shard'], row['revision'])
        if (current['revision'] < row['revision'] or current['offset_value'] < row['target_value']
                or stored is None):
            raise MirrorConflict('position_gap')
        receipts.save(conn, row, mirror_due=False)
        return True
    if row['revision'] != current['revision'] + 1 or row['offset_value'] <= current['offset_value']:
        raise MirrorConflict('position_gap')
    positions.advance(conn, row['subscription'], row['shard'], row['offset_value'], row['revision'])
    receipts.save(conn, row, mirror_due=False)
    return True
