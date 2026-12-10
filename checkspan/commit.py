from . import positions, receipts


def confirm(conn, intent, side, epoch):
    # The request name and the position have independent contention scopes.
    conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))', (intent.request_id,))
    prior = receipts.get(conn, intent.request_id)
    if prior:
        intent.require_match(prior)
        return {'receipt': prior, 'duplicate': True}
    position = positions.lock(conn, intent.subscription, intent.shard)
    revision = intent.advance(position)
    positions.advance(conn, intent.subscription, intent.shard, intent.offset, revision)
    row = {'request_id': intent.request_id, 'subscription': intent.subscription,
           'shard': intent.shard, 'offset_value': intent.offset, 'revision': revision,
           'epoch': epoch, 'origin': side}
    return {'receipt': receipts.save(conn, row, mirror_due=True), 'duplicate': False}
