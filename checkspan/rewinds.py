from time import time_ns

from . import positions, rollbacks


def record(conn, intent, side, epoch):
    # The request identity and the partition have independent contention scopes, exactly
    # like confirmations, so a replayed operator command cannot race a fresh one.
    conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))', (intent.request_id,))
    prior = rollbacks.get(conn, intent.request_id)
    if prior:
        intent.require_replay(prior)
        return prior, True
    position = positions.lock(conn, intent.subscription, intent.shard)
    intent.require_visible(position, epoch)
    # A reversal consumes one revision, so the next consumer starts at the target with a
    # strictly higher revision than anything issued before the reversal.
    revision = position['revision'] + 1
    row = {'request_id': intent.request_id, 'subscription': intent.subscription,
           'shard': intent.shard, 'from_offset': position['offset_value'], 'from_revision': position['revision'],
           'to_offset': intent.offset, 'to_revision': revision, 'epoch': epoch, 'origin': side,
           'recorded_us': time_ns() // 1000}
    positions.advance(conn, intent.subscription, intent.shard, intent.offset, revision)
    return rollbacks.save(conn, row, mirror_due=True), False
