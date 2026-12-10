from . import positions, receipts, spans
from .confirmation import RangeIntent
from .errors import Rejection


def confirm(conn, intent, side, epoch):
    # The request name and the position have independent contention scopes.
    conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))', (intent.request_id,))
    prior = receipts.get(conn, intent.request_id)
    if prior:
        intent.require_match(prior)
        return {'receipt': prior, 'duplicate': True}
    position = positions.lock(conn, intent.subscription, intent.shard)
    intent.check_revision(position)
    pending = positions.pending_ranges(conn, intent.subscription, intent.shard)
    if isinstance(intent, RangeIntent):
        try:
            watermark, merged, moved = spans.apply_range(position['offset_value'], pending,
                                                         intent.range_start, intent.range_end)
        except spans.SpanLimit as error:
            raise Rejection('range_capacity_exceeded', limit=error.args[0])
    else:
        watermark, merged, moved = spans.apply_point(position['offset_value'], pending, intent.offset)
    if not moved:
        # Reuse the documented business rejection for non-progressing targets.
        raise Rejection('offset_not_forward', current=position)
    revision = intent.next_revision()
    positions.advance(conn, intent.subscription, intent.shard, watermark, revision)
    positions.replace_ranges(conn, intent.subscription, intent.shard, merged)
    offset_value, range_start, range_end = intent.receipt_offsets(watermark)
    row = {'request_id': intent.request_id, 'subscription': intent.subscription,
           'shard': intent.shard, 'offset_value': offset_value, 'revision': revision,
           'epoch': epoch, 'origin': side, 'range_start': range_start, 'range_end': range_end}
    return {'receipt': receipts.save(conn, row, mirror_due=True), 'duplicate': False}
