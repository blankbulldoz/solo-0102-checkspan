from . import positions, receipts


def _duplicate(intent, prior):
    if prior['target_mark']:
        intent.require_mark_match(prior)
    elif intent.mode == 'target':
        intent.require_target_match(prior)
    else:
        intent.require_match(prior)
    result = {'receipt': prior, 'duplicate': True}
    if prior['target_mode']:
        # A replayed target identity reports the terminal outcome of the original
        # call: a satisfied mark was already met, a real receipt had to write.
        result.update(satisfied=bool(prior['target_mark']), advanced=not prior['target_mark'],
                      target=prior['target_value'],
                      position={'offset_value': prior['offset_value'], 'revision': prior['revision']})
    return result


def confirm(conn, intent, side, epoch):
    # The request name and the position have independent contention scopes.
    conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))', (intent.request_id,))
    prior = receipts.get(conn, intent.request_id)
    if prior:
        return _duplicate(intent, prior)
    position = positions.get(conn, intent.subscription, intent.shard)
    if intent.mode == 'target' and intent.judge_target(position) == 'satisfied':
        covering = receipts.covering(conn, intent.subscription, intent.shard, position['revision'])
        if covering:
            # A met target needs no position lock: it writes a mark whose unique key
            # depends only on this request name, so it never contends with writers.
            return _satisfied(conn, intent, side, epoch, position, covering)
        # The revision moved between the read and the covering lookup.  Fall through
        # to the locking path so the mark is anchored to one consistent position.
    position = positions.lock(conn, intent.subscription, intent.shard)
    if intent.mode == 'target':
        verdict = intent.judge_target(position)
        if verdict == 'satisfied':
            return _satisfied(conn, intent, side, epoch, position)
        revision = verdict
    else:
        revision = intent.advance(position)
    positions.advance(conn, intent.subscription, intent.shard, intent.offset, revision)
    row = {'request_id': intent.request_id, 'subscription': intent.subscription,
           'shard': intent.shard, 'offset_value': intent.offset, 'target_value': intent.offset,
           'revision': revision, 'epoch': epoch, 'origin': side,
           'target_mode': intent.mode == 'target', 'target_mark': False, 'covering_request_id': None}
    result = {'receipt': receipts.save(conn, row, mirror_due=True), 'duplicate': False}
    if intent.mode == 'target':
        result.update(satisfied=False, advanced=True, target=intent.offset,
                      position={'offset_value': intent.offset, 'revision': revision})
    return result


def _satisfied(conn, intent, side, epoch, position, covering=None):
    """Record a verifiable target mark against the confirmation already at the position.

    The mark shares the covering confirmation's revision but owns no revision of its
    own, so it neither advances nor hides the position.  It is mirrored like a real
    confirmation so the identity can be replayed and checked after an authority switch.
    """
    if covering is None:
        covering = receipts.covering(conn, intent.subscription, intent.shard, position['revision'])
    row = {'request_id': intent.request_id, 'subscription': intent.subscription,
           'shard': intent.shard, 'offset_value': position['offset_value'],
           'target_value': intent.offset, 'revision': position['revision'], 'epoch': epoch,
           'origin': side, 'target_mode': True, 'target_mark': True,
           'covering_request_id': covering['request_id'] if covering else None}
    found = {'offset_value': position['offset_value'], 'revision': position['revision']}
    if covering:
        found['covering_request_id'] = covering['request_id']
    return {'receipt': receipts.save(conn, row, mirror_due=True), 'duplicate': False,
            'satisfied': True, 'advanced': False, 'target': intent.offset, 'position': found}
