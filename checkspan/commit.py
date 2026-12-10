from . import groups, positions, receipts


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


def confirm_group(conn, intent, side, epoch):
    # One request identity serializes replays of the same aggregate; member
    # position locks are taken in shard order so overlapping groups cannot deadlock.
    conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))', (intent.request_id,))
    prior = groups.get_group(conn, intent.request_id)
    if prior:
        intent.require_match(prior)
        return {'group': groups.view(conn, prior), 'duplicate': True}

    locked = {member.shard: positions.lock(conn, intent.subscription, member.shard)
              for member in intent.members}
    # Validate every member before any mutation: a single stale revision fails the
    # whole group and the surrounding transaction rolls back every member.
    planned = []
    for ordinal, member in enumerate(intent.members):
        revision = member.check(locked[member.shard])
        planned.append((ordinal, member, revision))

    member_links = []
    for ordinal, member, revision in planned:
        positions.advance(conn, intent.subscription, member.shard, member.offset, revision)
        row = {'request_id': intent.member_request_id(ordinal),
               'subscription': intent.subscription, 'shard': member.shard,
               'offset_value': member.offset, 'revision': revision,
               'epoch': epoch, 'origin': side}
        # Members ride inside the group envelope; their individual outbox flags
        # stay false so the group is mirrored as one atomic unit.
        receipts.save(conn, row, mirror_due=False)
        member_links.append((ordinal, row))

    group_row = {'request_id': intent.request_id, 'subscription': intent.subscription,
                 'body_fingerprint': intent.fingerprint(), 'member_count': len(intent.members),
                 'epoch': epoch, 'origin': side}
    saved = groups.save_group(conn, group_row, mirror_due=True)
    groups.save_members(conn, intent.request_id, member_links)
    return {'group': groups.view(conn, saved), 'duplicate': False}
