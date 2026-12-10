from . import groups, positions, receipts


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


def apply_group(conn, envelope):
    group = envelope['group']
    members = envelope['members']
    prior = groups.get_group(conn, group['request_id'])
    if prior is not None:
        # The aggregate is the idempotency unit: a redelivered group must verify
        # against the stored receipt and never advance any member twice.
        stored = groups.view(conn, prior)
        incoming = {'request_id': group['request_id'], 'subscription': group['subscription'],
                    'body_fingerprint': group['body_fingerprint'],
                    'member_count': group['member_count'], 'epoch': group['epoch'],
                    'origin': group['origin'],
                    'members': [{'request_id': m['request_id'], 'shard': m['shard'],
                                 'expected_revision': m['revision'] - 1,
                                 'revision': m['revision'], 'offset': m['offset_value']}
                                for m in sorted(members, key=lambda m: m['shard'])]}
        if stored != incoming:
            raise MirrorConflict('group_receipt_disagreement')
        return False
    # Lock every member shard in canonical order and validate the whole set
    # before writing anything; one gap rejects the entire group transaction.
    ordered = sorted(members, key=lambda row: row['shard'])
    currents = {row['shard']: positions.lock(conn, row['subscription'], row['shard'])
                for row in ordered}
    for row in ordered:
        current = currents[row['shard']]
        if row['revision'] != current['revision'] + 1 or \
                row['offset_value'] <= current['offset_value']:
            raise MirrorConflict('group_position_gap')
    for row in ordered:
        positions.advance(conn, row['subscription'], row['shard'],
                          row['offset_value'], row['revision'])
        receipts.save(conn, row, mirror_due=False)
    groups.save_group(conn, {key: group[key] for key in groups.GROUP_FIELDS.split(', ')},
                      mirror_due=False)
    links = [(ordinal, row) for ordinal, row in enumerate(ordered)]
    groups.save_members(conn, group['request_id'], links)
    return True
