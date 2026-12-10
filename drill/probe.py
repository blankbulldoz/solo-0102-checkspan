"""Small operator probes for a running Compose deployment."""
import argparse
import json
from uuid import uuid4

from checkspan.exchange import Exchange

from .client import Client
from .control import reload_policy, wait_mirror, wait_until
from .groupflow import group_body, submit_group
from .observations import require
from .workload import intent, push


def group_probe(client):
    subscription = 'probe-group-' + uuid4().hex[:12]
    body = group_body(subscription, subscription + ':grp2', [(0, 0, 8), (1, 0, 9)])
    first = submit_group(client, body)
    require(first['status'] == 200 and first['received'].get('duplicate') is False,
            f'group submit failed: {first["status"]} {first["received"]}')
    view = first['received']['group']
    require(view['member_count'] == 2 and [m['revision'] for m in view['members']] == [1, 1],
            'group receipt does not show both members at revision 1')
    stored = client.ok('/span/group-receipt/' + body['request_id'])
    require(stored == view, 'group receipt lookup differs from submit receipt')
    again = submit_group(client, body)
    require(again['status'] == 200 and again['received'].get('duplicate') is True and
            again['received']['group'] == view, 'identical group replay did not return same receipt')
    changed = submit_group(client, group_body(subscription, body['request_id'],
                                             [(0, 0, 10), (1, 0, 9)]))
    require(changed['status'] == 409 and changed['received']['error'] == 'request_identity_conflict',
            'same group identity with changed body was accepted')
    stale = submit_group(client, group_body(subscription, subscription + ':bad',
                                            [(0, 0, 20), (2, 0, 21)]))
    require(stale['status'] == 409 and stale['received']['error'] == 'revision_conflict',
            f'stale-member group was accepted: {stale["received"]}')
    code, detail, _ = client.call('/span/group-receipt/' + subscription + ':bad')
    require(code == 404 and detail['error'] == 'unknown_group_receipt', 'failed group receipt persisted')
    snap = client.ok(f'/span/group-position/{subscription}?shards=0,1,2')
    positions = {row['shard']: (row['revision'], row['offset_value']) for row in snap['positions']}
    require(positions == {0: (1, 8), 1: (1, 9), 2: (0, 0)},
            f'failed group left sibling side effects: {positions}')
    reload_policy(client, True)
    wait_mirror(client)
    east, west = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
    require(east['complete'] and west['complete'], 'inventory truncated')
    require(east['group_fingerprint'] == west['group_fingerprint'], 'group fingerprints differ')
    for store in (east, west):
        groups = {group['request_id']: group for group in store['groups']}
        require(groups.get(body['request_id']) == view, 'committed group missing or changed on side')
        receipt_ids = {row['request_id'] for row in store['receipts']}
        for member in view['members']:
            require(member['request_id'] in receipt_ids, 'group member confirmation missing on side')
        require(subscription + ':bad' not in groups, 'failed group left a receipt on side')
    # At-least-once transport redelivery of the WHOLE group envelope must be a
    # no-op: the same group receipt returns and every member stays effective once.
    envelope = {
        'group': {key: view[key] for key in
                  ('request_id', 'subscription', 'body_fingerprint', 'member_count', 'epoch', 'origin')},
        'members': [{'request_id': member['request_id'], 'subscription': subscription,
                     'shard': member['shard'], 'offset_value': member['offset'],
                     'revision': member['revision'], 'epoch': view['epoch'],
                     'origin': view['origin']} for member in view['members']]}
    exchange = Exchange()
    exchange.publish(group_envelopes=[envelope])
    wait_until(lambda: (state := exchange.state())['lag'] == 0 and state['pending'] == 0, 15)
    east2, west2 = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
    for store in (east2, west2):
        groups = {group['request_id']: group for group in store['groups']}
        require(groups.get(body['request_id']) == view, 'group changed after envelope redelivery')
        member_ids = [row['request_id'] for row in store['receipts']
                      if row['request_id'].startswith(body['request_id'] + ':g')]
        require(sorted(member_ids) == sorted(m['request_id'] for m in view['members']),
                'group envelope redelivery duplicated a member')
    return {'case': 'group', 'subscription': subscription, 'group': view,
            'group_fingerprint': east['group_fingerprint'], 'redelivery': 'idempotent'}


def run(case):
    client = Client()
    subscription = 'probe-' + uuid4().hex[:12]
    first = intent(subscription, 0, subscription + ':one', 0, 8)
    try:
        if case == 'reload':
            before = client.ok('/span/watch')['routing']
            after = reload_policy(client, True, quota=16, gap_ms=9)
            status, detail, _ = client.call('/span/reload', {'enabled': False, 'quota': 1, 'gap_ms': 500,
                                                             'revision': before['revision']})
            require(after['epoch'] == before['epoch'] and after['quota'] == 16, 'configuration changed routing')
            require(status == 409 and detail['error'] == 'stale_settings', 'old settings were accepted')
            return after
        if case == 'denied' or case == 'catchup':
            reload_policy(client, False)
        if case == 'group':
            return group_probe(client)
        known = push(client, first)
        require(known['status'] == 200 and not known['received']['duplicate'], 'initial commit failed')
        receipt = known['received']['receipt']
        if case == 'confirm':
            stored = client.ok('/span/receipt/' + first['request_id'])
            require(stored == receipt, 'durable receipt differs')
            return stored
        if case == 'duplicate':
            duplicate = push(client, first)
            require(duplicate['status'] == 200 and duplicate['received']['duplicate'], 'repeat not identified')
            require(duplicate['received']['receipt'] == receipt, 'receipt changed')
            return duplicate
        if case == 'conflict':
            outcomes = [push(client, first | update) for update in (
                {'offset': 9}, {'request_id': subscription + ':stale'},
                {'request_id': subscription + ':back', 'offset': 7, 'expected_revision': 1})]
            require([row['received']['error'] for row in outcomes] ==
                    ['request_identity_conflict', 'revision_conflict', 'offset_not_forward'], 'wrong conflict semantics')
            return outcomes
        if case == 'position' or case == 'history':
            second = push(client, intent(subscription, 0, subscription + ':two', 1, 12))
            require(second['status'] == 200, 'second commit failed')
            position = client.ok(f'/span/position/{subscription}/0?after=1&limit=2')
            require(position['position'] == {'offset_value': 12, 'revision': 2}, 'wrong authoritative position')
            require([r['revision'] for r in position['history']] == [2], 'wrong resumed history')
            return position
        if case == 'denied':
            watch = client.ok('/span/watch')
            status, detail, _ = client.call('/span/promote', {'epoch': watch['routing']['epoch']})
            require(status == 409 and detail['error'] == 'mirror_behind', 'incorrect promotion with missing checkpoint')
            return detail
        reload_policy(client, True)
        wait_mirror(client)
        if case == 'delivery':
            # Reissue an already delivered message using the same transport envelope.
            exchange = Exchange()
            exchange.publish([receipt])
            wait_until(lambda: (state := exchange.state())['lag'] == 0 and state['pending'] == 0)
        east, west = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
        require(east['complete'] and west['complete'] and east['positions'] == west['positions'], 'positions not comparable')
        require(east['fingerprint'] == west['fingerprint'], 'confirmation sets differ')
        require(all([row for row in side['receipts'] if row['request_id'] == first['request_id']] == [receipt]
                    for side in (east, west)), 'receipt lost or duplicated')
        return {'case': case, 'fingerprint': east['fingerprint'], 'receipt': receipt}
    finally:
        if case == 'denied':
            reload_policy(client, True)
        client.close()


def main():
    parser = argparse.ArgumentParser(description='运行指定的线上流程核验')
    parser.add_argument('case', choices=('confirm', 'duplicate', 'conflict', 'position', 'history', 'denied',
                                          'catchup', 'delivery', 'inventory', 'reload', 'group'))
    print(json.dumps(run(parser.parse_args().case), ensure_ascii=False))


if __name__ == '__main__':
    main()
