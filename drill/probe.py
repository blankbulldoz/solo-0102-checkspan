"""Small operator probes for a running Compose deployment."""
import argparse
import json
from uuid import uuid4

from checkspan.exchange import Exchange

from .client import Client
from .control import reload_policy, wait_mirror, wait_until
from .observations import require
from .workload import intent, push, target_intent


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
        if case == 'target':
            # A target above the position must advance under the conditional guard;
            # a later caller whose target is already met gets a verifiable satisfied
            # result without inventing a new revision.
            position = client.ok(f'/span/position/{subscription}/0')['position']
            require(position == {'offset_value': 8, 'revision': 1}, 'probe seed did not advance')
            elevated = push(client, target_intent(subscription, 0, subscription + ':t3', 1, 14))
            require(elevated['status'] == 200 and elevated['received']['advanced'] and
                    elevated['received']['receipt']['offset_value'] == 14,
                    'unmet target failed to advance')
            low = push(client, target_intent(subscription, 0, subscription + ':t2', 9, 5))
            require(low['status'] == 200 and low['received']['satisfied'] and not low['received']['duplicate'],
                    'already-met target was not satisfied')
            require(low['received']['position']['revision'] == 2, 'satisfied target invented a revision')
            low_position = client.ok(f'/span/position/{subscription}/0')['position']
            require(low_position == {'offset_value': 14, 'revision': 2}, 'satisfied target changed the position')
            # A stale caller whose target is still ahead keeps the revision guard.
            stale = push(client, target_intent(subscription, 0, subscription + ':t4', 1, 20))
            require(stale['status'] == 409 and stale['received']['error'] == 'revision_conflict',
                    'stale target overwrote a later revision')
            require(client.ok(f'/span/position/{subscription}/0')['position']['offset_value'] == 14,
                    'stale target moved the position')
            replay = push(client, target_intent(subscription, 0, subscription + ':t2', 10_000, 5))
            require(replay['status'] == 200 and replay['received']['duplicate'] and
                    replay['received']['satisfied'] and replay['received']['receipt'] == low['received']['receipt'],
                    'satisfied identity was not replayable')
            reuse = push(client, target_intent(subscription, 0, subscription + ':t2', 9, 6))
            require(reuse['status'] == 409 and reuse['received']['error'] == 'request_identity_conflict',
                    'satisfied identity accepted a new target')
            return {'elevated': elevated, 'satisfied': low, 'stale': stale,
                    'replay': replay, 'reuse': reuse, 'position': low_position}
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
    parser.add_argument('case', choices=('confirm', 'duplicate', 'conflict', 'target', 'position', 'history',
                                          'denied', 'catchup', 'delivery', 'inventory', 'reload'))
    print(json.dumps(run(parser.parse_args().case), ensure_ascii=False))


if __name__ == '__main__':
    main()
