"""Small operator probes for a running Compose deployment."""
import argparse
import json
from uuid import uuid4

from checkspan.exchange import Exchange

from .client import Client
from .control import reload_policy, rollback_read, wait_mirror, wait_until
from .observations import require
from .workload import intent, push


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
        if case == 'rewind':
            second = push(client, intent(subscription, 0, subscription + ':two', 1, 12))
            require(second['status'] == 200, 'second commit failed')
            reload_policy(client, True)
            probe = rollback_read(client, subscription, 0, subscription + ':rewind', 5)
            saved = probe['received']['rollback']
            require(probe['status'] == 200 and saved['from_offset'] == 12 and saved['from_revision'] == 2,
                    'rollback did not record the observed position')
            require(saved['to_offset'] == 5 and saved['to_revision'] == 3, 'rollback did not land its target revision')
            require(probe['readback']['position'] == {'offset_value': 5, 'revision': 3}, 'rollback not readable')
            require(probe['visible'] and probe['visible_ms'] <= 500, 'rollback not visible within 500ms')
            replay = client.call('/span/rewind', probe['sent'])[:2]
            require(replay[0] == 200 and replay[1]['duplicate'] and replay[1]['rollback'] == saved,
                    'rollback replay changed the record')
            stale = client.call('/span/rewind', probe['sent'] | {'request_id': subscription + ':rewind-late'})[:2]
            require(stale[0] == 409 and stale[1]['error'] == 'position_changed', 'stale rollback was accepted')
            third = push(client, intent(subscription, 0, subscription + ':three', 3, 9))
            require(third['status'] == 200 and third['received']['receipt']['offset_value'] == 9,
                    'new consumer could not resume from the rollback target')
            require(third['received']['receipt']['epoch'] == probe['received']['served_epoch'],
                    'the resumed consumer landed in an unexpected epoch')
            old = push(client, intent(subscription, 0, subscription + ':before', 1, 15))
            require(old['status'] == 409 and old['received']['error'] == 'revision_conflict',
                    'a pre-rollback chain advanced past the reversal')
            wait_mirror(client)
            east, west = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
            require(east['rollback_fingerprint'] == west['rollback_fingerprint'], 'rollback records differ')
            require(east['positions'] == west['positions'], 'positions differ after mirror')
            return {'case': case, 'rollback': saved, 'position': probe['readback']['position'],
                    'receipt': third['received']['receipt'], 'fingerprints':
                    [east['rollback_fingerprint'], west['rollback_fingerprint']]}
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
                                          'catchup', 'delivery', 'inventory', 'reload'))
    print(json.dumps(run(parser.parse_args().case), ensure_ascii=False))


if __name__ == '__main__':
    main()
