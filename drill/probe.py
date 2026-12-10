"""Small operator probes for a running Compose deployment."""
import argparse
import json
from uuid import uuid4

from checkspan.exchange import Exchange

from .client import Client
from .control import reload_policy, wait_mirror, wait_until
from .observations import require
from .workload import intent, push, range_intent


def run_ranges(client, subscription):
    """Short range-confirmation flow: out-of-order ranges, a held gap, replay."""
    base = push(client, range_intent(subscription, 0, subscription + ':base', 0, 1, 100))
    require(base['status'] == 200 and base['received']['receipt']['offset_value'] == 100, 'base range failed')
    first = push(client, range_intent(subscription, 0, subscription + ':r101', 1, 101, 120))
    require(first['status'] == 200 and first['received']['receipt']['offset_value'] == 120, 'first range failed')
    later = push(client, range_intent(subscription, 0, subscription + ':r141', 2, 141, 160))
    require(later['status'] == 200 and later['received']['receipt']['offset_value'] == 120,
            'watermark jumped an open gap')
    view = client.ok(f'/span/position/{subscription}/0')
    require(view['position']['offset_value'] == 120 and view['pending_ranges'] == [[141, 160]],
            'pending range not reported')
    # Exact original-request replay returns the stored receipt without a revision.
    replay = push(client, range_intent(subscription, 0, subscription + ':r141', 2, 141, 160))
    require(replay['status'] == 200 and replay['received']['duplicate']
            and replay['received']['receipt'] == later['received']['receipt'], 'range replay not idempotent')
    # Filling the gap counts the earlier registered range exactly once.
    fill = push(client, range_intent(subscription, 0, subscription + ':gap', 3, 121, 140))
    require(fill['status'] == 200 and fill['received']['receipt']['offset_value'] == 160, 'gap fill failed')
    view = client.ok(f'/span/position/{subscription}/0')
    require(view['position']['offset_value'] == 160 and view['pending_ranges'] == [], 'gap did not close')
    # Legacy single-offset mode on another shard keeps the old contract.
    legacy = push(client, intent(subscription, 1, subscription + ':legacy', 0, 40))
    require(legacy['status'] == 200 and legacy['received']['receipt']['offset_value'] == 40
            and legacy['received']['receipt']['range_start'] is None, 'legacy mode regressed')
    return {'subscription': subscription, 'watermark': 160,
            'replay_revision': replay['received']['receipt']['revision'],
            'fill_revision': fill['received']['receipt']['revision']}


def run(case):
    client = Client()
    subscription = 'probe-' + uuid4().hex[:12]
    first = intent(subscription, 0, subscription + ':one', 0, 8)
    try:
        if case == 'ranges':
            return run_ranges(client, subscription)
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
                                          'catchup', 'delivery', 'inventory', 'reload', 'ranges'))
    print(json.dumps(run(parser.parse_args().case), ensure_ascii=False))


if __name__ == '__main__':
    main()
