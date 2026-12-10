from time import sleep
from uuid import uuid4

from .client import Client
from .control import cut, reload_policy, wait_mirror
from .observations import invariants, require, window
from .workload import Load, intent, push


def exercise(lanes, period):
    client = Client()
    run = 'signal-' + uuid4().hex[:10]
    origin = client.ok('/span/watch')['routing']['active']
    reload_policy(client, False)
    load = Load(Client, run, lanes, period)
    try:
        sleep(.4)
        behind = client.ok('/span/watch')
        rejected = client.call('/span/promote', {'epoch': behind['routing']['epoch']})[:2]
        require(rejected == (409, {'error': 'mirror_behind'}), f'expected behind rejection, got {rejected}')
        enable = reload_policy(client, True)
        sleep(.75)
        first = cut(client)
        sleep(.6)
        tune = reload_policy(client, True, quota=24, gap_ms=8)
        sleep(.5)
        second = cut(client)
        sleep(.25)
    finally:
        records = load.finish()
    require(records and all(row['status'] == 200 for row in records), 'valid writer returned failure')
    first_input = records[0]['sent']
    duplicate = push(client, first_input)
    require(duplicate['status'] == 200 and duplicate['received']['duplicate'] and
            duplicate['received']['receipt'] == records[0]['received']['receipt'], 'unstable duplicate')
    reuse = push(client, first_input | {'offset': first_input['offset'] + 1})
    require(reuse['status'] == 409 and reuse['received']['error'] == 'request_identity_conflict', 'identity was reused')
    conflict = push(client, first_input | {'request_id': run + ':stale'})
    require(conflict['status'] == 409 and conflict['received']['error'] == 'revision_conflict', 'lost revision guard')
    position = client.ok(f"/span/position/{run}/{first_input['shard']}?limit=2")
    require(position['served_by'] == origin and len(position['history']) == 2, 'missing partition history after return')
    wait_mirror(client)
    stores = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
    summary = invariants(records, stores)
    require(summary['p99_ms'] <= 500, 'first-attempt p99 exceeds 500ms')
    require(all(summary['per_side'].values()), 'writes were not confirmed on each authority')
    windows = {key: window(records, action) for key, action in (
        ('mirror_start', enable), ('forward', first), ('reload', tune), ('return', second))}
    require(all(row['near_before'] and row['near_after'] for row in windows.values()), 'client did not run around every control event')
    client.close()
    return {'subscription': run, 'paused_sample': behind, 'windows': windows, 'promotions': [first, second],
            'summary': summary, 'records': records, 'duplicate': duplicate, 'identity_conflict': reuse,
            'revision_conflict': conflict, 'history_sample': position, 'stores': stores}
