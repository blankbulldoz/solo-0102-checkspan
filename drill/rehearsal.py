from time import sleep
from uuid import uuid4

from .client import Client
from .control import cut, reload_policy, rollback_read, wait_mirror
from .observations import invariants, require, rollback_windows, window
from .workload import Load, push

REWOUND = (0, 1, 2, 3)
NORMAL = (4, 5, 6, 7)
CEILING = 80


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
        sleep(.2)

        # Freeze the four operator lanes while their boundaries sit far above the ceiling.
        held = load.hold(REWOUND)
        require(all(row['revision'] >= 30 and row['offset'] > CEILING for row in held),
                f'lanes did not reach the rollback band: {held}')
        # One confirmation body fixed before the rollback; it is delivered only after the
        # return takeover, so its consumer never saw the reversal.
        stale = load.held_intent(REWOUND[0], 3)
        probes = [rollback_read(client, run, shard, f'{run}-rewind-{shard}:1', CEILING) for shard in REWOUND]
        for probe, row in zip(probes, held):
            saved = probe['received']['rollback']
            require(saved['from_offset'] == row['offset'] and saved['from_revision'] == row['revision'],
                    'rollback did not start from the position the desk showed')
            require(saved['to_offset'] == CEILING and saved['to_revision'] == row['revision'] + 1,
                    'rollback did not land one revision past the ceiling')
            require(probe['readback']['position'] == {'offset_value': CEILING,
                                                      'revision': saved['to_revision']},
                    'read-back boundary is not the submitted target')
            require(probe['visible'] and probe['visible_ms'] <= 500, 'rollback not visible within 500ms')
            recorded = client.ok('/span/rollback/' + saved['request_id'])
            require(recorded == saved, 'the durable rollback record does not match the response')

        # A repeated command returns its own record; stale desk snapshots cannot move again.
        again = client.call('/span/rewind', probes[0]['sent'])[:2]
        require(again[0] == 200 and again[1]['duplicate'] and
                again[1]['rollback'] == probes[0]['received']['rollback'], 'rollback replay changed the record')
        stale_page = client.call('/span/rewind', probes[1]['sent'] |
                                 {'request_id': f'{run}-rewind-{REWOUND[1]}:old'})[:2]
        require(stale_page[0] == 409 and stale_page[1]['error'] == 'position_changed',
                'a stale desk snapshot was allowed to rewind again')
        now = client.ok(f'/span/position/{run}/{REWOUND[2]}')
        ahead = client.call('/span/rewind', probes[2]['sent'] |
                            {'request_id': f'{run}-rewind-{REWOUND[2]}:up', 'offset': 200,
                             'seen_revision': now['position']['revision'],
                             'seen_offset': now['position']['offset_value']})[:2]
        require(ahead[0] == 409 and ahead[1]['error'] == 'offset_not_backward', 'forward rewind was accepted')

        # Requests that succeeded before the rollback keep their original receipt afterwards.
        for shard in REWOUND:
            for record in [r for r in load.lanes[shard].records if r['status'] == 200][::7]:
                replay = push(client, record['sent'])
                require(replay['status'] == 200 and replay['received']['duplicate'] and
                        replay['received']['receipt'] == record['received']['receipt'],
                        'pre-rollback receipt was not replayed')
        for shard in NORMAL:
            for record in load.lanes[shard].records[:2]:
                replay = push(client, record['sent'])
                require(replay['received']['receipt'] == record['received']['receipt'],
                        'normal lane receipt changed')

        sleep(.5)
        tune = reload_policy(client, True, quota=24, gap_ms=8)
        sleep(.4)
        second = cut(client)
        sleep(.15)

        # The pre-rollback confirmation finally arrives, after the other side took over.
        late = push(client, stale)
        handed_over = client.ok(f'/span/position/{run}/{REWOUND[0]}')
        require(late['status'] == 409 and late['received']['error'] == 'revision_conflict',
                f'a late pre-rollback confirmation was accepted: {late["received"]}')
        require(handed_over['position']['offset_value'] >= CEILING and
                handed_over['position']['revision'] == probes[0]['received']['rollback']['to_revision'],
                'a late pre-rollback confirmation moved the post-rollback recovery position')

        # This round's new consumers rebuild each rewound partition from 80.
        targets = {shard: probes[index]['received']['rollback']['to_revision']
                   for index, shard in enumerate(REWOUND)}
        for shard in REWOUND:
            load.restart_lane(shard, targets[shard], CEILING, tag='r')
        sleep(.6)
        resumed = [client.ok(f'/span/position/{run}/{shard}') for shard in REWOUND]
        require(all(row['position']['offset_value'] > CEILING and
                    row['position']['revision'] > targets[shard]
                    for shard, row in zip(REWOUND, resumed)),
                'the new consumer did not confirm from the rollback target')
        sleep(.25)
    finally:
        records = load.finish()
    require(records and all(row['status'] == 200 for row in records), 'valid writer returned failure')
    first_input = records[0]['sent']
    duplicate = push(client, first_input)
    require(duplicate['status'] == 200 and duplicate['received']['duplicate'] and
            duplicate['received']['receipt'] == records[0]['received']['receipt'], 'unstable duplicate')
    reuse = push(client, first_input | {'offset': first_input['offset'] + 1})
    require(reuse['status'] == 409 and reuse['received']['error'] == 'request_identity_conflict',
            'identity was reused')
    conflict = push(client, first_input | {'request_id': run + ':stale'})
    require(conflict['status'] == 409 and conflict['received']['error'] == 'revision_conflict',
            'lost revision guard')
    position = client.ok(f"/span/position/{run}/{first_input['shard']}?limit=2")
    require(position['served_by'] == origin and len(position['history']) == 2,
            'missing partition history after return')
    wait_mirror(client)
    stores = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
    summary = invariants(records, stores)
    require(summary['p99_ms'] <= 500, 'first-attempt p99 exceeds 500ms')
    require(all(summary['per_side'].values()), 'writes were not confirmed on each authority')
    final = [client.ok(f'/span/position/{run}/{shard}') for shard in REWOUND]
    require(all(row['position']['offset_value'] >= CEILING and len(row['rollbacks']) == 1 for row in final),
            'the rewound partitions lost their recovery state')
    require(all(row['rollbacks'][0]['request_id'] == f'{run}-rewind-{shard}:1'
                for shard, row in zip(REWOUND, final)), 'rollback records are incomplete')
    require(all(row['rollbacks'][0]['from_offset'] == held[index]['offset'] and
                row['rollbacks'][0]['from_revision'] == held[index]['revision']
                for index, row in enumerate(final)),
            'a rollback record lost its original position')
    windows = {key: window(records, action) for key, action in (
        ('mirror_start', enable), ('forward', first), ('reload', tune), ('return', second))}
    require(all(row['near_before'] and row['near_after'] for row in windows.values()),
            'client did not run around every control event')
    require(all(probe['visible_ms'] <= 500 for probe in probes), 'a rollback was not visible within 500 ms')
    client.close()
    return {'subscription': run, 'paused_sample': behind, 'held': held, 'probes': probes, 'late': late,
            'handover_position': handed_over['position'], 'resumed_positions': resumed,
            'rollback_checks': rollback_windows(probes), 'windows': windows,
            'promotions': [first, second], 'summary': summary, 'records': records,
            'duplicate': duplicate, 'identity_conflict': reuse, 'revision_conflict': conflict,
            'history_sample': position, 'final_positions': final, 'stores': stores}
