from time import sleep
from uuid import uuid4

from .client import Client
from .control import cut, reload_policy, wait_mirror
from .groupflow import GroupDrill
from .observations import invariants, require, window
from .workload import Load, intent, push


def exercise(lanes, period):
    client = Client()
    run = 'signal-' + uuid4().hex[:10]
    origin = client.ok('/span/watch')['routing']['active']
    reload_policy(client, False)
    load = Load(Client, run, lanes, period)
    groups = GroupDrill(client, run)
    try:
        sleep(.4)
        behind = client.ok('/span/watch')
        rejected = client.call('/span/promote', {'epoch': behind['routing']['epoch']})[:2]
        require(rejected == (409, {'error': 'mirror_behind'}), f'expected behind rejection, got {rejected}')
        enable = reload_policy(client, True)
        sleep(.75)

        # Interleave 1: east is authoritative before the forward cut. Four
        # two-partition groups and two eight-partition groups land here, plus
        # the single-snapshot atomic-visibility race.
        groups.wave('before_forward', pairs=4, eights=2)
        groups.visibility_probe()
        wait_mirror(client)
        first = cut(client)
        # Resend an already successful group across the forward cut: the new
        # west authority must return the same group receipt.
        groups.replay(groups.wave_sample('before_forward', 0), 'after_forward_cut')
        sleep(.6)
        tune = reload_policy(client, True, quota=24, gap_ms=8)
        sleep(.5)

        # Interleave 2: west is authoritative between the two cuts.
        groups.wave('between_cuts', pairs=4, eights=2)
        wait_mirror(client)
        second = cut(client)
        # Resend a west-era group across the return cut onto east.
        groups.replay(groups.wave_sample('between_cuts', 0), 'after_return_cut')
        sleep(.25)

        # Interleave 3: east is authoritative again after the return cut.
        groups.wave('after_return', pairs=2, eights=1)
        groups.run_competition()
        wait_mirror(client)
        group_stores = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
        groups.verify_dual_sides(group_stores)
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
    require(summary['p95_ms'] <= 150,
            f'original single-partition first-request P95 {summary["p95_ms"]}ms exceeds 150ms')
    require(all(summary['per_side'].values()), 'writes were not confirmed on each authority')
    require(groups.pair_count >= 8 and groups.eight_count >= 4,
            f'group drill minimums not met: pairs={groups.pair_count}, eights={groups.eight_count}')
    require(groups.competition and groups.competition['loser'] and groups.atom_check,
            'group competition / atomic stale-member check missing')
    require(len(groups.replays) >= 2 and all(r['status'] == 200 for r in groups.replays),
            'cross-cut group replays missing or failed')
    require(groups.dual and groups.dual['groups_verified'] >= groups.pair_count + groups.eight_count,
            'dual-side group once-only verification incomplete')
    windows = {key: window(records, action) for key, action in (
        ('mirror_start', enable), ('forward', first), ('reload', tune), ('return', second))}
    require(all(row['near_before'] and row['near_after'] for row in windows.values()), 'client did not run around every control event')
    client.close()
    return {'subscription': run, 'paused_sample': behind, 'windows': windows, 'promotions': [first, second],
            'summary': summary, 'records': records, 'duplicate': duplicate, 'identity_conflict': reuse,
            'revision_conflict': conflict, 'history_sample': position, 'stores': stores,
            'group_report': groups.report(), 'groups': groups.evidence()}
