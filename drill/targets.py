"""End-to-end target-mode contention drill.

Eight independent clients rotate across four partitions.  Each partition sees at
least ``rounds`` mixed high/low targets.  Latency counts every round trip needed to
reach a terminal result (satisfied or advanced), including any retry after a
revision conflict.  A forward and return switch happen mid-run; a successful
identity is then replayed and must still be verifiable, while changing its target
must be rejected.
"""
import argparse
import json
from time import sleep
from uuid import uuid4

from .client import Client
from .control import cut, reload_policy, wait_mirror
from .observations import require
from .workload import TargetLoad, push, target_intent


def exercise(clients=8, shards=4, rounds=40, period=0.008):
    client = Client()
    run = 'target-' + uuid4().hex[:10]
    origin = client.ok('/span/watch')['routing']['active']
    reload_policy(client, True, quota=32, gap_ms=4)
    load = TargetLoad(Client, run, clients, shards, rounds, period)
    try:
        # Each worker spends rounds * period in the load, so place the two switches
        # inside that window: out and back again, with target calls around both.
        sleep(rounds * period / 3 + 0.05)
        first = cut(client)
        sleep(rounds * period / 3)
        second = cut(client)
    finally:
        records = load.finish()
    require(records, 'no target requests were recorded')
    require(all(op['status'] == 200 for op in records), 'a valid target request failed')

    # A successful target call is replayed after both authority switches with a
    # deliberately stale expected revision.  Target identity ignores it, so the
    # original result must come back unchanged and verifiable, whether the original
    # call had to write or was already met.
    candidates = [op for op in records if op['satisfied'] and not op['duplicate']] + \
        [op for op in records if op['advanced'] and not op['duplicate']]
    replayed, repeat, changed = candidates[0], None, None
    for original in candidates:
        replayed = original
        again = target_intent(original['sent']['subscription'], original['sent']['shard'],
                              original['sent']['request_id'], 10_000, original['sent']['offset'])
        repeat = push(client, again)
        require(repeat['status'] == 200 and repeat['received']['duplicate'] and
                repeat['received']['receipt'] == original['received']['receipt'],
                'successful target identity did not replay across switch')
        require(repeat['received']['satisfied'] == original['satisfied'] and
                repeat['received']['advanced'] == original['advanced'] and
                repeat['received']['receipt']['target_value'] == again['offset'],
                'replayed result is not verifiably the original outcome')
        changed = push(client, again | {'offset': again['offset'] + 1})
        require(changed['status'] == 409 and
                changed['received']['error'] == 'request_identity_conflict',
                'target identity was reused for a new target')
        if original['satisfied']:
            break

    position = client.ok(f"/span/position/{run}/{replayed['sent']['shard']}?limit=100")
    require(position['position']['offset_value'] >= replayed['sent']['offset'],
            'satisfied target is ahead of the authoritative position')

    wait_mirror(client)
    stores = [client.ok('/span/inventory/' + side) for side in ('east', 'west')]
    require(all(store['complete'] for store in stores), 'inventory truncated')
    require(stores[0]['positions'] == stores[1]['positions'], 'positions differ after target drill')
    require(stores[0]['fingerprint'] == stores[1]['fingerprint'],
            'receipt sets differ after target drill')

    durations = sorted(op['ms'] for op in records)
    index = (len(durations) * 95 + 99) // 100 - 1
    p95 = durations[index]
    require(p95 <= 150, f'target p95 {p95}ms exceeds 150ms')
    per_shard, satisfied, advanced, retries = {}, 0, 0, 0
    for op in records:
        per_shard[op['shard']] = per_shard.get(op['shard'], 0) + 1
        if op['satisfied']:
            satisfied += 1
        else:
            advanced += 1
        retries += op['attempts'] - 1
    require(satisfied and advanced, 'mixed high/low targets did not exercise both outcomes')
    require(len(per_shard) == shards and min(per_shard.values()) >= rounds,
            'partitions did not each see the required rounds')

    summary = {'requests': len(records), 'clients': clients, 'shards': len(per_shard),
               'rounds_per_shard': per_shard, 'satisfied': satisfied, 'advanced': advanced,
               'retries': retries, 'failures': 0, 'p95_ms': p95, 'max_ms': durations[-1],
               'high_targets': sum(op['high'] for op in records),
               'low_targets': sum(not op['high'] for op in records),
               'per_side': {side: sum(1 for op in records if op['received']['served_by'] == side)
                            for side in ('east', 'west')},
               'fingerprint': stores[0]['fingerprint']}
    result = {'subscription': run, 'origin': origin, 'summary': summary,
              'promotions': [first, second], 'replay': repeat,
              'target_conflict': changed, 'position': position, 'stores': stores}
    client.close()
    return result


def main():
    parser = argparse.ArgumentParser(description='目标确认争用演练')
    parser.add_argument('--clients', type=int, default=8, choices=range(2, 17), metavar='2..16')
    parser.add_argument('--shards', type=int, default=4, choices=range(1, 17), metavar='1..16')
    parser.add_argument('--rounds', type=int, default=40, choices=range(8, 201), metavar='8..200')
    parser.add_argument('--period-ms', type=float, default=8, metavar='MS')
    print(json.dumps(exercise(args.clients, args.shards, args.rounds, args.period_ms / 1000),
                     ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
