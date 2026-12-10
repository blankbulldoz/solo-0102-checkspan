from math import ceil


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def invariants(records, stores):
    require(all(r['status'] == 200 for r in records), 'unexpected first request failure')
    real = [r['received']['receipt'] for r in records]
    ids = {r['request_id'] for r in real}
    require(len(ids) == len(real), 'duplicate request identity')
    require(len({(r['subscription'], r['shard'], r['revision']) for r in real}) == len(real), 'revision collision')
    require(all(s['complete'] for s in stores), 'inventory truncated')
    require(stores[0]['fingerprint'] == stores[1]['fingerprint'], 'receipt fingerprints differ')
    require(stores[0]['positions'] == stores[1]['positions'], 'positions differ')
    require(stores[0]['rollback_fingerprint'] == stores[1]['rollback_fingerprint'], 'rollback records differ')
    for store in stores:
        seen = {r['request_id']: r for r in store['receipts']}
        require(all(seen.get(r['request_id']) == r for r in real), 'confirmed receipt missing or has changed')
    durations = sorted(r['ms'] for r in records)
    return {'first_attempts': len(real), 'failures': 0, 'missing_receipts': 0, 'identity_collisions': 0,
            'p95_ms': durations[ceil(len(durations) * .95) - 1],
            'p99_ms': durations[ceil(len(durations) * .99) - 1], 'max_ms': durations[-1],
            'per_side': {side: sum(r['origin'] == side for r in real) for side in ('east', 'west')},
            'fingerprint': stores[0]['fingerprint'],
            'rollback_fingerprint': stores[0]['rollback_fingerprint'],
            'rollbacks': len(stores[0]['rollbacks'])}


def window(records, action):
    before, after = action['requested_us'], action['effective_us']
    around = [r for r in records if r['start_us'] <= after + 150000 and r['end_us'] >= before - 150000]
    operation = action['operation']
    return {'requested_us': before, 'effective_us': after,
            'overlap': sum(r['start_us'] <= operation['end_us'] and r['end_us'] >= operation['start_us']
                           for r in records),
            'overlap_at_activation': sum(r['start_us'] <= after and r['end_us'] >= before for r in records),
            'near_before': sum(r['end_us'] < before for r in around),
            'near_after': sum(r['start_us'] > after for r in around),
            'epochs': sorted({r['received']['served_epoch'] for r in around if r['status'] == 200})}


def rollback_windows(probes):
    return {probe['sent']['request_id']: {'requested_us': probe['start_us'], 'effective_us': probe['visible']['end_us'],
                                          'round_trip_ms': probe['ms'], 'visible_ms': probe['visible_ms'],
                                          'from': {'offset': probe['received']['rollback']['from_offset'],
                                                   'revision': probe['received']['rollback']['from_revision']},
                                          'to': {'offset': probe['received']['rollback']['to_offset'],
                                                 'revision': probe['received']['rollback']['to_revision'],
                                                 'offset_value': probe['readback']['position']['offset_value'],
                                                 'revision_seen': probe['readback']['position']['revision']}}
            for probe in probes}
