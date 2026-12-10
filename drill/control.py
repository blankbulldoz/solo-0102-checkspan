from time import monotonic, sleep


def wait_until(check, seconds=10):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        result = check()
        if result:
            return result
        sleep(0.035)
    raise RuntimeError('condition did not become true before deadline')


def reload_policy(client, enabled, quota=32, gap_ms=4):
    state = client.ok('/span/watch')['routing']
    code, data, clock = client.call('/span/reload', {'enabled': enabled, 'quota': quota, 'gap_ms': gap_ms,
                                                   'revision': state['revision']})
    if code != 200:
        raise RuntimeError(f'reload failed: {code} {data}')
    return data | {'operation': clock}


def wait_mirror(client):
    def ready():
        watch = client.ok('/span/watch')
        side = watch['routing']['active']
        stored = watch['stores'][side]
        return watch if stored.get('queued') == 0 and stored.get('rollbacks_due') == 0 else None
    return wait_until(ready, 20)


def rewind(client, subscription, shard, request_id, ceiling):
    """Submit one operator rollback against the position the desk just showed."""
    shown = client.ok(f'/span/position/{subscription}/{shard}')
    position = shown['position']
    body = {'request_id': request_id, 'subscription': subscription, 'shard': shard, 'offset': ceiling,
            'seen_revision': position['revision'], 'seen_offset': position['offset_value'],
            'epoch': shown['served_epoch']}
    code, data, clock = client.call('/span/rewind', body)
    return clock | {'status': code, 'sent': body, 'shown': shown, 'received': data}


def rollback_read(client, subscription, shard, request_id, ceiling):
    """Submit one rollback and read its target back through the public entry, timed."""
    call = rewind(client, subscription, shard, request_id, ceiling)
    deadline = call['start_us'] + 500000
    while True:
        code, body, clock = client.call(f'/span/position/{subscription}/{shard}')
        ready = (code == 200 and call['status'] == 200
                 and body['position']['offset_value'] == ceiling
                 and body['position']['revision'] == call['received']['rollback']['to_revision'])
        if ready or clock['end_us'] > deadline:
            break
        sleep(0.002)
    return call | {'visible': clock, 'readback': body, 'visible': ready,
                   'visible_ms': round((clock['end_us'] - call['start_us']) / 1000, 3)}


def cut(client):
    epoch = client.ok('/span/watch')['routing']['epoch']
    attempts = []

    def try_cut():
        code, body, clock = client.call('/span/promote', {'epoch': epoch})
        attempts.append(clock | {'status': code, 'result': body})
        if code == 200:
            return body
        if code == 409 and body['error'] in ('mirror_behind', 'inflight_busy'):
            return None
        raise RuntimeError(f'cut failed: {code} {body}')

    result = wait_until(try_cut)
    return result | {'attempts': attempts, 'operation': attempts[-1]}
