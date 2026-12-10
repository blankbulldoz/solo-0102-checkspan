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
        store = watch['stores'][side]
        return watch if store.get('queued') == 0 and store.get('group_queued', 0) == 0 else None
    return wait_until(ready, 20)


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
