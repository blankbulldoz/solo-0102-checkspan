"""Eight-producer concurrency stress over the real HTTP handler on SQLite.

Mirrors the drill's producer/revision-retry strategy against the in-process
gateway, proving concurrent range reports converge with correct revisions and
no fragment-cap violation, and reports the request P95.
"""
import http.client
import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from harness import FakeStores  # noqa: E402
from checkspan.api import API  # noqa: E402
from checkspan.gate import Gate  # noqa: E402
from checkspan.httpwire import Handler  # noqa: E402
from checkspan.service import Service  # noqa: E402
from checkspan.switch import Routing  # noqa: E402
from test_http import StubBoard, StubExchange  # noqa: E402

SHARDS = 8
BASE = 100
BLOCK = 20
BLOCKS = 24


def main():
    stores = FakeStores()
    route = Routing(stores, StubBoard(), Gate())
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.api = API(Service(route), StubExchange())
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    sub = 'stress'
    revisions = {shard: 0 for shard in range(SHARDS)}
    lock = threading.Lock()
    latencies = []

    def conn():
        return http.client.HTTPConnection(host, port, timeout=5)

    def confirm(client, payload):
        client.request('POST', '/span/confirm', json.dumps(payload),
                       {'Content-Type': 'application/json'})
        resp = client.getresponse()
        return resp.status, json.loads(resp.read())

    # Proven base per shard.
    seed = conn()
    for shard in range(SHARDS):
        code, body = confirm(seed, {'request_id': f'{sub}-base-{shard}', 'subscription': sub, 'shard': shard,
                                    'expected_revision': 0, 'range_start': 1, 'range_end': BASE})
        assert code == 200, body
        revisions[shard] = body['receipt']['revision']
    seed.close()

    # Build consecutive blocks per shard and dispatch across producers.
    jobs = []
    for shard in range(SHARDS):
        for block in range(BLOCKS):
            start = BASE + 1 + block * BLOCK
            jobs.append((shard, block, start, start + BLOCK - 1))
    errors = []

    def producer(batch):
        client = conn()
        try:
            for shard, block, start, end in batch:
                rid = f'{sub}-s{shard}-b{block}'
                attempt = 0
                while True:
                    with lock:
                        expected = revisions[shard]
                    t0 = time.perf_counter()
                    code, body = confirm(client, {'request_id': rid, 'subscription': sub, 'shard': shard,
                                                   'expected_revision': expected,
                                                   'range_start': start, 'range_end': end})
                    dt = (time.perf_counter() - t0) * 1000
                    if code == 200:
                        with lock:
                            revisions[shard] = max(revisions[shard], body['receipt']['revision'])
                            latencies.append(dt)
                        break
                    if code == 409 and body.get('error') == 'revision_conflict':
                        # Bounded client backoff, like a real consumer.
                        time.sleep(0.002 * (attempt + 1))
                        attempt += 1
                        continue
                    errors.append((rid, code, body))
                    break
        finally:
            client.close()

    # Round-robin jobs across producers so every producer touches every shard
    # (cross-select); per-shard ordering is enforced only by the revision guard.
    batches = [[] for _ in range(8)]
    shuffled = jobs[:]
    import random
    random.Random(5).shuffle(shuffled)
    for index, job in enumerate(shuffled):
        batches[index % 8].append(job)
    import time
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(producer, batches))
    elapsed = time.perf_counter() - t0
    assert not errors, errors[:5]

    # Every shard reaches the end of block 39 with no fragments and sequential revs.
    check = conn()
    for shard in range(SHARDS):
        check.request('GET', f'/span/position/{sub}/{shard}')
        resp = check.getresponse()
        view = json.loads(resp.read())
        expected_end = BASE + BLOCKS * BLOCK
        assert view['position']['offset_value'] == expected_end, view
        assert view['pending_ranges'] == [], view
        assert view['position']['revision'] == BLOCKS + 1, view   # base + blocks
    check.close()

    # Replay a subset: exact original request (id, body and original revision)
    # returns the stored receipt as a duplicate.
    replay_client = conn()
    for shard, block, start, end in jobs[::37]:
        rid = f'{sub}-s{shard}-b{block}'
        replay_client.request('GET', '/span/receipt/' + rid)
        resp = replay_client.getresponse()
        stored = json.loads(resp.read())
        code, body = confirm(replay_client, {'request_id': rid, 'subscription': sub, 'shard': shard,
                                             'expected_revision': stored['revision'] - 1,
                                             'range_start': start, 'range_end': end})
        assert code == 200 and body['duplicate'] and body['receipt'] == stored, (rid, code, body)
    replay_client.close()

    server.shutdown()
    latencies.sort()
    p95 = latencies[max(0, int(round(len(latencies) * .95)) - 1)]
    print(f'OK: 8 producers x {len(jobs)} range reports converged in {elapsed*1000:.1f}ms wall, P95 {p95:.2f}ms;')
    print(f'    all {SHARDS} shards at watermark {BASE + BLOCKS * BLOCK} with sequential revisions and no fragments')


if __name__ == '__main__':
    main()
