"""HTTP-level integration using the real API/Service/Handler over SQLite.

Exercises the actual BaseHTTPRequestHandler wire path (routing, JSON, error
codes, duplicate/revision/forward semantics, range and legacy modes) without
PostgreSQL, Redis or Docker.
"""
import http.client
import json
import sys
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from harness import FakeStores  # noqa: E402
from checkspan.api import API  # noqa: E402
from checkspan.board import Board  # noqa: E402
from checkspan.gate import Gate  # noqa: E402
from checkspan.httpwire import Handler  # noqa: E402
from checkspan.service import Service  # noqa: E402
from checkspan.switch import Routing  # noqa: E402


class StubBoard(Board):
    def __init__(self):
        self.initial = {'active': 'east', 'epoch': 1, 'revision': 1,
                        'enabled': 1, 'quota': 32, 'gap_ms': 4}

    def bootstrap(self):
        pass

    def read(self):
        return dict(self.initial)

    def update(self, state, kind, started):
        self.initial = dict(state)
        return state | {'requested_us': started, 'effective_us': started}

    def events(self):
        return []


class StubExchange:
    def state(self):
        return {'pending': 0, 'lag': 0, 'last-delivered-id': '0-0'}


def main():
    stores = FakeStores()
    route = Routing(stores, StubBoard(), Gate())
    service = Service(route)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.api = API(service, StubExchange())
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    conn = http.client.HTTPConnection(host, port, timeout=5)

    def post(path, body):
        conn.request('POST', path, json.dumps(body), {'Content-Type': 'application/json'})
        resp = conn.getresponse()
        return resp.status, json.loads(resp.read())

    def get(path):
        conn.request('GET', path)
        resp = conn.getresponse()
        return resp.status, json.loads(resp.read())

    sub = 'httpsig'
    # Legacy single-offset mode remains accepted.
    code, body = post('/span/confirm', {'request_id': 'p1', 'subscription': sub, 'shard': 0,
                                        'expected_revision': 0, 'offset': 100})
    assert code == 200 and body['receipt']['offset_value'] == 100 and body['receipt']['range_start'] is None, body

    # Range mode: two later ranges with an open gap; watermark must not skip it.
    code, body = post('/span/confirm', {'request_id': 'r1', 'subscription': sub, 'shard': 0,
                                        'expected_revision': 1, 'range_start': 101, 'range_end': 120})
    assert code == 200 and body['receipt']['offset_value'] == 120, body
    code, body = post('/span/confirm', {'request_id': 'r2', 'subscription': sub, 'shard': 0,
                                        'expected_revision': 2, 'range_start': 141, 'range_end': 160})
    assert code == 200 and body['receipt']['offset_value'] == 120, body
    code, view = get(f'/span/position/{sub}/0?limit=10')
    assert view['position']['offset_value'] == 120
    assert view['pending_ranges'] == [[141, 160]], view

    # Exact original-body replay across progress returns the stored receipt.
    code, replay = post('/span/confirm', {'request_id': 'r2', 'subscription': sub, 'shard': 0,
                                          'expected_revision': 2, 'range_start': 141, 'range_end': 160})
    assert code == 200 and replay['duplicate'] and replay['receipt'] == body['receipt'], replay
    # Reused identity with altered body is a distinct conflict.
    code, conflict = post('/span/confirm', {'request_id': 'r2', 'subscription': sub, 'shard': 0,
                                            'expected_revision': 2, 'range_start': 141, 'range_end': 161})
    assert code == 409 and conflict['error'] == 'request_identity_conflict', conflict
    # New identity with a stale revision.
    code, conflict = post('/span/confirm', {'request_id': 'stale', 'subscription': sub, 'shard': 0,
                                            'expected_revision': 1, 'range_start': 200, 'range_end': 210})
    assert code == 409 and conflict['error'] == 'revision_conflict', conflict
    # Non-forward range.
    code, conflict = post('/span/confirm', {'request_id': 'old', 'subscription': sub, 'shard': 0,
                                            'expected_revision': 3, 'range_start': 110, 'range_end': 120})
    assert code == 409 and conflict['error'] == 'offset_not_forward', conflict
    # Ambiguous mode and malformed range.
    code, bad = post('/span/confirm', {'request_id': 'mix', 'subscription': sub, 'shard': 0,
                                       'expected_revision': 3, 'offset': 9, 'range_start': 1, 'range_end': 2})
    assert code == 400 and bad['error'] == 'ambiguous_confirm_mode', bad
    code, bad = post('/span/confirm', {'request_id': 'rev', 'subscription': sub, 'shard': 0,
                                       'expected_revision': 3, 'range_start': 20, 'range_end': 10})
    assert code == 400 and bad['error'] == 'invalid_range', bad

    # Fill the gap; the earlier registered range counts once and the gap closes.
    code, body = post('/span/confirm', {'request_id': 'r3', 'subscription': sub, 'shard': 0,
                                        'expected_revision': 3, 'range_start': 121, 'range_end': 140})
    assert code == 200 and body['receipt']['offset_value'] == 160, body
    code, view = get(f'/span/position/{sub}/0')
    assert view['position']['offset_value'] == 160 and not view['pending_ranges'], view

    # History and receipt lookups carry the range columns.
    code, view = get(f'/span/position/{sub}/0?after=0&limit=3')
    assert code == 200 and view['history'][0]['range_start'] is None, view['history']
    code, receipt = get('/span/receipt/r3')
    assert code == 200 and receipt['range_start'] == 121 and receipt['range_end'] == 140, receipt

    # Watch and inventory surfaces include the new evidence.
    code, watch = get('/span/watch')
    assert code == 200 and 'pending_ranges' in watch['stores']['east'], watch
    code, inventory = get('/span/inventory/east')
    assert code == 200 and 'pending_ranges' in inventory and inventory['complete'], inventory

    server.shutdown()
    conn.close()
    print('OK: full HTTP wire path validates range mode, gap watermark, conflicts, replay and legacy')


if __name__ == '__main__':
    main()
