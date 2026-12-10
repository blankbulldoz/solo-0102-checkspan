import json
import sqlite3
from contextlib import contextmanager
from time import time_ns

from .config import BOARD_FILE

SCHEMA = '''
CREATE TABLE IF NOT EXISTS board (
    id integer PRIMARY KEY CHECK(id=1), active text NOT NULL, epoch integer NOT NULL,
    revision integer NOT NULL, enabled integer NOT NULL, quota integer NOT NULL, gap_ms integer NOT NULL
);
INSERT OR IGNORE INTO board VALUES (1,'east',1,1,0,24,10);
CREATE TABLE IF NOT EXISTS movement (
    number integer PRIMARY KEY, kind text NOT NULL,
    requested_us integer NOT NULL, effective_us integer NOT NULL,
    details text NOT NULL
);
CREATE TABLE IF NOT EXISTS promote_request (
    request_id text PRIMARY KEY, epoch integer NOT NULL, wait_ms integer NOT NULL,
    requested_us integer NOT NULL, deadline_us integer NOT NULL,
    status text NOT NULL, resolved_us integer, outcome text
);
'''


class Board:
    def bootstrap(self):
        with self.connect() as conn:
            conn.executescript(SCHEMA)

    @contextmanager
    def connect(self, readonly=False):
        if readonly:
            conn = sqlite3.connect(BOARD_FILE.absolute().as_uri() + '?mode=ro', uri=True, timeout=1)
        else:
            conn = sqlite3.connect(BOARD_FILE, timeout=1)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def read(self):
        with self.connect(readonly=True) as conn:
            return dict(conn.execute('SELECT active,epoch,revision,enabled,quota,gap_ms FROM board').fetchone())

    def events(self):
        with self.connect(readonly=True) as conn:
            rows = conn.execute('SELECT event.* FROM movement AS event ORDER BY event.number DESC LIMIT 40').fetchall()
        return [dict(row) | {'details': json.loads(row['details'])} for row in rows]

    def update(self, state, kind, started):
        with self.connect() as conn:
            conn.execute('UPDATE board SET active=:active,epoch=:epoch,revision=:revision,enabled=:enabled,'
                         'quota=:quota,gap_ms=:gap_ms WHERE id=1', state)
            effective = time_ns() // 1000
            conn.execute('INSERT INTO movement(kind,requested_us,effective_us,details) VALUES (?,?,?,?)',
                         (kind, started, effective, json.dumps(state)))
        return state | {'requested_us': started, 'effective_us': effective}

    def begin_promote(self, request_id, epoch, wait_ms, started, deadline):
        with self.connect() as conn:
            cursor = conn.execute('INSERT INTO promote_request '
                                  '(request_id,epoch,wait_ms,requested_us,deadline_us,status) '
                                  'VALUES (?,?,?,?,?,?) ON CONFLICT(request_id) DO NOTHING',
                                  (request_id, epoch, wait_ms, started, deadline, 'waiting'))
            return cursor.rowcount == 1

    def find_promote(self, request_id):
        with self.connect(readonly=True) as conn:
            row = conn.execute('SELECT * FROM promote_request WHERE request_id=?', (request_id,)).fetchone()
        return dict(row) if row else None

    def resolve_promote(self, request_id, status, outcome, event=None):
        resolved = time_ns() // 1000
        with self.connect() as conn:
            cursor = conn.execute("UPDATE promote_request SET status=?,resolved_us=?,outcome=? "
                                  "WHERE request_id=? AND status='waiting'",
                                  (status, resolved, json.dumps(outcome), request_id))
            if cursor.rowcount and event:
                conn.execute('INSERT INTO movement(kind,requested_us,effective_us,details) VALUES (?,?,?,?)',
                             (event['kind'], event['requested_us'], resolved, json.dumps(event['details'])))
        return cursor.rowcount == 1

    def promotes(self, limit=12):
        with self.connect(readonly=True) as conn:
            rows = conn.execute('SELECT request_id,epoch,wait_ms,requested_us,deadline_us,status,resolved_us '
                                'FROM promote_request ORDER BY requested_us DESC, rowid DESC LIMIT ?',
                                (limit,)).fetchall()
        return [dict(row) for row in rows]

    def sweep_waiting(self):
        # A restarted gateway no longer owns in-flight waits; close them so replays stay final.
        with self.connect() as conn:
            conn.execute("UPDATE promote_request SET status='expired',resolved_us=?,outcome=? "
                         "WHERE status='waiting'",
                         (time_ns() // 1000, json.dumps({'error': 'promote_expired', 'reason': 'gateway_restart'})))
