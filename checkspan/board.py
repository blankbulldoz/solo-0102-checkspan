import json
import sqlite3
from contextlib import contextmanager
from time import time_ns

from .config import BOARD_FILE

SCHEMA = '''
CREATE TABLE IF NOT EXISTS board (
    id integer PRIMARY KEY CHECK(id=1), active text NOT NULL, epoch integer NOT NULL,
    revision integer NOT NULL, enabled integer NOT NULL, quota integer NOT NULL,
    gap_ms integer NOT NULL, assist integer NOT NULL DEFAULT 1
);
INSERT OR IGNORE INTO board VALUES (1,'east',1,1,0,24,10,1);
CREATE TABLE IF NOT EXISTS movement (
    number integer PRIMARY KEY, kind text NOT NULL,
    requested_us integer NOT NULL, effective_us integer NOT NULL,
    details text NOT NULL
);
'''


class Board:
    def bootstrap(self):
        with self.connect() as conn:
            conn.executescript(SCHEMA)
            columns = {row[1] for row in conn.execute('PRAGMA table_info(board)')}
            if 'assist' not in columns:
                # Preserve the operator's saved quota and gap while adding the auto-assist switch.
                conn.execute('ALTER TABLE board ADD COLUMN assist integer NOT NULL DEFAULT 1')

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
            return dict(conn.execute('SELECT active,epoch,revision,enabled,quota,gap_ms,assist FROM board').fetchone())

    def events(self):
        with self.connect(readonly=True) as conn:
            rows = conn.execute('SELECT event.* FROM movement AS event ORDER BY event.number DESC LIMIT 40').fetchall()
        return [dict(row) | {'details': json.loads(row['details'])} for row in rows]

    def update(self, state, kind, started):
        with self.connect() as conn:
            conn.execute('UPDATE board SET active=:active,epoch=:epoch,revision=:revision,enabled=:enabled,'
                         'quota=:quota,gap_ms=:gap_ms,assist=:assist WHERE id=1', state)
            effective = time_ns() // 1000
            conn.execute('INSERT INTO movement(kind,requested_us,effective_us,details) VALUES (?,?,?,?)',
                         (kind, started, effective, json.dumps(state)))
        return state | {'requested_us': started, 'effective_us': effective}
