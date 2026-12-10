"""In-process harness that runs the real checkspan modules over SQLite.

The deployment uses PostgreSQL, but the checkspan SQL used by the confirmation
and mirror paths is portable.  This harness swaps the few Postgres-specific
bits (advisory locks, FOR UPDATE, isolation hints, placeholders) so
commit.confirm and replica.apply can be exercised end to end without Docker.
"""
import re
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from checkspan import commit, positions, replica, spans  # noqa: E402
from checkspan.confirmation import read_intent  # noqa: E402
from checkspan.errors import Rejection  # noqa: E402

SCHEMA = '''
CREATE TABLE positions (
    subscription text NOT NULL,
    shard integer NOT NULL,
    offset_value integer NOT NULL DEFAULT 0 CHECK (offset_value >= 0),
    revision integer NOT NULL DEFAULT 0 CHECK (revision >= 0),
    PRIMARY KEY (subscription, shard)
);
CREATE TABLE shard_ranges (
    subscription text NOT NULL,
    shard integer NOT NULL,
    range_start integer NOT NULL CHECK (range_start > 0),
    range_end integer NOT NULL CHECK (range_end >= range_start),
    PRIMARY KEY (subscription, shard, range_start)
);
CREATE TABLE confirmations (
    serial_no INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id text UNIQUE,
    subscription text NOT NULL,
    shard integer NOT NULL,
    offset_value integer NOT NULL CHECK (offset_value >= 0),
    revision integer NOT NULL CHECK (revision > 0),
    epoch integer NOT NULL CHECK (epoch > 0),
    origin text NOT NULL CHECK (origin IN ('east', 'west')),
    mirror_due integer NOT NULL,
    range_start integer,
    range_end integer
);
CREATE INDEX confirmation_mirror_queue ON confirmations (serial_no) WHERE mirror_due;
'''


class Cursor:
    def __init__(self, cursor):
        self.cursor = cursor

    def fetchone(self):
        row = self.cursor.fetchone()
        return dict(row) if row is not None else None

    def fetchall(self):
        return [dict(row) for row in self.cursor.fetchall()]


class Conn:
    def __init__(self, raw, write_lock=None):
        self.raw = raw
        self.write_lock = write_lock
        raw.row_factory = sqlite3.Row

    def execute(self, sql, params=()):
        if 'pg_advisory_xact_lock' in sql:
            return Cursor(self.raw.execute('SELECT 1'))
        if 'SET TRANSACTION ISOLATION' in sql:
            return Cursor(self.raw.execute('SELECT 1'))
        sql = sql.replace(' FOR UPDATE', '')
        return Cursor(self.raw.execute(re.sub(r'%s', '?', sql), params))

    def executemany(self, sql, params):
        return self.raw.executemany(re.sub(r'%s', '?', sql), params)

    def __enter__(self):
        if self.write_lock is not None:
            self.write_lock.acquire()
        return self

    def __exit__(self, *exc):
        if exc[0] is None:
            self.raw.commit()
        else:
            self.raw.rollback()
        if self.write_lock is not None:
            self.write_lock.release()
        return False


class FakeStores:
    """In-process stand-in for the two PostgreSQL pools.

    SQLite has a single writer, so a global write lock emulates the row-level
    locking Postgres would provide; read-only access stays lock-free.  This
    keeps concurrent verification deterministic without changing any production
    module.
    """

    def __init__(self):
        import threading
        self.write_lock = threading.RLock()
        self.raw = {'east': sqlite3.connect(':memory:', check_same_thread=False),
                    'west': sqlite3.connect(':memory:', check_same_thread=False)}
        for raw in self.raw.values():
            raw.executescript(SCHEMA)
            raw.commit()

    def connection(self, side):
        return Conn(self.raw[side], self.write_lock)


def run():
    stores = FakeStores()
    epoch = 1
    active = 'east'

    def submit(side, ep, payload):
        intent = read_intent(payload)
        with stores.connection(side) as conn:
            return commit.confirm(conn, intent, side, ep)

    def mirror_all():
        peer = 'west' if active == 'east' else 'east'
        shipped = stores.raw[active].execute(
            'SELECT * FROM confirmations WHERE mirror_due ORDER BY serial_no').fetchall()
        for row in shipped:
            data = dict(row)
            data['mirror_due'] = bool(data['mirror_due'])
            with stores.connection(peer) as conn:
                replica.apply(conn, data)
            stores.raw[active].execute('UPDATE confirmations SET mirror_due=0 WHERE request_id=?',
                                       (data['request_id'],))
        stores.raw[active].commit()

    def view(side, sub, shard):
        with stores.connection(side) as conn:
            return dict(positions.get(conn, sub, shard)), positions.pending_ranges(conn, sub, shard)

    sub = 'sig'
    # Proven base: everything through 100 is complete.
    submit(active, epoch, {'request_id': 'base', 'subscription': sub, 'shard': 0,
                           'expected_revision': 0, 'range_start': 1, 'range_end': 100})
    # 1) Out-of-order fan-out exactly as the task describes.
    r1 = submit(active, epoch, {'request_id': 'r1', 'subscription': sub, 'shard': 0,
                                'expected_revision': 1, 'range_start': 101, 'range_end': 120})
    r2 = submit(active, epoch, {'request_id': 'r2', 'subscription': sub, 'shard': 0,
                                'expected_revision': 2, 'range_start': 141, 'range_end': 160})
    pos, pending = view(active, sub, 0)
    assert pos == {'offset_value': 120, 'revision': 3}, pos
    assert pending == [[141, 160]], pending

    # 2) Replays (original request) return the stored receipt even after progress.
    dup = submit(active, epoch, {'request_id': 'r2', 'subscription': sub, 'shard': 0,
                                 'expected_revision': 2, 'range_start': 141, 'range_end': 160})
    assert dup['duplicate'] and dup['receipt'] == r2['receipt']
    try:
        submit(active, epoch, {'request_id': 'r2', 'subscription': sub, 'shard': 0,
                               'expected_revision': 2, 'range_start': 141, 'range_end': 161})
        raise AssertionError('identity conflict missing')
    except Rejection as error:
        assert error.code == 'request_identity_conflict', error.code

    # 3) Cutover while the 121-140 gap is still open.
    mirror_all()
    candidate = 'west'
    pos_west, pending_west = view(candidate, sub, 0)
    assert pos_west == {'offset_value': 120, 'revision': 3}, pos_west
    assert pending_west == [[141, 160]], pending_west
    active, epoch = candidate, epoch + 1

    # 4) The successor resumes from the pre-gap watermark and fills the gap.
    r3 = submit(active, epoch, {'request_id': 'r3', 'subscription': sub, 'shard': 0,
                                'expected_revision': 3, 'range_start': 121, 'range_end': 140})
    pos, pending = view(active, sub, 0)
    assert pos == {'offset_value': 160, 'revision': 4} and pending == [], (pos, pending)
    assert r3['receipt']['offset_value'] == 160 and r3['receipt']['range_start'] == 121

    # 5) Mirror the gap fill back, then cut back; convergence, no double count.
    mirror_all()
    pos_east, pending_east = view('east', sub, 0)
    assert pos_east == {'offset_value': 160, 'revision': 4} and pending_east == []
    east_rows = [dict(r) for r in stores.raw['east'].execute(
        'SELECT * FROM confirmations ORDER BY request_id').fetchall()]
    west_rows = [dict(r) for r in stores.raw['west'].execute(
        'SELECT * FROM confirmations ORDER BY request_id').fetchall()]
    assert east_rows == west_rows, 'receipt ledgers diverged'

    # 6) Legacy single-offset consumers keep working and consume fragments.
    submit(active, epoch, {'request_id': 'legacy-1', 'subscription': 'legacy', 'shard': 3,
                           'expected_revision': 0, 'offset': 50})
    submit(active, epoch, {'request_id': 'range-x', 'subscription': 'legacy', 'shard': 3,
                           'expected_revision': 1, 'range_start': 80, 'range_end': 90})
    pos, pending = view(active, 'legacy', 3)
    assert pos == {'offset_value': 50, 'revision': 2} and pending == [[80, 90]]
    submit(active, epoch, {'request_id': 'legacy-2', 'subscription': 'legacy', 'shard': 3,
                           'expected_revision': 2, 'offset': 85})
    pos, pending = view(active, 'legacy', 3)
    assert pos == {'offset_value': 90, 'revision': 3} and pending == [], (pos, pending)
    for payload, code in (
        ({'request_id': 'legacy-3', 'subscription': 'legacy', 'shard': 3,
          'expected_revision': 3, 'offset': 90}, 'offset_not_forward'),
        ({'request_id': 'legacy-4', 'subscription': 'legacy', 'shard': 3,
          'expected_revision': 1, 'offset': 99}, 'revision_conflict'),
        ({'request_id': 'legacy-5', 'subscription': 'legacy', 'shard': 3,
          'expected_revision': 3, 'range_start': 90, 'range_end': 90}, 'offset_not_forward'),
    ):
        try:
            submit(active, epoch, payload)
            raise AssertionError(f'{code} missing')
        except Rejection as error:
            assert error.code == code, (code, error.code)

    # 7) Mirror re-delivery of an already applied receipt is idempotent.
    target = 'west' if active == 'east' else 'east'
    sample = dict(stores.raw[active].execute(
        "SELECT * FROM confirmations WHERE request_id='r1'").fetchone())
    sample['mirror_due'] = bool(sample['mirror_due'])
    before = dict(positions.get(Conn(stores.raw[target]), sub, 0))
    with stores.connection(target) as conn:
        assert replica.apply(conn, sample) is False
    after = dict(positions.get(Conn(stores.raw[target]), sub, 0))
    assert before == after

    # 8) The per-shard cap of 32 disconnected ranges is enforced at commit time.
    cap_sub = 'capped'
    rid = 0
    # Establish a proven base so fragments can sit above the watermark.
    submit(active, epoch, {'request_id': 'cap-base', 'subscription': cap_sub, 'shard': 0,
                           'expected_revision': 0, 'range_start': 1, 'range_end': 10})
    # 32 disjoint, non-adjacent fragments far above the watermark.
    for index in range(spans.MAX_PENDING_RANGES):
        rid += 1
        lo = 100 + index * 100
        submit(active, epoch, {'request_id': f'cap-{rid}', 'subscription': cap_sub, 'shard': 0,
                               'expected_revision': index + 1, 'range_start': lo, 'range_end': lo + 9})
    _, held = view(active, cap_sub, 0)
    assert len(held) == spans.MAX_PENDING_RANGES, len(held)
    # The 33rd disconnected fragment is rejected and changes nothing.
    try:
        submit(active, epoch, {'request_id': 'cap-overflow', 'subscription': cap_sub, 'shard': 0,
                               'expected_revision': spans.MAX_PENDING_RANGES + 1,
                               'range_start': 9000, 'range_end': 9009})
        raise AssertionError('range cap was not enforced')
    except Rejection as error:
        assert error.code == 'range_capacity_exceeded', error.code
        assert error.detail.get('limit') == spans.MAX_PENDING_RANGES
    watermark_after, held_after = view(active, cap_sub, 0)
    assert watermark_after['offset_value'] == 10 and len(held_after) == spans.MAX_PENDING_RANGES
    # A bridging report that merges everything back is still accepted at the cap.
    submit(active, epoch, {'request_id': 'cap-bridge', 'subscription': cap_sub, 'shard': 0,
                           'expected_revision': spans.MAX_PENDING_RANGES + 1,
                           'range_start': 11, 'range_end': 9009})
    watermark_end, held_end = view(active, cap_sub, 0)
    assert watermark_end['offset_value'] == 9009 and not held_end, (watermark_end, held_end)

    print('OK: end-to-end range confirmation, gap cutover, switchback, legacy and cap converge')


if __name__ == '__main__':
    run()
