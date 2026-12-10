from time import time_ns

from psycopg import Error
from psycopg_pool import PoolTimeout
from redis import RedisError

from . import positions, receipts, rollbacks
from .config import SIDES
from .fingerprint import digest


def summarize(conn):
    conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
    counts = conn.execute('SELECT count(*) AS receipts, count(*) FILTER (WHERE mirror_due) AS queued '
                          'FROM confirmations').fetchone()
    counts['positions'] = conn.execute('SELECT count(*) AS total FROM positions').fetchone()['total']
    counts['rollbacks'] = conn.execute('SELECT count(*) AS total FROM rollbacks').fetchone()['total']
    counts['rollbacks_due'] = rollbacks.count_due(conn)
    return counts


def glance(stores, exchange):
    sides = {}
    for side in SIDES:
        try:
            with stores.connection(side) as conn:
                sides[side] = summarize(conn) | {'sampled_us': time_ns() // 1000}
        except (Error, PoolTimeout):
            sides[side] = {'unavailable': True}
    try:
        broker = exchange.state()
    except (RedisError, StopIteration):
        broker = {'unavailable': True}
    return {'stores': sides, 'exchange': broker}


def inventory(stores, side, limit=10000):
    with stores.connection(side) as conn:
        overview = summarize(conn)
        rows = conn.execute(f'SELECT {receipts.FIELDS} FROM confirmations ORDER BY request_id LIMIT %s',
                            (limit,)).fetchall()
        location = positions.list_positions(conn, limit)
        reversals = rollbacks.list_rollbacks(conn, limit)
    return {'side': side, 'summary': overview, 'positions': location, 'receipts': rows,
            'rollbacks': reversals,
            'complete': (len(rows) == overview['receipts'] and len(location) == overview['positions']
                         and len(reversals) == overview['rollbacks']),
            'fingerprint': digest(rows), 'rollback_fingerprint': digest(reversals),
            'sampled_us': time_ns() // 1000}
