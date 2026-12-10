from time import time_ns

from psycopg import Error
from psycopg_pool import PoolTimeout
from redis import RedisError

from . import positions, receipts
from .config import SIDES
from .fingerprint import digest


def summarize(conn):
    conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
    counts = conn.execute('SELECT count(*) AS receipts, count(*) FILTER (WHERE mirror_due) AS queued '
                          'FROM confirmations').fetchone()
    counts['positions'] = conn.execute('SELECT count(*) AS total FROM positions').fetchone()['total']
    counts['pending_ranges'] = conn.execute('SELECT count(*) AS total FROM shard_ranges').fetchone()['total']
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
        fragments = conn.execute('''SELECT subscription, shard, range_start, range_end FROM shard_ranges
                                    ORDER BY subscription, shard, range_start LIMIT %s''',
                                 (limit,)).fetchall()
    return {'side': side, 'summary': overview, 'positions': location, 'receipts': rows,
            'pending_ranges': fragments,
            'complete': (len(rows) == overview['receipts'] and len(location) == overview['positions']
                         and len(fragments) == overview['pending_ranges']),
            'fingerprint': digest(rows), 'sampled_us': time_ns() // 1000}
