from .receipts import FIELDS


def queued(conn, limit):
    return conn.execute(f'SELECT {FIELDS} FROM confirmations WHERE mirror_due ORDER BY serial_no LIMIT %s',
                        (limit,)).fetchall()


def pending(conn):
    return conn.execute('SELECT EXISTS (SELECT 1 FROM confirmations WHERE mirror_due) AS waiting').fetchone()['waiting']


def backlog(conn):
    return conn.execute('SELECT count(*) AS waiting FROM confirmations WHERE mirror_due').fetchone()['waiting']


def has_backlog(conn, limit):
    return conn.execute('SELECT EXISTS (SELECT 1 FROM confirmations WHERE mirror_due OFFSET %s) AS behind',
                        (limit,)).fetchone()['behind']


def settle(conn, request_ids):
    conn.execute('UPDATE confirmations SET mirror_due=false WHERE request_id=ANY(%s) AND mirror_due',
                 (request_ids,))
