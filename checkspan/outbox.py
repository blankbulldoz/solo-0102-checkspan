from . import rollbacks
from .receipts import FIELDS

CONFIRM_SELECT = f'''SELECT serial_no, {FIELDS} FROM confirmations WHERE mirror_due
                     ORDER BY serial_no LIMIT %s'''
ROLLBACK_SELECT = f'''SELECT serial_no, {rollbacks.STORED} FROM rollbacks WHERE mirror_due
                      ORDER BY serial_no LIMIT %s'''


def queued(conn, limit):
    confirmations = conn.execute(CONFIRM_SELECT, (limit,)).fetchall()
    reversals = conn.execute(ROLLBACK_SELECT, (limit,)).fetchall()
    for row in confirmations:
        row['kind'] = 'confirm'
    for row in reversals:
        row['kind'] = 'rollback'
    # Confirmations and rollbacks share one database sequence, so a single sort reproduces
    # the exact order in which the authority recorded them for each partition.
    merged = sorted(confirmations + reversals, key=lambda row: row['serial_no'])[:limit]
    for row in merged:
        row.pop('serial_no')
    return merged


def pending(conn):
    return bool(conn.execute('SELECT EXISTS (SELECT 1 FROM confirmations WHERE mirror_due) AS waiting')
                .fetchone()['waiting'] or rollbacks.pending(conn))


def has_backlog(conn, limit):
    return bool(conn.execute('SELECT EXISTS (SELECT 1 FROM confirmations WHERE mirror_due OFFSET %s) AS behind',
                             (limit,)).fetchone()['behind'] or rollbacks.has_backlog(conn, limit))


def settle(conn, rows):
    groups = {}
    for row in rows:
        groups.setdefault(row.get('kind', 'confirm'), []).append(row['request_id'])
    if groups.get('confirm'):
        conn.execute('UPDATE confirmations SET mirror_due=false WHERE request_id=ANY(%s) AND mirror_due',
                     (groups['confirm'],))
    if groups.get('rollback'):
        rollbacks.settle(conn, groups['rollback'])
