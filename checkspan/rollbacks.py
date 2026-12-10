FIELDS = 'request_id, subscription, shard, from_offset, from_revision, to_offset, to_revision, epoch, origin'
STORED = FIELDS + ', recorded_us'


def get(conn, request_id):
    return conn.execute(f'SELECT {STORED} FROM rollbacks WHERE request_id=%s', (request_id,)).fetchone()


def save(conn, row, mirror_due):
    return conn.execute(f'''INSERT INTO rollbacks ({FIELDS}, recorded_us, mirror_due)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING {STORED}''',
                        (*[row[field.strip()] for field in FIELDS.split(', ')], row['recorded_us'], mirror_due)
                        ).fetchone()


def settle(conn, request_ids):
    conn.execute('UPDATE rollbacks SET mirror_due=false WHERE request_id=ANY(%s) AND mirror_due', (request_ids,))


def pending(conn):
    return conn.execute('SELECT EXISTS (SELECT 1 FROM rollbacks WHERE mirror_due) AS waiting').fetchone()['waiting']


def has_backlog(conn, limit):
    return conn.execute('SELECT EXISTS (SELECT 1 FROM rollbacks WHERE mirror_due OFFSET %s) AS behind',
                        (limit,)).fetchone()['behind']


def count_due(conn):
    return conn.execute('SELECT count(*) AS due FROM rollbacks WHERE mirror_due').fetchone()['due']


def history(conn, subscription, shard):
    return conn.execute(f'''SELECT {STORED} FROM rollbacks
                            WHERE subscription=%s AND shard=%s ORDER BY to_revision''',
                        (subscription, shard)).fetchall()


def list_rollbacks(conn, limit):
    return conn.execute(f'SELECT {STORED} FROM rollbacks ORDER BY serial_no LIMIT %s',
                        (limit,)).fetchall()
