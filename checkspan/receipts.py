FIELDS = 'request_id, subscription, shard, offset_value, revision, epoch, origin, range_start, range_end'


def get(conn, request_id):
    return conn.execute(f'SELECT {FIELDS} FROM confirmations WHERE request_id=%s', (request_id,)).fetchone()


def save(conn, row, mirror_due):
    return conn.execute(f'''INSERT INTO confirmations ({FIELDS}, mirror_due)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING {FIELDS}''',
                        (*[row[field.strip()] for field in FIELDS.split(',')], mirror_due)).fetchone()


def history(conn, subscription, shard, after, limit):
    return conn.execute(f'''SELECT {FIELDS} FROM confirmations WHERE subscription=%s AND shard=%s
                            AND revision>%s ORDER BY revision LIMIT %s''', (subscription, shard, after, limit)).fetchall()
