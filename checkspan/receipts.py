FIELDS = ('request_id, subscription, shard, offset_value, target_value, revision, epoch, origin, '
          'target_mode, target_mark, covering_request_id')


def get(conn, request_id):
    return conn.execute(f'SELECT {FIELDS} FROM confirmations WHERE request_id=%s', (request_id,)).fetchone()


def covering(conn, subscription, shard, revision):
    """The real confirmation at ``revision``; its position already meets the target."""
    return conn.execute(f'''SELECT {FIELDS} FROM confirmations
                            WHERE subscription=%s AND shard=%s AND revision=%s AND NOT target_mark''',
                        (subscription, shard, revision)).fetchone()


def save(conn, row, mirror_due):
    return conn.execute(f'''INSERT INTO confirmations ({FIELDS}, mirror_due)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING {FIELDS}''',
                        (*[row[field.strip()] for field in FIELDS.split(',')], mirror_due)).fetchone()


def history(conn, subscription, shard, after, limit):
    # Satisfied marks share the revision of the confirmation that already met their
    # target, so they are not separate entries in the revision trail.
    return conn.execute(f'''SELECT {FIELDS} FROM confirmations WHERE subscription=%s AND shard=%s
                            AND NOT target_mark AND revision>%s ORDER BY revision LIMIT %s''',
                        (subscription, shard, after, limit)).fetchall()
