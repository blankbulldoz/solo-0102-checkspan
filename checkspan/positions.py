def get(conn, subscription, shard):
    row = conn.execute('SELECT offset_value, revision FROM positions WHERE subscription=%s AND shard=%s',
                       (subscription, shard)).fetchone()
    return row or {'offset_value': 0, 'revision': 0}


def lock(conn, subscription, shard):
    conn.execute('INSERT INTO positions (subscription, shard) VALUES (%s,%s) ON CONFLICT DO NOTHING',
                 (subscription, shard))
    return conn.execute('SELECT offset_value, revision FROM positions WHERE subscription=%s AND shard=%s FOR UPDATE',
                        (subscription, shard)).fetchone()


def advance(conn, subscription, shard, offset, revision):
    conn.execute('UPDATE positions SET offset_value=%s, revision=%s WHERE subscription=%s AND shard=%s',
                 (offset, revision, subscription, shard))


def list_positions(conn, limit):
    return conn.execute('SELECT * FROM positions ORDER BY subscription, shard LIMIT %s', (limit,)).fetchall()
