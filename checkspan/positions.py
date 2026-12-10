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


def pending_ranges(conn, subscription, shard):
    rows = conn.execute('''SELECT range_start, range_end FROM shard_ranges
                           WHERE subscription=%s AND shard=%s ORDER BY range_start''',
                        (subscription, shard)).fetchall()
    return [[row['range_start'], row['range_end']] for row in rows]


def replace_ranges(conn, subscription, shard, spans):
    conn.execute('DELETE FROM shard_ranges WHERE subscription=%s AND shard=%s', (subscription, shard))
    conn.executemany('''INSERT INTO shard_ranges (subscription, shard, range_start, range_end)
                        VALUES (%s,%s,%s,%s)''',
                     [(subscription, shard, lo, hi) for lo, hi in spans])
