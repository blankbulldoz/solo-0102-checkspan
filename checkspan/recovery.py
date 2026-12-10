from . import receipts
from .fingerprint import digest

# A hand-over point is reconstructed from the immutable confirmation history, not
# from the live `positions` row: a shard may have been written again after the epoch
# ended (possibly on the other side). For an ended epoch E the newest confirmation
# with epoch <= E is exactly the last valid position at hand-over, because per shard
# revision and epoch only move forward.


def snapshot(conn, subscription, epoch, shards):
    conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
    rows = conn.execute(f'''SELECT DISTINCT ON (shard) {receipts.FIELDS}
                            FROM confirmations
                            WHERE subscription=%s AND shard=ANY(%s) AND epoch<=%s
                            ORDER BY shard, revision DESC''', (subscription, list(shards), epoch)).fetchall()
    return {row['shard']: row for row in rows}


def assemble(subscription, epoch, shards, found):
    entries = []
    for shard in shards:
        row = found.get(shard)
        if row is None:
            # Virtual at hand-over, even if this shard was confirmed afterwards.
            entries.append({'shard': shard, 'initial': True,
                            'position': {'offset_value': 0, 'revision': 0}, 'receipt': None})
        else:
            entries.append({'shard': shard, 'initial': False,
                            'position': {'offset_value': row['offset_value'], 'revision': row['revision']},
                            'receipt': row})
    return {'subscription': subscription, 'epoch': epoch, 'shards': entries,
            'fingerprint': digest(entries)}
