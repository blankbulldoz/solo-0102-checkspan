from . import commit, groups, positions, receipts
from .confirmation import Intent
from .groups import GroupIntent
from .errors import Rejection


class Service:
    def __init__(self, route):
        self.route = route

    def submit(self, body):
        intent = Intent.read(body)
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                result = commit.confirm(conn, intent, state['active'], state['epoch'])
        return result | {'served_by': state['active'], 'served_epoch': state['epoch']}

    def submit_group(self, body):
        intent = GroupIntent.read(body)
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                result = commit.confirm_group(conn, intent, state['active'], state['epoch'])
        return result | {'receipt': result['group'], 'group_receipt': result['group'],
                        'served_by': state['active'], 'served_epoch': state['epoch']}

    def identify_group(self, request_id):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                group = groups.get_group(conn, request_id)
                if not group:
                    raise Rejection('unknown_group_receipt', 404)
                return groups.view(conn, group)

    def identify(self, request_id):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                row = receipts.get(conn, request_id)
                if row:
                    return row
                # The same receipt entry resolves a group identity when the name
                # belongs to an aggregate rather than a single confirmation.
                group = groups.get_group(conn, request_id)
                if group:
                    return groups.view(conn, group)
        raise Rejection('unknown_receipt', 404)

    def partition(self, subscription, shard, after, limit):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                position = positions.get(conn, subscription, shard)
                trail = receipts.history(conn, subscription, shard, after, limit) if limit else []
        return {'subscription': subscription, 'shard': shard, 'position': position,
                'history': trail, 'served_by': state['active'], 'served_epoch': state['epoch']}

    def positions_snapshot(self, subscription, shards):
        # One repeatable-read snapshot across the whole group: a recovery read
        # observes every member at the same committed point in time.
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                rows = conn.execute('''SELECT shard, offset_value, revision FROM positions
                                       WHERE subscription=%s AND shard = ANY(%s) ORDER BY shard''',
                                    (subscription, shards)).fetchall()
            found = {row['shard']: row for row in rows}
            snapshot = [{'shard': shard,
                         'offset_value': found[shard]['offset_value'] if shard in found else 0,
                         'revision': found[shard]['revision'] if shard in found else 0}
                        for shard in shards]
        return {'subscription': subscription, 'positions': snapshot,
                'served_by': state['active'], 'served_epoch': state['epoch']}
