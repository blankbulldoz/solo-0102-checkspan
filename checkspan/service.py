from . import commit, positions, receipts
from .confirmation import read_intent
from .errors import Rejection


class Service:
    def __init__(self, route):
        self.route = route

    def submit(self, body):
        intent = read_intent(body)
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                result = commit.confirm(conn, intent, state['active'], state['epoch'])
        return result | {'served_by': state['active'], 'served_epoch': state['epoch']}

    def identify(self, request_id):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                row = receipts.get(conn, request_id)
        if not row:
            raise Rejection('unknown_receipt', 404)
        return row

    def partition(self, subscription, shard, after, limit):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                position = positions.get(conn, subscription, shard)
                pending = positions.pending_ranges(conn, subscription, shard)
                trail = receipts.history(conn, subscription, shard, after, limit) if limit else []
        return {'subscription': subscription, 'shard': shard,
                'position': position, 'pending_ranges': pending,
                'history': trail, 'served_by': state['active'], 'served_epoch': state['epoch']}
