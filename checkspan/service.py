from . import commit, positions, receipts, rollbacks, rewinds
from .confirmation import Intent
from .errors import Rejection
from .reversal import RollbackIntent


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

    def rewind(self, body):
        intent = RollbackIntent.read(body)
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                saved, duplicate = rewinds.record(conn, intent, state['active'], state['epoch'])
        return {'rollback': saved, 'duplicate': duplicate, 'served_by': state['active'],
                'served_epoch': state['epoch']}

    def identify(self, request_id):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                row = receipts.get(conn, request_id)
        if not row:
            raise Rejection('unknown_receipt', 404)
        return row

    def rollback_identify(self, request_id):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                row = rollbacks.get(conn, request_id)
        if not row:
            raise Rejection('unknown_rollback', 404)
        return row

    def partition(self, subscription, shard, after, limit):
        with self.route.gate.request():
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                position = positions.get(conn, subscription, shard)
                trail = receipts.history(conn, subscription, shard, after, limit) if limit else []
                reversals = rollbacks.history(conn, subscription, shard)
        return {'subscription': subscription, 'shard': shard, 'position': position,
                'history': trail, 'rollbacks': reversals, 'served_by': state['active'],
                'served_epoch': state['epoch']}
