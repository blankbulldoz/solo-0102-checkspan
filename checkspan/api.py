from urllib.parse import parse_qs, urlsplit

from . import inputs, inspect
from .config import SIDES
from .errors import Rejection


def query_integer(query, key, default, minimum, maximum):
    raw = query.get(key, [str(default)])
    if len(raw) != 1 or not raw[0].isascii() or not raw[0].isdigit() or len(raw[0]) > 16:
        raise Rejection('invalid_query', 400)
    return inputs.integer(int(raw[0]), minimum, maximum)


class API:
    def __init__(self, service, exchange):
        self.service, self.exchange = service, exchange
        self.route = service.route

    def get(self, target):
        uri = urlsplit(target)
        path = uri.path.strip('/').split('/')
        query = parse_qs(uri.query, keep_blank_values=True)
        if path == ['health']:
            state = self.route.state
            with self.route.stores.connection(state['active']) as conn:
                conn.execute('SELECT 1')
            return {'ready': True, 'active': state['active']}
        if path == ['span', 'watch']:
            return {'routing': self.route.state, **inspect.glance(self.route.stores, self.exchange),
                    'events': self.route.board.events()}
        if len(path) == 3 and path[:2] == ['span', 'inventory'] and path[2] in SIDES:
            limit = query_integer(query, 'limit', 10000, 1, 10000)
            return inspect.inventory(self.route.stores, path[2], limit)
        if len(path) == 3 and path[:2] == ['span', 'receipt']:
            return self.service.identify(inputs.identity(path[2]))
        if len(path) == 3 and path[:2] == ['span', 'rollback']:
            return self.service.rollback_identify(inputs.identity(path[2]))
        if len(path) == 4 and path[:2] == ['span', 'position']:
            return self.service.partition(inputs.name(path[2]), inputs.route_shard(path[3]),
                                          query_integer(query, 'after', 0, 0, 2**53 - 1),
                                          query_integer(query, 'limit', 0, 0, 100))
        raise Rejection('not_found', 404)

    def post(self, path, body):
        if path == '/span/confirm':
            return self.service.submit(body)
        if path == '/span/reload':
            return self.route.reload(body)
        if path == '/span/promote':
            return self.route.promote(body)
        if path == '/span/rewind':
            return self.service.rewind(body)
        raise Rejection('not_found', 404)
