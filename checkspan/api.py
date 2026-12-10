import re
from urllib.parse import parse_qs, urlsplit

from . import inputs, inspect
from .config import SIDES
from .errors import Rejection


def query_integer(query, key, default, minimum, maximum):
    raw = query.get(key, [str(default)])
    if len(raw) != 1 or not raw[0].isascii() or not raw[0].isdigit() or len(raw[0]) > 16:
        raise Rejection('invalid_query', 400)
    return inputs.integer(int(raw[0]), minimum, maximum)


def query_shards(query, key='shards', maximum=16):
    raw = query.get(key)
    if not raw or len(raw) != 1:
        raise Rejection('invalid_shards', 400)
    tokens = raw[0].split(',')
    if not 1 <= len(tokens) <= maximum:
        raise Rejection('invalid_shards', 400, maximum=maximum)
    shards = []
    for token in tokens:
        if not re.fullmatch(r'[0-9]{1,4}', token):
            raise Rejection('invalid_shards', 400)
        shard = inputs.shard_number(int(token))
        if shard in shards:
            raise Rejection('duplicate_shard', 400)
        shards.append(shard)
    return shards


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
        if len(path) == 3 and path[:2] in (['span', 'group-receipt'], ['span', 'group']):
            return self.service.identify_group(inputs.identity(path[2]))
        if len(path) == 3 and path[:2] == ['span', 'group-position']:
            return self.service.positions_snapshot(inputs.name(path[2]), query_shards(query))
        if len(path) == 4 and path[:2] == ['span', 'position']:
            return self.service.partition(inputs.name(path[2]), inputs.route_shard(path[3]),
                                          query_integer(query, 'after', 0, 0, 2**53 - 1),
                                          query_integer(query, 'limit', 0, 0, 100))
        raise Rejection('not_found', 404)

    def post(self, path, body):
        if path == '/span/confirm':
            return self.service.submit(body)
        if path in ('/span/group/confirm', '/span/group-confirm', '/span/confirm-group'):
            return self.service.submit_group(body)
        if path == '/span/reload':
            return self.route.reload(body)
        if path == '/span/promote':
            return self.route.promote(body)
        raise Rejection('not_found', 404)
