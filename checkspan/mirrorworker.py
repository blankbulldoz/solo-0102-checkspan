import json
from itertools import groupby
from time import sleep, time_ns

from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout
from redis import RedisError

from . import outbox, replica
from .board import Board
from .config import peer
from .exchange import Exchange
from .stores import Stores


def land(stores, exchange, messages):
    for origin, group in groupby(messages, key=lambda item: item[1]['origin']):
        batch = list(group)
        with stores.connection(peer(origin)) as candidate:
            for _, row in batch:
                replica.apply(candidate, row)
        with stores.connection(origin) as source:
            outbox.settle(source, [row['request_id'] for _, row in batch])
        exchange.complete([msg_id for msg_id, _ in batch])


def round_trip(stores, exchange, state):
    quota = state['quota']
    messages = exchange.deliver(quota)
    if not messages and state['enabled']:
        with stores.connection(state['active']) as source:
            rows = outbox.queued(source, quota)
        if rows:
            exchange.publish(rows)
            messages = exchange.deliver(quota)
    land(stores, exchange, messages)
    return len(messages)


def main():
    stores, board, exchange = Stores(), Board(), Exchange()
    prepare = True
    while True:
        try:
            if prepare:
                exchange.prepare()
                prepare = False
            state = board.read()
            count = round_trip(stores, exchange, state)
            sleep(max(0.005 if count else 0.04, state['gap_ms'] / 1000))
        except (DatabaseError, PoolTimeout, RedisError, replica.MirrorConflict) as error:
            print(json.dumps({'time_us': time_ns() // 1000, 'event': 'mirror_wait',
                              'reason': type(error).__name__, 'detail': str(error).splitlines()[0]}), flush=True)
            prepare = True
            sleep(0.3)


if __name__ == '__main__':
    main()
