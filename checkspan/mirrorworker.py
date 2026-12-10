import json
from itertools import groupby
from time import monotonic, sleep, time_ns

from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout
from redis import RedisError

from . import outbox, pace, replica
from .board import Board
from .config import peer
from .exchange import Exchange
from .stores import Stores

# A catch-up round keeps pulling until the queue is empty. The caps keep a
# continuously busy source from monopolising the round; the next round simply
# starts sooner.
MAX_BATCHES = 64
ROUND_BUDGET_S = 1.0
REPORT_EVERY_S = 0.25


def land(stores, exchange, messages):
    for origin, group in groupby(messages, key=lambda item: item[1]['origin']):
        batch = list(group)
        with stores.connection(peer(origin)) as candidate:
            for _, row in batch:
                replica.apply(candidate, row)
        with stores.connection(origin) as source:
            outbox.settle(source, [row['request_id'] for _, row in batch])
        exchange.complete([msg_id for msg_id, _ in batch])


def take(stores, exchange, state, directive):
    """Pull and land messages.

    The saved rhythm delivers one batch per round so the configured gap really
    separates batches. Catch-up rounds keep pulling until the queue is empty,
    bounded by the round budget so a busy source cannot monopolise the worker.
    """
    quota = directive['quota']
    catchup = directive['mode'] == 'catchup'
    landed = 0
    deadline = monotonic() + ROUND_BUDGET_S
    for _ in range(MAX_BATCHES if catchup else 1):
        messages = exchange.deliver(quota)
        if not messages and state['enabled']:
            with stores.connection(state['active']) as source:
                rows = outbox.queued(source, quota)
            if rows:
                exchange.publish(rows)
                messages = exchange.deliver(quota)
        if not messages:
            return landed
        land(stores, exchange, messages)
        landed += len(messages)
        if monotonic() >= deadline:
            break
    return landed


def round_trip(stores, exchange, state, previous):
    try:
        with stores.connection(state['active']) as source:
            backlog = outbox.backlog(source)
    except (DatabaseError, PoolTimeout):
        backlog = None
    directive = pace.plan(state, backlog or 0, previous)
    landed = take(stores, exchange, state, directive)
    return landed, pace.observed(state, backlog if backlog is not None else 0, directive)


def publish(exchange, observed):
    """Publishing the pace is best-effort: a transport stall must not break landing."""
    try:
        exchange.report(observed)
        return True
    except RedisError:
        return False


def signature(observed):
    """Fields that matter for deciding whether the desk needs a fresh report."""
    return tuple(observed[key] for key in ('mode', 'backlog', 'effective_quota', 'effective_gap_ms',
                                           'saved_quota', 'saved_gap_ms', 'revision', 'assist'))


def main():
    stores, board, exchange = Stores(), Board(), Exchange()
    prepare = True
    last_report = 0.0
    last = None
    mode = 'steady'
    while True:
        try:
            if prepare:
                exchange.prepare()
                prepare = False
            state = board.read()
            count, observed = round_trip(stores, exchange, state, mode)
            now, marker = monotonic(), signature(observed)
            if marker != last or now - last_report >= REPORT_EVERY_S:
                publish(exchange, observed)
                last, last_report = marker, now
            if observed['mode'] != mode:
                pace.remember(exchange, observed, mode)
                mode = observed['mode']
            # The saved gap paces the normal rhythm; catch-up rounds run back to back.
            sleep(max(0.005 if count else 0.04, observed['effective_gap_ms'] / 1000))
        except (DatabaseError, PoolTimeout, RedisError, replica.MirrorConflict) as error:
            print(json.dumps({'time_us': time_ns() // 1000, 'event': 'mirror_wait',
                              'reason': type(error).__name__, 'detail': str(error).splitlines()[0]}), flush=True)
            prepare = True
            sleep(0.3)


if __name__ == '__main__':
    main()
