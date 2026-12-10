from threading import Lock
from time import monotonic, sleep, time_ns

from . import inputs, outbox
from .config import peer
from .errors import Rejection


class Routing:
    def __init__(self, stores, board, gate):
        self.stores, self.board, self.gate = stores, board, gate
        self.control = Lock()
        self.state = board.read()

    def reload(self, data):
        started = time_ns() // 1000
        version = inputs.integer(data.get('revision'), 1, 2**31 - 1)
        quota = inputs.integer(data.get('quota'), 1, 128)
        gap = inputs.integer(data.get('gap_ms'), 0, 500)
        enabled = data.get('enabled')
        if type(enabled) is not bool:
            raise Rejection('invalid_enabled', 400)
        assist = data.get('assist')
        if assist is not None and type(assist) is not bool:
            raise Rejection('invalid_assist', 400)
        with self.control:
            if version != self.state['revision']:
                raise Rejection('stale_settings', revision=self.state['revision'])
            # Older pages omit the switch; keep whatever the desk last saved.
            assist = self.state['assist'] if assist is None else int(assist)
            state = self.state | {'revision': version + 1, 'quota': quota, 'gap_ms': gap,
                                  'enabled': int(enabled), 'assist': assist}
            active = self.board.update(state, 'reload', started)
            self.state = state
            return active

    def promote(self, data):
        started = time_ns() // 1000
        expected = inputs.integer(data.get('epoch'), 1, 2**31 - 1)
        with self.control:
            old = self.state
            if expected != old['epoch']:
                raise Rejection('stale_epoch', epoch=old['epoch'])
            target = peer(old['active'])
            # Acquire and probe both database sessions before pausing admission.
            with self.stores.connection(old['active']) as source, self.stores.connection(target) as candidate:
                candidate.execute('SELECT 1')
                limit = min(old['quota'], 24) if old['enabled'] else 0
                if outbox.has_backlog(source, limit):
                    raise Rejection('mirror_behind')
                with self.gate.fence(0.075) as clear:
                    if not clear:
                        raise Rejection('inflight_busy')
                    source.execute("SET LOCAL statement_timeout='75ms'")
                    deadline = monotonic() + 0.080
                    while outbox.pending(source):
                        if not limit or monotonic() >= deadline:
                            raise Rejection('mirror_behind')
                        sleep(0.006)
                    state = old | {'active': target, 'epoch': old['epoch'] + 1}
                    published = self.board.update(state, 'promote', started)
                    self.state = state
                    return published
