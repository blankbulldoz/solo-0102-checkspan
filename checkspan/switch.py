import json
from threading import Lock
from time import monotonic, sleep, time, time_ns

from . import inputs, outbox
from .config import peer
from .errors import Rejection

POLL_SECONDS = 0.02
WAIT_LIMIT_MS = 10000


class Routing:
    def __init__(self, stores, board, gate):
        self.stores, self.board, self.gate = stores, board, gate
        self.control = Lock()
        self.board.sweep_waiting()
        self.state = board.read()

    def reload(self, data):
        started = time_ns() // 1000
        version = inputs.integer(data.get('revision'), 1, 2**31 - 1)
        quota = inputs.integer(data.get('quota'), 1, 128)
        gap = inputs.integer(data.get('gap_ms'), 0, 500)
        enabled = data.get('enabled')
        if type(enabled) is not bool:
            raise Rejection('invalid_enabled', 400)
        with self.control:
            if version != self.state['revision']:
                raise Rejection('stale_settings', revision=self.state['revision'])
            state = self.state | {'revision': version + 1, 'quota': quota, 'gap_ms': gap, 'enabled': int(enabled)}
            active = self.board.update(state, 'reload', started)
            self.state = state
            return active

    def _attempt(self, expected, started):
        # One bounded try at the cutover window; returns the published state or a reason code.
        with self.control:
            state = self.state
            if expected != state['epoch']:
                return 'superseded'
            target = peer(state['active'])
            with self.stores.connection(state['active']) as source:
                limit = min(state['quota'], 24) if state['enabled'] else 0
                if outbox.has_backlog(source, limit):
                    return 'behind'
                # Probe the candidate only once the backlog fits the short exclusive window.
                with self.stores.connection(target) as candidate:
                    candidate.execute('SELECT 1')
                    with self.gate.fence(0.075) as clear:
                        if not clear:
                            return 'busy'
                        source.execute("SET LOCAL statement_timeout='75ms'")
                        deadline = monotonic() + 0.080
                        while outbox.pending(source):
                            if not limit or monotonic() >= deadline:
                                return 'behind'
                            sleep(0.006)
                        promoted = state | {'active': target, 'epoch': state['epoch'] + 1}
                        published = self.board.update(promoted, 'promote', started)
                        self.state = promoted
                        return published

    def _settle(self, request_id, started, status, code, detail):
        with self.control:
            state = dict(self.state)
        event = {'kind': 'promote_' + status, 'requested_us': started,
                 'details': state | {'request_id': request_id}}
        self.board.resolve_promote(request_id, status, {'error': code, **detail}, event)

    def _await(self, record):
        # A duplicate delivery of an in-flight wait shares the original outcome.
        deadline = record['deadline_us'] / 1e6 + 1.5
        while record['status'] == 'waiting' and time() < deadline:
            sleep(0.025)
            record = self.board.find_promote(record['request_id']) or record
        if record['status'] == 'waiting':
            raise Rejection('promote_inflight', request_id=record['request_id'])
        return record

    def _rejoin(self, record):
        if record['status'] == 'waiting':
            record = self._await(record)
        outcome = json.loads(record['outcome']) if record['outcome'] else {}
        if record['status'] == 'promoted':
            return outcome | {'request_id': record['request_id'], 'status': 'promoted', 'replayed': True}
        code = outcome.pop('error', 'promote_' + record['status'])
        raise Rejection(code, request_id=record['request_id'], replayed=True, **outcome)

    def promote(self, data):
        started = time_ns() // 1000
        expected = inputs.integer(data.get('epoch'), 1, 2**31 - 1)
        wait_ms = inputs.integer(data.get('wait_ms', 0), 0, WAIT_LIMIT_MS)
        request_id = data.get('request_id')
        if request_id is None:
            if wait_ms:
                raise Rejection('missing_request_id', 400)
            tracked = False
        else:
            request_id = inputs.identity(request_id)
            prior = self.board.find_promote(request_id)
            if prior is not None:
                return self._rejoin(prior)
            tracked = True
        with self.control:
            current = self.state['epoch']
        if expected != current:
            raise Rejection('stale_epoch', epoch=current)
        if tracked and not self.board.begin_promote(request_id, expected, wait_ms, started,
                                                    started + wait_ms * 1000):
            return self._rejoin(self.board.find_promote(request_id))
        try:
            deadline = monotonic() + wait_ms / 1000
            result = None
            while result is None or monotonic() < deadline:
                result = self._attempt(expected, started)
                if isinstance(result, dict):
                    if not tracked:
                        return result
                    self.board.resolve_promote(request_id, 'promoted', result)
                    return result | {'request_id': request_id, 'status': 'promoted'}
                if result == 'superseded':
                    with self.control:
                        detail = {'epoch': self.state['epoch']}
                    if tracked:
                        self._settle(request_id, started, 'superseded', 'promote_superseded', detail)
                        raise Rejection('promote_superseded', request_id=request_id, **detail)
                    raise Rejection('stale_epoch', **detail)
                if monotonic() < deadline:
                    sleep(POLL_SECONDS)
            if not tracked:
                raise Rejection('mirror_behind' if result == 'behind' else 'inflight_busy')
            detail = {'epoch': self.state['epoch'], 'wait_ms': wait_ms}
            self._settle(request_id, started, 'expired', 'promote_expired', detail)
            raise Rejection('promote_expired', request_id=request_id, **detail)
        except Rejection:
            raise
        except Exception:
            if tracked:
                # Never leave a live wait row behind; an aborted wait must not take effect later.
                self.board.resolve_promote(request_id, 'expired',
                                           {'error': 'promote_expired', 'reason': 'aborted'})
            raise

    def promote_status(self, request_id):
        record = self.board.find_promote(request_id)
        if record is None:
            raise Rejection('unknown_promote', 404)
        record['outcome'] = json.loads(record['outcome']) if record['outcome'] else None
        return record
