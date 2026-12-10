"""Rehearse a duty-shift mirror backlog and keep the raw, recomputable evidence.

Both scenes start from exactly 8 confirmations left outstanding by the mirror
(``mirror_due`` rows on the authoritative side) and keep a second partition
committing continuously, so the front desk keeps taking orders the whole time.

``slow``         message transport is reachable but progress is very slow
                 (mirror enabled with quota=1, gap_ms=500).
``unreachable``  message transport is severed: the Redis TCP relay is stopped,
                 the mirror keeps its normal configuration.

Read-only state sampling is budgeted to at most 8 gateway reads per scene:
``GET /span/watch`` and ``GET /span/inventory/<side>``. Control commands
(``POST /span/reload``, ``POST /span/promote``) and an out-of-band TCP probe of
the relay port are recorded separately and are not state samples.

The transport hook is environment specific and is supplied as a command:

    SPAN_RELAY_CTL='python /path/to/relayctl.py'

where the command accepts ``up`` or ``down``.
"""
import argparse
import json
import os
import shlex
import socket
import subprocess
import sys
import threading
from pathlib import Path
from time import monotonic, perf_counter, sleep, time_ns

from .client import Client
from .workload import intent, push

SAMPLE_BUDGET = 8
SEED = 8
LOAD_TARGET = 16


def now_us():
    return time_ns() // 1000


def relay_probe(host='127.0.0.1', port=16379):
    """Out-of-band TCP reachability probe; not a gateway state sample."""
    try:
        with socket.create_connection((host, port), 0.25):
            return True
    except OSError:
        return False


def transport(action):
    command = os.getenv('SPAN_RELAY_CTL')
    if not command:
        raise SystemExit('SPAN_RELAY_CTL is required for the unreachable scene')
    result = subprocess.run(shlex.split(command) + [action], capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        raise RuntimeError(f'transport {action} failed: {result.stderr.strip()}')
    return {'action': action, 'at_us': now_us(), 'stdout': result.stdout.strip()}


class Writer(threading.Thread):
    """Continuous confirmations on one partition, independent of the mirror."""

    def __init__(self, subscription, shard, period):
        super().__init__(daemon=True)
        self.subscription, self.shard, self.period = subscription, shard, period
        self.stop, self.records = threading.Event(), []
        self.revision, self.sequence, self.lock = 0, 0, threading.Lock()

    def run(self):
        client = Client()
        try:
            while not self.stop.is_set():
                self.sequence += 1
                data = intent(self.subscription, self.shard,
                              f'{self.subscription}-s{self.shard}:{self.sequence}',
                              self.revision, self.sequence * 5)
                sample = push(client, data)
                with self.lock:
                    self.records.append(sample)
                if sample['status'] == 200:
                    self.revision = sample['received']['receipt']['revision']
                self.stop.wait(self.period)
        finally:
            client.close()

    def finish(self):
        self.stop.set()
        self.join(5)
        with self.lock:
            return list(self.records)


def latency(records):
    ms = sorted(row['ms'] for row in records)
    if not ms:
        return {'n': 0, 'p95_ms': None, 'max_ms': None}
    return {'n': len(ms), 'p95_ms': ms[max(0, int(len(ms) * .95) - 1)], 'max_ms': ms[-1]}


class Scene:
    def __init__(self, mode, run, load_period, load_seconds):
        self.mode, self.run = mode, run
        self.load_period, self.load_seconds = load_period, load_seconds
        self.client = Client()
        self.samples, self.controls, self.seed_records, self.load_records = [], [], [], []
        self.routing = {}
        self.log_offset = 0

    # -- bounded read-only state samples -----------------------------------
    def sample(self, label, path='/span/watch'):
        if len(self.samples) >= SAMPLE_BUDGET:
            raise RuntimeError('read-only sample budget exceeded')
        start, started = now_us(), perf_counter()
        data = self.get(path)
        entry = {'label': label, 'call': f'GET {path}', 'start_us': start, 'end_us': now_us(),
                 'ms': round((perf_counter() - started) * 1000, 3),
                 'relay_tcp': relay_probe(), 'data': data}
        self.samples.append(entry)
        return entry

    def get(self, path):
        # a gateway-closed keep-alive socket is not a state sample: retry once
        for attempt in (1, 2):
            code, data, _ = self.client.call(path)
            if code == 200:
                return data
            self.client.close()
            self.client = Client()
            if attempt == 2:
                raise RuntimeError(f'{path} failed: {code} {data}')

    # -- control channel ----------------------------------------------------
    def control(self, note, enabled, quota, gap_ms):
        body = self.client.ok('/span/reload', {'enabled': enabled, 'quota': quota, 'gap_ms': gap_ms,
                                               'revision': self.routing['revision']})
        self.routing = {key: body[key] for key in ('active', 'epoch', 'revision', 'enabled', 'quota', 'gap_ms')}
        self.controls.append({'note': note, 'kind': 'reload', 'state': body, 'at_us': now_us()})
        return body

    def promote_once(self, queued):
        code, body, clock = self.client.call('/span/promote', {'epoch': self.routing['epoch']})
        attempt = {'status': code, 'result': body, 'clock': clock, 'queued': queued}
        if code == 200:
            self.routing = {key: body[key] for key in ('active', 'epoch', 'revision', 'enabled', 'quota', 'gap_ms')}
        return attempt

    # -- workflow -----------------------------------------------------------
    def run_scene(self):
        watch = Path(os.getenv('SPAN_MIRROR_LOG', ''))
        self.log_offset = watch.stat().st_size if watch.is_file() else 0
        try:
            return self._run()
        finally:
            self.client.close()

    def _run(self):
        init = self.sample('S1-routing-baseline')
        self.routing = {key: init['data']['routing'][key]
                        for key in ('active', 'epoch', 'revision', 'enabled', 'quota', 'gap_ms')}
        active = self.routing['active']
        if init['data']['stores'][active]['queued']:
            raise RuntimeError('scene must start with no pending mirror rows')

        # exactly 8 confirmations left unmirrored on shard 0
        self.control('pause mirror before seeding', False, 24, 10)
        revision, offset = 0, 0
        for i in range(1, SEED + 1):
            offset += 7
            row = push(self.client, intent(self.run, 0, f'{self.run}-s0:{i}', revision, offset))
            self.seed_records.append(row)
            if row['status'] != 200 or row['received']['duplicate']:
                raise RuntimeError(f'seed failed: {row}')
            revision = row['received']['receipt']['revision']
        s0 = self.sample('S2-first-sample-eight-pending')
        if s0['data']['stores'][active]['queued'] != SEED:
            raise RuntimeError(f'expected {SEED} pending, got {s0["data"]["stores"][active]}')

        # impose the transport condition, then start the front desk load
        if self.mode == 'slow':
            if not relay_probe():
                raise RuntimeError('message transport must be reachable in the slow scene')
            self.control('enable throttled mirror quota=1 gap_ms=500', True, 1, 500)
        else:
            self.controls.append({'note': 'sever message transport', 'kind': 'transport',
                                  **transport('down')})
            if relay_probe():
                raise RuntimeError('transport still reachable after down')
            self.control('enable mirror with transport down', True, 24, 10)
        writer = Writer(self.run, 1, self.load_period)
        writer.start()

        base = s0['start_us']
        for label, at_s in (('S3-plus-1.5s', 1.5), ('S4-plus-3.2s', 3.2), ('S5-within-5s', 4.7)):
            while now_us() < base + int(at_s * 1e6):
                sleep(0.01)
            self.sample(label)
        window = {'first_sample': s0['label'], 'first_sample_start_us': base,
                  'last_evidence': self.samples[-1]['label'],
                  'last_evidence_start_us': self.samples[-1]['start_us'],
                  'elapsed_s': round((self.samples[-1]['start_us'] - base) / 1e6, 3)}
        if window['elapsed_s'] >= 5.0:
            raise RuntimeError(f'distinguishing evidence took {window["elapsed_s"]}s')
        # a control attempt inside the backlog: proves handover is refused, not just slow
        blocked = self.promote_once(self.samples[-1]['data']['stores'][active]['queued'])
        if blocked['status'] != 409 or blocked['result'].get('error') != 'mirror_behind':
            raise RuntimeError(f'handover should have been refused during backlog: {blocked}')

        # recover inside the 5s window: the slow scene restores throughput,
        # the unreachable scene restarts the message transport
        if self.mode == 'slow':
            self.control('restore normal mirror quota=24 gap_ms=10', True, 24, 10)
            recovery = {'action': 'reload mirror to quota=24 gap_ms=10', 'at_us': now_us()}
        else:
            recovered = {'note': 'restore message transport', 'kind': 'transport', **transport('up')}
            self.controls.append(recovered)
            if not relay_probe():
                raise RuntimeError('transport not reachable after up')
            recovery = {'action': 'restart redis TCP relay', 'at_us': recovered['at_us']}

        # keep the second partition committing until the load budget is spent
        while now_us() < base + int(self.load_seconds * 1e6):
            sleep(0.02)
        self.load_records = writer.finish()
        load_stopped = now_us()
        receipts = [row for row in self.load_records if row['status'] == 200]
        if len(receipts) < LOAD_TARGET:
            raise RuntimeError(f'only {len(receipts)} new receipts, need {LOAD_TARGET}')
        s6 = self.sample('S6-after-recovery-load-stopped')

        # switch-ready proof and promotion, bounded retries (control, not sampling)
        if s6['data']['stores'][active]['queued']:
            raise RuntimeError(f'backlog did not clear before switch: {s6["data"]["stores"][active]}')
        attempts, deadline = [], monotonic() + 30
        while True:
            attempt = self.promote_once(s6['data']['stores'][active]['queued'])
            attempts.append(attempt)
            if attempt['status'] == 200:
                break
            if attempt['status'] != 409 or attempt['result'].get('error') not in ('mirror_behind', 'inflight_busy'):
                raise RuntimeError(f'unexpected promote result: {attempt}')
            if monotonic() > deadline:
                raise RuntimeError('backlog did not become switchable')
            sleep(0.15)
        promote = {'first_attempt_us': attempts[0]['clock']['start_us'],
                   'success_us': attempts[-1]['clock']['end_us'],
                   'attempts': len(attempts),
                   'refused_during_backlog': {'status': blocked['status'], 'result': blocked['result'],
                                              'clock': blocked['clock'],
                                              'queued': blocked['queued'],
                                              'at_us': blocked['clock']['start_us']},
                   'rejections': [a['result'].get('error') for a in attempts[:-1]],
                   'queued_at_last_sample': s6['data']['stores'][active]['queued'],
                   'load_stopped_us': load_stopped,
                   'recovery_to_switch_s': round((attempts[-1]['clock']['end_us'] - recovery['at_us']) / 1e6, 3),
                   'samples_used': len(self.samples),
                   'result': attempts[-1]['result']}

        east = self.sample('S7-inventory-east', '/span/inventory/east?limit=10000')
        west = self.sample('S8-inventory-west', '/span/inventory/west?limit=10000')
        return self.finish(active, init, s0, window, recovery, promote, east['data'], west['data'])

    def finish(self, active, init, s0, window, recovery, promote, east, west):
        expected = {}
        for row in self.seed_records + self.load_records:
            if row['status'] == 200:
                expected[row['sent']['request_id']] = row['received']['receipt']
        identity = {'expected': len(expected), 'per_side': {}}
        for side, data in (('east', east), ('west', west)):
            rows = {row['request_id']: row for row in data['receipts']}
            identity['per_side'][side] = {
                'rows': len(rows),
                'missing': sorted(set(expected) - set(rows)),
                'extra': sorted(set(rows) - set(expected)),
                'mismatched': sorted(key for key in expected if key in rows and rows[key] != expected[key]),
                'epochs': sorted({row['epoch'] for row in rows.values()}),
                'origins': sorted({row['origin'] for row in rows.values()}),
                'request_id_collapsed': len(rows) != len(data['receipts'])}
        finals = {}
        for row in self.seed_records + self.load_records:
            if row['status'] != 200:
                continue
            receipt = row['received']['receipt']
            key = f"{receipt['subscription']}/{receipt['shard']}"
            if key not in finals or receipt['revision'] > finals[key]['revision']:
                finals[key] = {'offset_value': receipt['offset_value'], 'revision': receipt['revision']}
        positions = {}
        for side, data in (('east', east), ('west', west)):
            seen = {f"{row['subscription']}/{row['shard']}": row for row in data['positions']}
            positions[side] = {
                'all_match': all(seen.get(key, {}).get('offset_value') == value['offset_value'] and
                                 seen.get(key, {}).get('revision') == value['revision']
                                 for key, value in finals.items()),
                'rows': {key: {'offset_value': seen.get(key, {}).get('offset_value'),
                               'revision': seen.get(key, {}).get('revision')} for key in finals}}
        mirror_lines = []
        watch = Path(os.getenv('SPAN_MIRROR_LOG', ''))
        if watch.is_file():
            with watch.open('rb') as handle:
                handle.seek(self.log_offset)
                mirror_lines = handle.read().decode('utf-8', 'replace').strip().splitlines()
        worker_log = [json.loads(line) for line in mirror_lines if line.startswith('{')]
        return {
            'run': self.run, 'mode': self.mode,
            'params': {'seed': SEED, 'load_period_s': self.load_period,
                       'load_seconds': self.load_seconds, 'sample_budget': SAMPLE_BUDGET},
            'active_at_start': active, 'routing_before': init['data']['routing'],
            'samples_used': len(self.samples), 'samples': self.samples,
            'distinguish_window': window,
            'controls': self.controls, 'recovery': recovery,
            'seed_records': self.seed_records, 'load_records': self.load_records,
            'seed_summary': {'requests': len(self.seed_records),
                             'accepted': sum(r['status'] == 200 for r in self.seed_records),
                             'latency': latency(self.seed_records)},
            'load_summary': {'requests': len(self.load_records),
                             'accepted': sum(r['status'] == 200 for r in self.load_records),
                             'statuses': sorted({r['status'] for r in self.load_records}),
                             'unique_ids': len({r['sent']['request_id'] for r in self.load_records}),
                             'duplicates': sum(bool(r['received'].get('duplicate'))
                                               for r in self.load_records if r['status'] == 200),
                             'served_by': sorted({r['received'].get('served_by')
                                                  for r in self.load_records if r['status'] == 200}),
                             'latency': latency(self.load_records),
                             'revision_span': [min(r['received']['receipt']['revision'] for r in self.load_records
                                                   if r['status'] == 200),
                                               max(r['received']['receipt']['revision'] for r in self.load_records
                                                   if r['status'] == 200)],
                             'first_start_us': min(r['start_us'] for r in self.load_records),
                             'last_end_us': max(r['end_us'] for r in self.load_records)},
            'promote': promote, 'routing_after': self.routing,
            'inventory': {
                'complete': {'east': east['complete'], 'west': west['complete']},
                'summary': {'east': east['summary'], 'west': west['summary']},
                'positions_equal': east['positions'] == west['positions'],
                'fingerprints_equal': east['fingerprint'] == west['fingerprint'],
                'fingerprint': east['fingerprint'],
                'sampled_us': {'east': east['sampled_us'], 'west': west['sampled_us']},
                'positions': east['positions']},
            'identity_check': identity,
            'position_check': positions,
            'final_positions': finals,
            'mirror_worker_log': worker_log[-200:],
        }


def summarize(raw):
    """Recompute the record's derived figures from the raw samples only.

    The classification is deliberately based on two independent channels:
    the pending count on the authoritative side (is anything moving at all) and
    the message transport's own reachability (is the stream usable at all).
    A single identical pending number on one snapshot is never used as the cause.
    """
    active = raw['active_at_start']
    candidate = 'west' if active == 'east' else 'east'
    base = raw['distinguish_window']['first_sample_start_us']
    points = []
    for entry in raw['samples']:
        data = entry['data']
        offset = round((entry['start_us'] - base) / 1e6, 3)
        if 'routing' in data:
            stores, exchange = data['stores'], data['exchange']
            points.append({
                'label': entry['label'], 'offset_s': offset,
                'authority_pending': stores[active]['queued'],
                'authority_receipts': stores[active]['receipts'],
                'candidate_receipts': stores[candidate]['receipts'],
                'candidate_pending': stores[candidate]['queued'],
                'exchange': exchange, 'transport_tcp': entry['relay_tcp']})
        else:
            points.append({'label': entry['label'], 'offset_s': offset,
                           'inventory': data['side'], 'summary': data['summary'],
                           'complete': data['complete']})
    starts = {entry['label']: entry['start_us'] for entry in raw['samples']}
    window = [p for p in points if 'authority_pending' in p and
              raw['distinguish_window']['first_sample_start_us'] <= starts[p['label']] <=
              raw['distinguish_window']['last_evidence_start_us']]
    drained = any(p['candidate_receipts'] > window[0]['candidate_receipts'] for p in window[1:])
    exchange_up = all('unavailable' not in p['exchange'] for p in window)
    moving = window[-1]['authority_pending'] < window[0]['authority_pending'] and drained
    if moving and exchange_up:
        verdict = 'transport reachable, progress slow: 继续观察'
    elif not exchange_up and not drained:
        verdict = 'transport unreachable: 恢复消息传送'
    else:
        verdict = 'inconclusive: 需要更多采样'
    return {'run': raw['run'], 'mode': raw['mode'],
            'samples_used': raw['samples_used'], 'budget': raw['params']['sample_budget'],
            'window_s': raw['distinguish_window']['elapsed_s'],
            'points': points, 'verdict': verdict,
            'transport_up_all_window': exchange_up,
            'candidate_receipts_grew': drained,
            'pending_delta_in_window': window[-1]['authority_pending'] - window[0]['authority_pending'],
            'candidate_growth_in_window': window[-1]['candidate_receipts'] - window[0]['candidate_receipts'],
            'authority_receipt_growth_in_window': window[-1]['authority_receipts'] - window[0]['authority_receipts'],
            'relay_tcp_in_window': [p['transport_tcp'] for p in window],
            'exchange_in_window': [p['exchange'] for p in window],
            'promote': raw['promote'], 'recovery': raw['recovery'],
            'load_summary': raw['load_summary'], 'seed_summary': raw['seed_summary'],
            'load_revisions_contiguous': raw['load_summary']['revision_span'][1] -
                                          raw['load_summary']['revision_span'][0] + 1 ==
                                          raw['load_summary']['accepted'],
            'identity_check': raw['identity_check'], 'position_check': raw['position_check'],
            'inventory_complete': raw['inventory']['complete'],
            'fingerprints_equal': raw['inventory']['fingerprints_equal'],
            'positions_equal': raw['inventory']['positions_equal'],
            'mirror_wait_events': len(raw['mirror_worker_log']),
            'mirror_wait_reasons': sorted({row.get('reason') for row in raw['mirror_worker_log']})}


def main():
    parser = argparse.ArgumentParser(description='镜写欠账的两类现场复现与复算')
    sub = parser.add_subparsers(dest='command', required=True)
    run = sub.add_parser('run')
    run.add_argument('mode', choices=('slow', 'unreachable'))
    run.add_argument('--run', required=True, help='订阅名前缀，需唯一')
    run.add_argument('--out', required=True)
    run.add_argument('--load-period', type=float, default=1.0)
    run.add_argument('--load-seconds', type=float, default=18.0)
    show = sub.add_parser('summarize')
    show.add_argument('file')
    args = parser.parse_args()
    if args.command == 'run':
        raw = Scene(args.mode, args.run, args.load_period, args.load_seconds).run_scene()
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(raw, ensure_ascii=False, indent=2))
        print(json.dumps(summarize(raw), ensure_ascii=False, indent=2))
    else:
        print(json.dumps(summarize(json.loads(Path(args.file).read_text())), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
