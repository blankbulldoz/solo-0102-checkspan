"""镜写恢复验收（checkspan recovery acceptance）。

把镜写进程重启时的两个恢复分支放在同一轮里一起验：

* ``authority_only``（A 类，>=16 条）：确认只在当时的权威库，候选库没有，
  权威库 ``mirror_due=true``；重启后必须由镜写进程补到候选库。
* ``candidate_pending_message``（B 类，>=16 条）：确认已经持久化在候选库，
  但对应的 Stream 消息已投递到消费者 PEL、尚未确认；重启后重复投递必须被
  幂等消化（``replica.apply`` 命中同一回执即 no-op），分区位置不得再次推进。

同一轮还包含：

* 8 路背景写入（独立 HTTP 连接，分区 0..7），全程跨越一次正切与一次回切；
* 两次 ``POST /span/promote`` 的客户端实测往返窗口都必须与背景确认窗口相交；
* 每个涉及分区的修订历史都能由验收方记录的请求链独立复算，并与两侧库存、
  公开历史分页三者对齐；
* 用同一轮导出的验收材料做身份替换反例：两侧总数相等但一个已确认身份被替换时，
  同一套裁决必须判失败并指出原身份。

宿主机一键编排见 ``scripts/recovery_acceptance.sh``（通过标记文件协调
``docker compose restart mirrorworker``）。也可以用 ``--worker-control-cmd``
接入本机/自定义的进程控制脚本。

输出：stdout 打印完整 JSON 报告；``--out`` 同时落盘。任何验收项不通过时
进程以非零码退出。
"""

import argparse
import json
import os
import subprocess
import sys
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Lock
from time import monotonic, sleep, time_ns
from uuid import uuid4

from checkspan.config import SIDES
from checkspan.exchange import STREAM, Exchange
from checkspan.fingerprint import digest
from checkspan.stores import Stores

from .client import Client
from .control import reload_policy
from .observations import window
from .workload import intent, push

# ---------------------------------------------------------------------------
# 常量与计时
# ---------------------------------------------------------------------------

SCHEMA = 'checkspan.recovery-acceptance/v1'
BUDGET_SECONDS = 60
MIN_PER_CLASS = 16
CLASS_TARGET = 24              # 8 个场景分区 × 每分区 3 条
A_SHARDS = list(range(20, 28))  # A 类专用分区，与 0..7 背景分区隔离
B_SHARDS = list(range(30, 38))  # B 类专用分区
PER_SHARD = CLASS_TARGET // len(A_SHARDS)
RECEIPT_COLUMNS = ('request_id', 'subscription', 'shard', 'offset_value',
                   'revision', 'epoch', 'origin')


def now_us():
    return time_ns() // 1000


def log(message):
    print(f'[recovery {now_us()}] {message}', file=sys.stderr, flush=True)


class AcceptanceAbort(RuntimeError):
    """硬前提失败：无法继续构造或观察现场。"""


# ---------------------------------------------------------------------------
# 就绪闸门
# ---------------------------------------------------------------------------

def wait_ready(client, stores, exchange, timeout=25):
    """服务、两个依赖库与消息流全部就绪；返回 (ready_us, 路由状态)。"""
    deadline = monotonic() + timeout
    last = 'not started'
    while monotonic() < deadline:
        try:
            code, health, _ = client.call('/health')
            if code == 200 and isinstance(health, dict) and health.get('ready'):
                for side in SIDES:
                    with stores.connection(side) as conn:
                        conn.execute('SELECT 1')
                exchange.prepare()
                exchange.bus.ping()
                watch = client.ok('/span/watch')
                return now_us(), watch['routing']
            last = f'health code={code} body={health}'
        except Exception as error:  # 启动期依赖未就绪属正常，继续轮询
            last = f'{type(error).__name__}: {error}'
        sleep(0.2)
    raise AcceptanceAbort(f'服务及依赖在 {timeout}s 内未就绪：{last}')


# ---------------------------------------------------------------------------
# 镜写进程控制（标记协调 / 外部命令两种后端）
# ---------------------------------------------------------------------------

class CommandWorkerControl:
    """通过外部脚本控制镜写进程：脚本以 stop|restart|start 为唯一参数。"""

    backend = 'command'

    def __init__(self, command):
        self.command = command

    def _op(self, op):
        log(f'worker-control via command: {self.command} {op}')
        proc = subprocess.run([self.command, op], capture_output=True,
                              text=True, timeout=90)
        if proc.returncode != 0:
            raise AcceptanceAbort(
                f'镜写控制命令 {op} 失败 rc={proc.returncode}: '
                f'{proc.stderr[-400:]}')
        return {'backend': self.backend, 'op': op, 'rc': proc.returncode,
                'output_tail': (proc.stdout or '')[-300:]}

    def stop(self):
        return self._op('stop')

    def restart(self):
        return self._op('restart')


class MarkerWorkerControl:
    """与宿主机监视者通过共享目录交换请求/完成标记。

    模块写 ``<seq>-<op>-<ts>.request``（原子 rename），监视者执行真实的
    compose 停/启后写同名 ``.done``。这与 scripts/recovery_acceptance.sh
    的 watcher 是同一协议。
    """

    backend = 'marker'

    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.seq = 0

    def _request(self, op):
        self.seq += 1
        token = f'{self.seq:02d}-{op}-{now_us()}'
        request_path = self.directory / f'{token}.request'
        done_path = self.directory / f'{token}.done'
        payload = {'seq': self.seq, 'op': op, 'token': token,
                   'requested_us': now_us()}
        tmp_path = self.directory / f'{token}.request.tmp'
        tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
        os.replace(tmp_path, request_path)
        log(f'worker-control marker {op}: {request_path.name}')
        deadline = monotonic() + 90
        while monotonic() < deadline:
            if done_path.exists():
                try:
                    info = json.loads(done_path.read_text(encoding='utf-8'))
                except (ValueError, OSError):
                    info = {'raw': done_path.read_text(encoding='utf-8', errors='replace')[:200]}
                return {'backend': self.backend, 'op': op, 'token': token,
                        'done': info}
            sleep(0.05)
        raise AcceptanceAbort(f'镜写控制标记 {op} 在 {self.directory} 无人应答')

    def stop(self):
        return self._request('stop')

    def restart(self):
        return self._request('restart')


def build_worker_control(args):
    command = args.worker_control_cmd or os.getenv('SPAN_WORKER_CONTROL_CMD')
    if command:
        return CommandWorkerControl(command)
    return MarkerWorkerControl(args.coord_dir)


# ---------------------------------------------------------------------------
# 8 路背景写入（带“请求开始”触点，用于控制窗口交叠的确定性锚定）
# ---------------------------------------------------------------------------

class TappedClient(Client):
    def __init__(self, tap):
        super().__init__()
        self.tap = tap

    def call(self, path, body=None):
        self.tap.set()  # 在实测往返计时开始前发出触点
        return super().call(path, body)


class BackgroundLoad:
    def __init__(self, run, lanes, period_seconds):
        self.run = run
        self.lanes = lanes
        self.period = period_seconds
        self.tap = Event()
        self.stop_event = Event()
        self.ledger = []
        self.ledger_lock = Lock()
        self.pool = ThreadPoolExecutor(max_workers=lanes,
                                       thread_name_prefix='bg-writer')
        self.futures = [self.pool.submit(self._writer, shard)
                        for shard in range(lanes)]

    def _writer(self, shard):
        client = TappedClient(self.tap)
        revision = 0
        sequence = 0
        sent = ok = 0
        try:
            while not self.stop_event.is_set():
                sequence += 1
                data = intent(self.run, shard,
                              f'{self.run}-bg-s{shard}:{sequence}',
                              revision, sequence * 3)
                sample = push(client, data)
                with self.ledger_lock:
                    self.ledger.append(sample)
                sent += 1
                if sample['status'] == 200:
                    ok += 1
                    revision = sample['received']['receipt']['revision']
                self.stop_event.wait(self.period)
        finally:
            client.close()
        return {'shard': shard, 'sent': sent, 'ok': ok}

    def arm_tap(self, timeout=2.0):
        """清除触点并等待下一个背景请求开始；返回是否等到。"""
        self.tap.clear()
        return self.tap.wait(timeout)

    def finish(self):
        self.stop_event.set()
        self.pool.shutdown(wait=True)
        stats = [future.result() for future in self.futures]
        records = sorted(self.ledger, key=lambda row: row['start_us'])
        return records, stats


# ---------------------------------------------------------------------------
# 单侧一致读视图（按本轮订阅过滤）
# ---------------------------------------------------------------------------

def run_receipts(stores, side, run, include_due=False):
    columns = ','.join(RECEIPT_COLUMNS) + (',mirror_due' if include_due else '')
    with stores.connection(side) as conn:
        rows = conn.execute(
            f'SELECT {columns} FROM confirmations '
            f'WHERE subscription=%s ORDER BY shard, revision', (run,)).fetchall()
    return [dict(row) for row in rows]


def run_positions(stores, side, run, shards=None):
    with stores.connection(side) as conn:
        rows = conn.execute(
            'SELECT shard, offset_value, revision FROM positions '
            'WHERE subscription=%s ORDER BY shard', (run,)).fetchall()
    positions = {row['shard']: {'offset_value': row['offset_value'],
                                'revision': row['revision']} for row in rows}
    if shards is not None:
        return {shard: positions.get(shard) for shard in shards}
    return positions


def wait_for(predicate, timeout, interval=0.05, label='condition'):
    deadline = monotonic() + timeout
    last_error = None
    while monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except Exception as error:  # 轮询期间的瞬时库/流错误可重试
            last_error = f'{type(error).__name__}: {error}'
        sleep(interval)
    raise AcceptanceAbort(f'等待条件超时（{timeout}s）：{label}；最后错误：{last_error}')


def wait_global_converged(client, timeout=20):
    """两侧 mirror_due 全清、Stream 组无 PEL/lag。"""
    def ready():
        watch = client.ok('/span/watch')
        stores = watch.get('stores', {})
        queued = 0
        for side in SIDES:
            summary = stores.get(side) or {}
            if summary.get('unavailable') or 'queued' not in summary:
                return None
            queued += int(summary['queued'])
        broker = watch.get('exchange') or {}
        if broker.get('unavailable'):
            return None
        if queued != 0 or int(broker.get('pending', 0)) != 0 \
                or int(broker.get('lag', 0)) != 0:
            return None
        return watch
    return wait_for(ready, timeout, 0.05, '两侧账项与消息流追平')


# ---------------------------------------------------------------------------
# 现场制造：全部经过 POST /span/confirm 接收路径
# ---------------------------------------------------------------------------

def create_scene(client, run, tag, shards, per_shard):
    """在指定分区上按修订链逐档提交，逐条留痕。"""
    items = []
    revision_by_shard = {shard: 0 for shard in shards}
    for step in range(per_shard):
        for shard in shards:
            sequence = step + 1
            request_id = f'{run}-{tag}-s{shard}-{sequence}'
            offset = step * 10 + shard * 100 + 1  # 每分区严格递增
            data = intent(run, shard, request_id, revision_by_shard[shard], offset)
            sample = push(client, data)
            if sample['status'] != 200:
                raise AcceptanceAbort(
                    f'场景 {tag} 身份 {request_id} 接收失败：'
                    f'status={sample["status"]} body={sample.get("received")}')
            payload = sample['received']
            if payload.get('duplicate'):
                raise AcceptanceAbort(f'场景身份 {request_id} 被误判为重复')
            receipt = payload['receipt']
            if receipt['revision'] != revision_by_shard[shard] + 1:
                raise AcceptanceAbort(
                    f'场景 {tag} 分区 {shard} 修订链异常：'
                    f'期望 {revision_by_shard[shard] + 1}，实际 {receipt["revision"]}')
            revision_by_shard[shard] = receipt['revision']
            items.append({
                'class': tag,
                'request_id': request_id,
                'subscription': run,
                'shard': shard,
                'sequence': sequence,
                'sent': data,
                'status': sample['status'],
                'round_trip_us': {
                    'start_us': sample['start_us'],
                    'end_us': sample['end_us'],
                    'ms': sample['ms'],
                },
                'receipt': receipt,
                'served_by': payload.get('served_by'),
                'served_epoch': payload.get('served_epoch'),
                'initial_presence': None,  # 封场普查后回填
            })
    return items


def stamp_initial_presence(items, east_rows, west_rows, replay_ids=None):
    east_by_id = {row['request_id']: row for row in east_rows}
    west_by_id = {row['request_id']: row for row in west_rows}
    replay_ids = replay_ids or {}
    for item in items:
        rid = item['request_id']
        east_row = east_by_id.get(rid)
        west_row = west_by_id.get(rid)
        if item['class'] == 'a':
            # A 类：封场时只在权威库，且仍待镜写。
            item['initial_presence'] = {
                'initial_side': 'east-authority-only',
                'east': {'present': east_row is not None,
                         'mirror_due': bool(east_row and east_row.get('mirror_due'))},
                'west': {'present': west_row is not None},
                'stream_pending': False,
            }
        else:
            # B 类：候选库已有同一回执，消息已在消费者 PEL 中待确认。
            item['initial_presence'] = {
                'initial_side': 'west-candidate-applied-message-pending',
                'east': {'present': east_row is not None,
                         'mirror_due': bool(east_row and east_row.get('mirror_due'))},
                'west': {'present': west_row is not None,
                         'identical_receipt': west_row == item['receipt']},
                'stream_pending': rid in replay_ids,
                'stream_message_id': replay_ids.get(rid),
            }


# ---------------------------------------------------------------------------
# 控制操作与交叠窗口
# ---------------------------------------------------------------------------

def cut_with_window(client, load, name, timeout=15):
    watch = client.ok('/span/watch')
    epoch = watch['routing']['epoch']
    attempts = []
    deadline = monotonic() + timeout
    while True:
        load.arm_tap(2.0)  # 尽量让控制窗口的起点落在一个背景往返附近
        code, body, clock = client.call('/span/promote', {'epoch': epoch})
        attempts.append({'status': code, 'clock': clock, 'response': body})
        if code == 200:
            return ({'name': name, 'epoch_before': epoch,
                     'active_before': watch['routing']['active'],
                     'requested_us': body['requested_us'],
                     'effective_us': body['effective_us'],
                     'operation': clock,
                     'new_active': body.get('active'),
                     'epoch_after': body.get('epoch')}, attempts)
        if code == 409 and body.get('error') in ('mirror_behind', 'inflight_busy') \
                and monotonic() < deadline:
            log(f'{name} 收到 {body.get("error")}，50ms 后按同一纪元重试')
            sleep(0.05)
            continue
        raise AcceptanceAbort(f'{name} 切换失败：status={code} body={body}')


def compute_windows(actions, records):
    result = []
    for action in actions:
        stats = window(records, action)
        result.append({
            'name': action['name'],
            'epoch_before': action['epoch_before'],
            'epoch_after': action['epoch_after'],
            'active_before': action['active_before'],
            'active_after': action['new_active'],
            'requested_us': action['requested_us'],
            'effective_us': action['effective_us'],
            'control_round_trip_us': action['operation'],
            'overlap_window': stats,
            'overlap_ok': stats['overlap'] >= 1,
        })
    return result


# ---------------------------------------------------------------------------
# 历史复算与材料裁决（真实轮次与身份替换反例共用同一套逻辑）
# ---------------------------------------------------------------------------

def build_canonical_chains(bg_records, scene_items):
    """从验收方自己发出并收到的请求，按分区复算无洞修订链。"""
    grouped = {}
    for sample in bg_records:
        if sample['status'] != 200:
            continue
        receipt = sample['received']['receipt']
        grouped.setdefault(receipt['shard'], []).append({
            'request_id': receipt['request_id'],
            'subscription': receipt['subscription'],
            'shard': receipt['shard'],
            'offset_value': receipt['offset_value'],
            'revision': receipt['revision'],
            'epoch': receipt['epoch'],
            'origin': receipt['origin'],
            'expected_revision': sample['sent']['expected_revision'],
            'source': 'background-8lanes',
        })
    for item in scene_items:
        receipt = item['receipt']
        grouped.setdefault(item['shard'], []).append({
            'request_id': receipt['request_id'],
            'subscription': receipt['subscription'],
            'shard': item['shard'],
            'offset_value': receipt['offset_value'],
            'revision': receipt['revision'],
            'epoch': receipt['epoch'],
            'origin': receipt['origin'],
            'expected_revision': item['sent']['expected_revision'],
            'source': f'scene-{item["class"]}',
        })
    chains = {}
    for shard, rows in grouped.items():
        rows.sort(key=lambda row: row['revision'])
        revisions = [row['revision'] for row in rows]
        if revisions != list(range(1, len(rows) + 1)):
            raise AcceptanceAbort(f'分区 {shard} 修订链有洞：{revisions}')
        for position, row in enumerate(rows):
            if row['expected_revision'] != row['revision'] - 1:
                raise AcceptanceAbort(
                    f'分区 {shard} 身份 {row["request_id"]} 的 expected_revision '
                    f'{row["expected_revision"]} 与修订 {row["revision"]} 不衔接')
            if position and row['offset_value'] <= rows[position - 1]['offset_value']:
                raise AcceptanceAbort(f'分区 {shard} 位置未严格前进：{revisions}')
        chains[shard] = rows
    return chains


def compare_rows_to_chains(chains, store_rows, label):
    """把单侧导出的确认行与复算链逐修订对齐，返回结构化不符项。"""
    findings = []
    by_shard = {}
    for row in store_rows:
        by_shard.setdefault(row['shard'], []).append(row)
    expected_shards = set(chains)
    actual_shards = set(by_shard)
    if expected_shards != actual_shards:
        findings.append({
            'code': 'shard_set_mismatch', 'material': label,
            'missing_shards': sorted(expected_shards - actual_shards),
            'extra_shards': sorted(actual_shards - expected_shards),
        })
    for shard, expected in chains.items():
        actual = sorted(by_shard.get(shard, []), key=lambda row: row['revision'])
        expected_revisions = [row['revision'] for row in expected]
        actual_revisions = [row['revision'] for row in actual]
        if actual_revisions != expected_revisions:
            findings.append({
                'code': 'revision_chain_mismatch', 'material': label, 'shard': shard,
                'expected_revisions': expected_revisions,
                'actual_revisions': actual_revisions,
            })
            continue
        for expected_row, actual_row in zip(expected, actual):
            for column in RECEIPT_COLUMNS:
                if actual_row.get(column) != expected_row[column]:
                    finding = {
                        'code': 'identity_replaced' if column == 'request_id'
                        else 'receipt_field_mismatch',
                        'material': label, 'shard': shard,
                        'revision': expected_row['revision'], 'field': column,
                        'original_request_id': expected_row['request_id']
                        if column == 'request_id' else None,
                        'expected': expected_row[column],
                        'seen': actual_row.get(column),
                    }
                    if column == 'request_id':
                        finding['replacement_request_id'] = actual_row.get('request_id')
                    findings.append(finding)
    return findings


def run_scoped_fingerprint(rows):
    ordered = [{column: row[column] for column in RECEIPT_COLUMNS}
               for row in sorted(rows, key=lambda row: (row['shard'], row['revision']))]
    return digest(ordered)


def verify_history_pages(client, run, chains):
    """通过公开历史接口分页复算每个分区的顺序。"""
    details = {}
    for shard, expected in sorted(chains.items()):
        collected = []
        after = 0
        pages = 0
        while True:
            path = f'/span/position/{run}/{shard}?after={after}&limit=100'
            position_view = client.ok(path)
            pages += 1
            page = position_view['history']
            collected.extend(page)
            if len(page) < 100:
                break
            after = page[-1]['revision']
            if pages > 30:
                raise AcceptanceAbort(f'分区 {shard} 历史分页超过 30 页，疑似翻页异常')
        actual = [(row['request_id'], row['revision'], row['offset_value'],
                   row['epoch'], row['origin']) for row in collected]
        wanted = [(row['request_id'], row['revision'], row['offset_value'],
                   row['epoch'], row['origin']) for row in expected]
        details[shard] = {
            'records': len(collected), 'pages': pages,
            'order_recomputable': actual == wanted,
            'served_by': position_view['served_by'],
            'position': position_view['position'],
        }
        if actual != wanted:
            raise AcceptanceAbort(f'分区 {shard} 公开历史顺序与复算链不一致')
    return details


def identity_swap_probe(chains, west_material, east_count, west_count):
    """用同一轮材料做身份替换反例：总数不变，换掉一个已确认身份。"""
    original = next(
        row for shard in A_SHARDS for row in chains.get(shard, [])
        if row['source'] == 'scene-a')
    original_id = original['request_id']
    replacement_id = f'{original_id}-swapped'
    tampered = deepcopy(west_material)
    hits = [row for row in tampered if row['request_id'] == original_id]
    if len(hits) != 1:
        raise AcceptanceAbort(f'身份替换反例目标不唯一：{original_id} 命中 {len(hits)} 行')
    hits[0]['request_id'] = replacement_id  # 仅改证据材料中的身份，总数保持不变
    tampered_count = len(tampered)

    tampered_findings = compare_rows_to_chains(chains, tampered, 'west-material-tampered')
    identity_findings = [f for f in tampered_findings
                         if f['code'] == 'identity_replaced'
                         and f.get('original_request_id') == original_id
                         and f.get('replacement_request_id') == replacement_id]
    clean_findings = compare_rows_to_chains(chains, west_material, 'west-material')
    detected = bool(identity_findings)
    return {
        'method': 'deep-copy-of-same-round-west-inventory; replace one confirmed '
                  'request_id without changing row count or revision keys',
        'equal_total_counts': {
            'east_run_receipts': east_count,
            'west_run_receipts': west_count,
            'tampered_run_receipts': tampered_count,
            'all_equal': east_count == west_count == tampered_count,
        },
        'original_request_id': original_id,
        'original_shard': original['shard'],
        'original_revision': original['revision'],
        'replacement_request_id': replacement_id,
        'adjudicator_on_tampered': {
            'passed': not tampered_findings,
            'findings': tampered_findings,
            'primary_finding': identity_findings[0] if identity_findings else None,
        },
        'adjudicator_on_untampered_west': {
            'passed': not clean_findings,
            'findings': clean_findings,
        },
        'detected_and_names_original': detected,
    }


# ---------------------------------------------------------------------------
# 主验收流程
# ---------------------------------------------------------------------------

def run_acceptance(args):
    started_us = now_us()
    client = Client()
    stores = Stores()
    exchange = Exchange()
    checks = []

    def add_check(check_id, title, ok, **detail):
        checks.append({'id': check_id, 'title': title, 'ok': bool(ok), 'detail': detail})
        log(f'check {check_id}: {"PASS" if ok else "FAIL"} — {title}')
        return bool(ok)

    report = {
        'schema': SCHEMA,
        'started_us': started_us,
        'run_id': None,
        'environment': {
            'span_url': os.getenv('SPAN_URL', 'http://127.0.0.1:8102'),
            'broker': os.getenv('SPAN_BROKER', 'redis://localhost:6379/0'),
            'board': os.getenv('SPAN_BOARD', 'board.db'),
            'worker_control_backend': None,
        },
        'parameters': {'lanes': args.lanes, 'class_target': args.class_target,
                       'per_shard': args.per_shard,
                       'min_per_class': MIN_PER_CLASS, 'period_ms': args.period_ms,
                       'budget_seconds': args.budget_seconds},
        'readiness': {},
        'scene': {'class_a_authority_only': {}, 'class_b_candidate_pending': {},
                  'construction': {}},
        'worker_restart': {},
        'recovery': {},
        'background': {},
        'cuts': [],
        'history_recompute': {},
        'bilateral': {},
        'identity_swap_probe': None,
        'checks': checks,
        'verdict': {'passed': False, 'failures': []},
    }

    load = None
    try:
        ready_us, routing0 = wait_ready(client, stores, exchange, args.readiness_timeout)
        report['ready_us'] = ready_us
        report['readiness'] = {'ready_us': ready_us, 'routing_before': routing0}
        ready_elapsed_ms = (ready_us - started_us) / 1000
        add_check('readiness', '服务、双库与消息流在轮询窗口内就绪', True,
                  wait_ms=round(ready_elapsed_ms, 1), active=routing0['active'],
                  epoch=routing0['epoch'])

        run_id = 'recov-' + uuid4().hex[:10]
        report['run_id'] = run_id
        log(f'本轮验收订阅 {run_id}；初始路由 {routing0["active"]} epoch={routing0["epoch"]}')

        control = build_worker_control(args)
        report['environment']['worker_control_backend'] = control.backend

        # 镜写调成快批小间隔并确认生效（持久控制状态，重启后的新进程也会读到）。
        enable_state = reload_policy(client, True, quota=48, gap_ms=2)
        sleep(0.35)

        load = BackgroundLoad(run_id, args.lanes, args.period_ms / 1000.0)
        sleep(0.35)
        add_check('background_started', f'{args.lanes} 路背景写入已启动',
                  len(load.futures) == args.lanes, lanes=args.lanes,
                  period_ms=args.period_ms, shards=list(range(args.lanes)))

        # ---- B 类种子：先走真实镜写把回执持久化到候选库并确认消息 ----------
        scene_b = create_scene(client, run_id, 'b', B_SHARDS, args.per_shard)
        b_ids = {item['request_id'] for item in scene_b}

        def b_seeded():
            west_rows = run_receipts(stores, 'west', run_id)
            west_by_id = {row['request_id']: row for row in west_rows}
            if not all(west_by_id.get(item['request_id']) == item['receipt']
                       for item in scene_b):
                return None
            east_rows = run_receipts(stores, 'east', run_id, include_due=True)
            east_by_id = {row['request_id']: row for row in east_rows}
            if not all(east_by_id[rid]['mirror_due'] is False for rid in b_ids
                       if rid in east_by_id):
                return None
            broker = exchange.state()
            if broker.get('pending', 0) or broker.get('lag', 0):
                return None
            return True

        wait_for(b_seeded, 12, 0.05, 'B 类种子经真实镜写落候选库并清消息')
        b_pos_before = run_positions(stores, 'west', run_id, B_SHARDS)
        b_receipts_before = {row['request_id']: row
                              for row in run_receipts(stores, 'west', run_id)}
        log(f'B 类种子 {len(scene_b)} 条已在两侧对齐，候选位置快照 '
            f'{json.dumps(b_pos_before, ensure_ascii=False)}')

        # ---- 暂停镜写，制造 A 类：只进权威库的持久确认 --------------------
        reload_policy(client, False, quota=48, gap_ms=2)
        sleep(0.15)
        scene_a = create_scene(client, run_id, 'a', A_SHARDS, args.per_shard)
        a_ids = {item['request_id'] for item in scene_a}

        # ---- 停镜写进程：为 B 类构造“候选已落地、消息仍 PEL”的崩溃残留 ----
        stop_info = control.stop()
        stopped_us = now_us()
        sleep(0.25)

        east_stopped = run_receipts(stores, 'east', run_id, include_due=True)
        west_stopped = run_receipts(stores, 'west', run_id)

        # 停进程瞬间若有在途批次残留在同一消费者 PEL，先排空。这些确认在权威
        # outbox 仍有 mirror_due 兜底（或候选已提交、重投幂等），不会丢账。
        stale_pel = []
        for _ in range(20):
            pending = exchange.deliver(48)
            if not pending:
                break
            stale_pel.extend(pending)
            exchange.complete([message_id for message_id, _ in pending])
        if stale_pel:
            log(f'停止镜写时排空残留 PEL 消息 {len(stale_pel)} 条（由 outbox 兜底重放）')

        # 用同一回执信封重投并以真实消费者名投递进 PEL，但绝不 ACK。
        b_envelopes = [item['receipt'] for item in scene_b]
        exchange.prepare()
        exchange.publish(b_envelopes)
        delivered = exchange.deliver(len(b_envelopes))
        if len(delivered) != len(b_envelopes):
            raise AcceptanceAbort(
                f'B 类 PEL 现场投递数不符：{len(delivered)} != {len(b_envelopes)}')
        # delivered 元素为 (stream_message_id, receipt_row)；此刻消息已进入
        # 消费者 mirrorworker 的 PEL，但本验收不调用 complete（不 ACK）。
        replay_message_ids = [message_id for message_id, _ in delivered]
        replay_by_request = {row['request_id']: message_id
                             for message_id, row in delivered}
        pel_state = exchange.state()

        stamp_initial_presence(scene_a, east_stopped, west_stopped)
        stamp_initial_presence(scene_b, east_stopped, west_stopped,
                               replay_by_request)

        census = {
            'at_us': stopped_us,
            'east_run_receipts': len(east_stopped),
            'west_run_receipts': len(west_stopped),
            'east_a_mirror_due': sum(
                1 for row in east_stopped
                if row['request_id'] in a_ids and row['mirror_due']),
            'west_a_present': sum(
                1 for row in west_stopped if row['request_id'] in a_ids),
            'west_b_present': sum(
                1 for row in west_stopped if row['request_id'] in b_ids),
            'stream_group_after_injection': pel_state,
            'replay_message_ids': replay_message_ids,
        }
        report['scene'] = {
            'class_a_authority_only': {
                'required_min': MIN_PER_CLASS,
                'count': len(scene_a),
                'shards': A_SHARDS,
                'items': scene_a,
            },
            'class_b_candidate_pending': {
                'required_min': MIN_PER_CLASS,
                'count': len(scene_b),
                'shards': B_SHARDS,
                'items': scene_b,
                'pel_message_ids': replay_message_ids,
            },
            'census_before_restart': census,
            'stale_pel_drained': len(stale_pel),
            'construction': {
                'class_a': 'mirror paused via POST /span/reload(enabled=false); '
                           'all class-A confirms committed through POST /span/confirm '
                           'to the active authority with mirror_due=true and were never '
                           'published because the worker skips outbox publishing while '
                           'disabled.',
                'class_b': 'class-B confirms first flowed through the real mirror to the '
                           'candidate and were acked; the worker was then stopped and the '
                           'identical receipt envelopes were XADDed and delivered into the '
                           'projector group PEL under consumer mirrorworker without XACK, '
                           'reconstructing the crash residual "applied on candidate but '
                           'message still pending".',
                'restart_subject': 'the deployed checkspan.mirrorworker process '
                                   '(container service mirrorworker in Compose).',
            },
        }

        add_check('scene_a_size', 'A 类（只在权威库）现场至少 16 条',
                  len(scene_a) >= MIN_PER_CLASS, count=len(scene_a),
                  target=args.class_target, min_required=MIN_PER_CLASS)
        add_check('scene_b_size', 'B 类（候选已确认/消息待确认）现场至少 16 条',
                  len(scene_b) >= MIN_PER_CLASS, count=len(scene_b),
                  target=args.class_target, min_required=MIN_PER_CLASS)
        add_check('scene_a_initial_placement',
                  '封场普查：A 类全部在权威库且 mirror_due、候选库缺失',
                  census['east_a_mirror_due'] == len(scene_a)
                  and census['west_a_present'] == 0,
                  census=census)
        add_check('scene_b_initial_placement',
                  '封场普查：B 类全部已在候选库且重投消息位于 PEL',
                  census['west_b_present'] == len(scene_b)
                  and pel_state.get('pending', 0) >= len(scene_b)
                  and all(item['initial_presence']['stream_pending']
                          for item in scene_b),
                  pel=pel_state)

        # ---- 恢复重启：先持久化“开启镜写”，再重启真实镜写进程 --------------
        enable_after_stop = reload_policy(client, True, quota=48, gap_ms=2)
        restart_requested_us = now_us()
        restart_info = control.restart()
        restart_done_us = now_us()
        report['worker_restart'] = {
            'stop': stop_info, 'stopped_us': stopped_us,
            'restart_requested_us': restart_requested_us,
            'restart_done_us': restart_done_us,
            'restart': restart_info,
            'settings_after_stop': {key: enable_after_stop.get(key)
                                   for key in ('revision', 'enabled', 'quota', 'gap_ms',
                                               'active', 'epoch')},
        }
        add_check('worker_restart', '镜写进程已执行停止并重新启动',
                  bool(restart_info), control_backend=control.backend)

        # ---- 等待两个恢复分支被同一个新进程消化 ----------------------------
        def recovery_observed():
            east = {row['request_id']: row
                    for row in run_receipts(stores, 'east', run_id, include_due=True)}
            west = {row['request_id']: row
                    for row in run_receipts(stores, 'west', run_id)}
            # A：逐条补齐到候选库，回执原文逐字段一致；权威侧待办清零。
            for item in scene_a:
                receipt = item['receipt']
                west_row = west.get(item['request_id'])
                if west_row is None or any(
                        west_row.get(column) != receipt[column]
                        for column in RECEIPT_COLUMNS):
                    return None
                east_row = east.get(item['request_id'])
                if east_row is None or east_row['mirror_due'] is not False:
                    return None
            # B：候选回执与位置必须停在重启前快照，重复投递不得二次推进。
            for shard in B_SHARDS:
                current = run_positions(stores, 'west', run_id, [shard]).get(shard)
                if current != b_pos_before.get(shard):
                    return {'position_drift': {'shard': shard,
                                               'before': b_pos_before.get(shard),
                                               'after': current}}
            for rid, before_row in b_receipts_before.items():
                if west.get(rid) != before_row:
                    return {'receipt_drift': rid}
            # Stream：PEL/lag 清零，且本次重投的具体消息 ID 已 XACK+XDEL。
            broker = exchange.state()
            if broker.get('pending', 0) != 0 or broker.get('lag', 0) != 0:
                return None
            for message_id in replay_message_ids:
                if exchange.bus.xrange(STREAM, message_id, message_id):
                    return {'replay_message_remains': message_id}
            return {'broker': broker, 'east_rows': len(east), 'west_rows': len(west)}

        recovery = wait_for(recovery_observed, 30, 0.05,
                            '重启后 A 补候选、B 幂等消化且位置不推进')
        recovered_us = now_us()
        b_pos_after = run_positions(stores, 'west', run_id, B_SHARDS)
        report['recovery'] = {
            'observed_us': recovered_us,
            'recovery_ms_after_restart_done': round(
                (recovered_us - restart_done_us) / 1000, 1),
            'a_backfilled': {'required': len(scene_a),
                             'candidate_matching': len(scene_a),
                             'authority_settled': len(scene_a)},
            'b_redelivery_digested': {
                'redelivered_messages': len(replay_message_ids),
                'pel_before': pel_state,
                'pel_after': recovery['broker'],
                'position_before': b_pos_before,
                'position_after': b_pos_after,
                'positions_advanced_again': b_pos_after != b_pos_before,
                'receipts_unchanged': True,
                'replay_message_ids_removed': replay_message_ids,
            },
            'observer_result': recovery,
        }
        add_check('branch_a_backfilled',
                  'A 类全部补到候选库且回执逐字段一致、权威待办清零',
                  report['recovery']['a_backfilled']['candidate_matching']
                  == len(scene_a) and recovery['west_rows'] >= len(scene_a),
                  verified_items=len(scene_a),
                  east_rows=recovery['east_rows'], west_rows=recovery['west_rows'])
        add_check('branch_b_digest_no_advance',
                  'B 类重复投递被消化（PEL 清零、消息删除）且分区位置未再次推进',
                  recovery['broker'].get('pending') == 0
                  and recovery['broker'].get('lag') == 0
                  and b_pos_after == b_pos_before
                  and not report['recovery']['b_redelivery_digested'][
                      'positions_advanced_again'],
                  position_before=b_pos_before, position_after=b_pos_after)

        # 等背景在暂停/重启期间积压的普通确认也追平，再做切换。
        converged_before_cuts = wait_global_converged(client, 25)
        log('重启恢复后双侧已追平，开始正切/回切（背景写入持续中）')

        # ---- 一次正切（east -> west）与一次回切（west -> east） -----------
        forward_action, forward_attempts = cut_with_window(
            client, load, 'forward_east_to_west')
        log(f"正切成功 epoch {forward_action['epoch_before']} -> "
            f"{forward_action['epoch_after']}")
        sleep(0.8)  # 让背景写入在新权威 west 上持续产生实测窗口

        return_action, return_attempts = cut_with_window(
            client, load, 'return_west_to_east')
        log(f"回切成功 epoch {return_action['epoch_before']} -> "
            f"{return_action['epoch_after']}")
        sleep(0.4)

        records, load_stats = load.finish()
        load = None
        report['background'] = {
            'lanes': args.lanes,
            'writer_stats': load_stats,
            'records': len(records),
            'all_status_200': all(row['status'] == 200 for row in records),
            'unique_identities': len({row['sent']['request_id'] for row in records}),
            'per_shard_records': {
                str(shard): sum(1 for row in records if row['sent']['shard'] == shard)
                for shard in range(args.lanes)},
        }
        add_check('background_8_lanes', '8 路背景写入全部成功且身份唯一',
                  len(load_stats) == args.lanes
                  and all(stat['ok'] == stat['sent'] for stat in load_stats)
                  and report['background']['all_status_200']
                  and report['background']['unique_identities'] == len(records),
                  **report['background'])

        window_actions = compute_windows(
            [forward_action, return_action], records)
        report['cuts'] = {
            'operations': window_actions,
            'attempts': {
                'forward': forward_attempts,
                'return': return_attempts,
            },
            'final_routing': client.ok('/span/watch')['routing'],
        }
        for operation in window_actions:
            add_check(
                f"overlap_{operation['name']}",
                f"{operation['name']} 控制往返与背景确认实测往返窗口有交叠",
                operation['overlap_ok'],
                overlap=operation['overlap_window']['overlap'],
                overlap_at_activation=operation['overlap_window']['overlap_at_activation'],
                near_before=operation['overlap_window']['near_before'],
                near_after=operation['overlap_window']['near_after'],
                epochs_seen=operation['overlap_window']['epochs'])

        add_check('cutover_and_return', '实际完成一次正切与一次回切，最终回到 east',
                  forward_action['new_active'] == 'west'
                  and forward_action['epoch_after'] == forward_action['epoch_before'] + 1
                  and return_action['new_active'] == 'east'
                  and return_action['epoch_after'] == return_action['epoch_before'] + 1
                  and report['cuts']['final_routing']['active'] == 'east',
                  forward={k: forward_action[k] for k in
                           ('active_before', 'new_active', 'epoch_before', 'epoch_after')},
                  returning={k: return_action[k] for k in
                             ('active_before', 'new_active', 'epoch_before', 'epoch_after')},
                  final_routing=report['cuts']['final_routing'])

        # ---- 最终追平与同一轮材料导出 --------------------------------------
        final_watch = wait_global_converged(client, 25)
        inventory = {}
        for side in SIDES:
            inventory[side] = client.ok(f'/span/inventory/{side}?limit=10000')
        east_material = [row for row in inventory['east']['receipts']
                         if row['subscription'] == run_id]
        west_material = [row for row in inventory['west']['receipts']
                         if row['subscription'] == run_id]
        east_positions = run_positions(stores, 'east', run_id)
        west_positions = run_positions(stores, 'west', run_id)
        east_fp = run_scoped_fingerprint(east_material)
        west_fp = run_scoped_fingerprint(west_material)

        chains = build_canonical_chains(records, scene_a + scene_b)
        east_findings = compare_rows_to_chains(chains, east_material, 'east-inventory')
        west_findings = compare_rows_to_chains(chains, west_material, 'west-inventory')
        history_details = verify_history_pages(client, run_id, chains)

        report['history_recompute'] = {
            'shards': {str(shard): {
                'revisions': [row['revision'] for row in chain],
                'request_ids': [row['request_id'] for row in chain],
                'order_recomputable': history_details[shard]['order_recomputable'],
                'pages': history_details[shard]['pages'],
                'history_records': history_details[shard]['records'],
                'final_position': history_details[shard]['position'],
            } for shard, chain in sorted(chains.items())},
            'shard_count': len(chains),
            'all_reproducible': all(
                detail['order_recomputable'] for detail in history_details.values()),
        }
        add_check('history_recompute',
                  f'{len(chains)} 个分区的历史顺序均可由请求链复算并与接口/两库对齐',
                  report['history_recompute']['all_reproducible']
                  and not east_findings and not west_findings,
                  shard_count=len(chains),
                  east_findings=east_findings, west_findings=west_findings)

        report['bilateral'] = {
            'inventory_complete': {side: inventory[side]['complete'] for side in SIDES},
            'global_summary': {side: inventory[side]['summary'] for side in SIDES},
            'run_counts': {'east': len(east_material), 'west': len(west_material)},
            'run_positions_equal': east_positions == west_positions,
            'run_scoped_fingerprint_east': east_fp,
            'run_scoped_fingerprint_west': west_fp,
            'run_fingerprints_equal': east_fp == west_fp,
            'global_fingerprint_east': inventory['east']['fingerprint'],
            'global_fingerprint_west': inventory['west']['fingerprint'],
            'global_fingerprints_equal':
                inventory['east']['fingerprint'] == inventory['west']['fingerprint'],
            'final_exchange': final_watch.get('exchange'),
        }
        add_check('bilateral_convergence', '回切后两侧本轮账项、位置与指纹完全一致',
                  all(inventory[side]['complete'] for side in SIDES)
                  and east_positions == west_positions and east_fp == west_fp
                  and inventory['east']['fingerprint'] == inventory['west']['fingerprint'],
                  **report['bilateral'])

        # ---- 同一轮材料的身份替换反例 --------------------------------------
        probe = identity_swap_probe(
            chains, west_material, len(east_material), len(west_material))
        report['identity_swap_probe'] = probe
        add_check('identity_swap_detected',
                  '总数相等但已确认身份被替换时，裁决判失败并指出原身份',
                  probe['detected_and_names_original']
                  and probe['equal_total_counts']['all_equal']
                  and not probe['adjudicator_on_untampered_west']['findings'],
                  original_request_id=probe['original_request_id'],
                  replacement_request_id=probe['replacement_request_id'],
                  primary_finding=probe['adjudicator_on_tampered']['primary_finding'])

        # ---- 60 秒预算（从服务及依赖就绪起算） -----------------------------
        finished_us = now_us()
        elapsed_ms = (finished_us - ready_us) / 1000
        report['finished_us'] = finished_us
        report['elapsed_from_ready_ms'] = round(elapsed_ms, 1)
        report['budget_ms'] = args.budget_seconds * 1000
        report['within_budget'] = elapsed_ms <= args.budget_seconds * 1000
        add_check('time_budget',
                  f'从服务及依赖就绪到给出结果不超过 {args.budget_seconds}s',
                  report['within_budget'], elapsed_ms=report['elapsed_from_ready_ms'],
                  budget_ms=report['budget_ms'])

    finally:
        if load is not None:
            try:
                records, _ = load.finish()
                report.setdefault('background', {})
                if not report['background']:
                    report['background'] = {'records': len(records)}
            except Exception:
                pass
        for pool in getattr(stores, 'pools', {}).values():
            try:
                pool.close()
            except Exception:
                pass
        try:
            exchange.bus.close()
        except Exception:
            pass
        client.close()

    failures = [{'id': check['id'], 'title': check['title'], 'detail': check['detail']}
                for check in checks if not check['ok']]
    report['verdict'] = {'passed': not failures, 'failures': failures}
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(
        description='镜写进程重启两恢复分支的可重复验收')
    parser.add_argument('--lanes', type=int, default=8, choices=range(2, 17))
    parser.add_argument('--period-ms', type=int, default=40,
                        choices=range(10, 201), metavar='10..200')
    parser.add_argument('--class-count', type=int, default=CLASS_TARGET,
                        help='每类现场条数（默认 24，至少 16）')
    parser.add_argument('--budget-seconds', type=int, default=BUDGET_SECONDS)
    parser.add_argument('--readiness-timeout', type=int, default=25)
    parser.add_argument('--coord-dir', default='/evidence/coord',
                        help='标记协调目录（宿主机 watcher 共享挂载）')
    parser.add_argument('--worker-control-cmd', default=None,
                        help='镜写进程控制脚本，接收 stop|restart|start')
    parser.add_argument('--out', default=None, help='把 JSON 报告同时写入该路径')
    args = parser.parse_args(argv)

    if args.class_count < MIN_PER_CLASS:
        parser.error(f'每类现场至少 {MIN_PER_CLASS} 条')
    # 两类现场各自固定使用 8 个专用分区；条数映射为每分区条数（向上取整）。
    args.per_shard = max(
        1, (args.class_count + len(A_SHARDS) - 1) // len(A_SHARDS))
    args.class_target = len(A_SHARDS) * args.per_shard
    if args.class_target < MIN_PER_CLASS:
        parser.error(f'每类现场至少 {MIN_PER_CLASS} 条')

    try:
        report = run_acceptance(args)
    except AcceptanceAbort as error:
        report = {
            'schema': SCHEMA,
            'fatal': str(error),
            'verdict': {'passed': False,
                        'failures': [{'id': 'abort', 'title': str(error)}]},
            'finished_us': now_us(),
        }
        print(json.dumps(report, ensure_ascii=False, indent=2), file=sys.stdout)
        if args.out:
            Path(args.out).write_text(
                json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
        return 1
    except Exception as error:  # 意外异常也要留下可解析的失败结论
        import traceback
        traceback.print_exc(file=sys.stderr)
        report = {
            'schema': SCHEMA,
            'fatal': f'{type(error).__name__}: {error}',
            'verdict': {'passed': False,
                        'failures': [{'id': 'exception',
                                      'title': f'{type(error).__name__}: {error}'}]},
            'finished_us': now_us(),
        }
        print(json.dumps(report, ensure_ascii=False, indent=2), file=sys.stdout)
        if args.out:
            Path(args.out).write_text(
                json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
        return 1

    payload = json.dumps(report, ensure_ascii=False, indent=2)
    print(payload)
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(payload + '\n', encoding='utf-8')
    if report['verdict']['passed']:
        log('验收通过：两个恢复分支、8 路跨切交叠、历史复算与身份替换反例全部成立')
        return 0
    log(f"验收失败：{[f['id'] for f in report['verdict']['failures']]}")
    return 1


if __name__ == '__main__':
    sys.exit(main())
