"""断线恢复交接演练：八路客户端 + 一次正切 + 一次回切 + 全身份回查。

阶段：
  1. 镜写暂停下八路接单，验证欠账拒绝切流；
  2. 启用镜写追平，正切 east -> west（纪元 1 -> 2）；
  3. 热重载批量参数，再回切 west -> east（纪元 2 -> 3）；
  4. 注入主动丢开应答(RST)、条件冲突、无持久证据等身份；
  5. 服务稳定后 60 秒内对清单全部身份回查取证；
  6. 选取 >=4 个建议原身份重发的请求实际重发，核对无新增持久效果。
所有现场数据写入 handoff/runs/<时间戳>/。
"""
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent))
import hclient
from traffic import Traffic

RUNS = Path(__file__).resolve().parent / 'runs'
SUB_RUN = 'signal-' + uuid4().hex[:10]


def post(path, body):
    return hclient.call(path, body)


def routing():
    return hclient.watch()['routing']


def reload_policy(enabled, quota=24, gap_ms=8):
    state = routing()
    out = post('/span/reload', {'enabled': enabled, 'quota': quota, 'gap_ms': gap_ms,
                                'revision': state['revision']})
    assert out['status'] == 200, out
    return out


def wait_mirror(seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        w = hclient.watch()
        side = w['routing']['active']
        if w['stores'][side].get('queued') == 0:
            return w
        time.sleep(0.05)
    raise RuntimeError('mirror did not drain')


def promote():
    """带当前纪元尝试接替，记录每次尝试（含被拒）。"""
    epoch = routing()['epoch']
    attempts = []
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        out = post('/span/promote', {'epoch': epoch})
        attempts.append({'status': out['status'], 'result': out['data'], **out['clock']})
        if out['status'] == 200:
            return out['data'], attempts
        if out['status'] == 409 and out['data'].get('error') in ('mirror_behind', 'inflight_busy'):
            time.sleep(0.1)
            continue
        raise RuntimeError(f'promote failed: {out}')
    raise RuntimeError('promote deadline')


def receipt_map(inv):
    return {r['request_id']: r for r in inv['receipts']}


def main():
    t0 = time.time()
    outdir = RUNS / time.strftime('%Y%m%dT%H%M%S')
    outdir.mkdir(parents=True, exist_ok=True)

    def dump(name, obj):
        (outdir / f'{name}.json').write_text(json.dumps(obj, ensure_ascii=False, indent=2))

    clock = {'scenario_start_us': time.time_ns() // 1000}
    origin = routing()['active']
    clock['initial_routing'] = routing()

    # ---------- 阶段1：暂停镜写，八路接单 ----------
    reload_policy(False)
    traffic = Traffic(SUB_RUN, lanes=7, period_ms=42, shards=list(range(7)))
    time.sleep(2.0)
    behind_watch = hclient.watch()
    denied = post('/span/promote', {'epoch': routing()['epoch']})
    assert denied['status'] == 409 and denied['data']['error'] == 'mirror_behind', denied
    dump('01_paused_sample', {'watch': behind_watch, 'denied_promote': denied})

    # ---------- 阶段2：启用镜写并正切 east -> west ----------
    enable = reload_policy(True)
    time.sleep(1.0)
    forward, forward_attempts = promote()
    after_forward = routing()
    time.sleep(0.8)

    # ---------- 阶段3：热重载 + 回切 west -> east ----------
    tune = reload_policy(True, quota=24, gap_ms=8)
    time.sleep(0.6)
    back, back_attempts = promote()
    after_back = routing()
    time.sleep(0.4)

    events = {'enable_mirror': enable, 'forward_promote': {'result': forward, 'attempts': forward_attempts},
              'reload_tune': tune, 'return_promote': {'result': back, 'attempts': back_attempts},
              'routing_after_forward': after_forward, 'routing_after_back': after_back}
    dump('02_control_events', events)

    # ---------- 阶段4：注入各类特殊身份 ----------
    injected = []

    def add(kind, identity, original_intent, client_record, note):
        injected.append({'kind': kind, 'request_id': identity, 'original_intent': original_intent,
                         'client_record': client_record, 'note': note,
                         'injected_at_us': time.time_ns() // 1000})

    # 4.1 正常成功样本（前台持续接单中）：用专用分片 7 避免与流量序列的唯一约束竞争
    ok_sub = f'{SUB_RUN}-manual'
    ok_body = {'subscription': ok_sub, 'shard': 7, 'request_id': f'{ok_sub}:manual-ok',
               'expected_revision': 0, 'offset': 9001}
    ok_res = post('/span/confirm', ok_body)
    add('success', ok_body['request_id'], ok_body, ok_res, '前台正常提交并读到 200 持久确认')

    # 4.2 主动丢开应答(RST)：分片4，客户端无应答；先查当前修订
    pos4 = hclient.lookup_position(SUB_RUN, 4, limit=1)['data']['position']
    rst1_body = {'subscription': SUB_RUN, 'shard': 4, 'request_id': f'{SUB_RUN}-s4:rst-valid-1',
                 'expected_revision': pos4['revision'], 'offset': pos4['offset_value'] + 5}
    rst1 = hclient.abort_rst(rst1_body)
    add('abandoned_rst', rst1_body['request_id'], rst1_body, rst1,
        f'发完即 RST 未读应答；发送时权威={routing()["active"]} 纪元={routing()["epoch"]}')
    time.sleep(0.3)

    # 4.3 发往旧侧、接替后才回查：暂停镜写 -> 在当前权威(east,纪元3)提交并 RST
    #     -> 该回执留在 east 待镜写队列；立刻回切到 west 后，在新侧回查。
    reload_policy(False)
    time.sleep(0.3)
    pos4b = hclient.lookup_position(SUB_RUN, 4, limit=1)['data']['position']
    oldside_body = {'subscription': SUB_RUN, 'shard': 4,
                    'request_id': f'{SUB_RUN}-s4:oldside-late-check',
                    'expected_revision': pos4b['revision'], 'offset': pos4b['offset_value'] + 5}
    oldside_routing_before = routing()
    oldside_rst = hclient.abort_rst(oldside_body)
    time.sleep(0.2)
    # 重新启用镜写追平后回切（west 成为权威），再在新侧回查该身份
    reload_policy(True)
    wait_mirror()
    late_cut, late_attempts = promote()
    late_routing = routing()
    late_lookup = hclient.lookup_receipt(oldside_body['request_id'])
    add('oldside_late_check', oldside_body['request_id'], oldside_body,
        {'abort': oldside_rst, 'routing_at_send': oldside_routing_before,
         'routing_at_lookup': late_routing, 'lookup_after_takeover': late_lookup},
        '发送时落在旧权威侧并 RST 丢开，接替到新侧后才按身份回查')
    dump('03_late_cutover', {'promote': {'result': late_cut, 'attempts': late_attempts},
                             'routing_at_send': oldside_routing_before,
                             'routing_at_lookup': late_routing, 'lookup': late_lookup})

    # 4.4 第二个 RST 有效请求（当前权威=west，纪元4）
    pos4c = hclient.lookup_position(SUB_RUN, 4, limit=1)['data']['position']
    rst2_body = {'subscription': SUB_RUN, 'shard': 4, 'request_id': f'{SUB_RUN}-s4:rst-valid-2',
                 'expected_revision': pos4c['revision'], 'offset': pos4c['offset_value'] + 5}
    rst2 = hclient.abort_rst(rst2_body)
    add('abandoned_rst', rst2_body['request_id'], rst2_body, rst2,
        f'发完即 RST 未读应答；发送时权威={routing()["active"]} 纪元={routing()["epoch"]}')
    time.sleep(0.3)

    # 4.5 RST + 旧修订（revision_conflict），客户端无应答，服务端应无持久效果
    pos4d = hclient.lookup_position(SUB_RUN, 4, limit=1)['data']['position']
    rst_stale_body = {'subscription': SUB_RUN, 'shard': 4,
                      'request_id': f'{SUB_RUN}-s4:rst-stale-rev',
                      'expected_revision': max(0, pos4d['revision'] - 1),
                      'offset': pos4d['offset_value'] + 9}
    rst_stale = hclient.abort_rst(rst_stale_body)
    add('no_evidence', rst_stale_body['request_id'], rst_stale_body, rst_stale,
        'RST 丢开且 expected_revision 落后；服务端应判 revision_conflict，无持久证据')

    # ---------- 专用分片8（无八路流量）：条件冲突，能读到 409 应答 ----------
    csub = f'{SUB_RUN}-conflict'  # 独立订阅，保证从修订 0 开始，不受流量分片干扰
    base8 = {'subscription': csub, 'shard': 8, 'expected_revision': 0, 'offset': 10}
    c1_body = base8 | {'request_id': f'{csub}:identity-base'}
    c1 = post('/span/confirm', c1_body)
    add('success', c1_body['request_id'], c1_body, c1,
        '专用分片首个有效确认（作为身份冲突基线，期望 200）')
    # 同一 request_id 换正文（offset 10->11）-> request_identity_conflict
    c2_body = c1_body | {'offset': c1_body['offset'] + 1}
    c2 = post('/span/confirm', c2_body)
    add('conflict', c2_body['request_id'], c2_body, c2,
        '相同身份正文对不上：同 request_id 换 offset，期望 request_identity_conflict')
    # 新身份 + 旧修订(0，当前已为1) -> revision_conflict
    c3_body = base8 | {'request_id': f'{csub}:stale-revision', 'expected_revision': 0, 'offset': 20}
    c3 = post('/span/confirm', c3_body)
    add('conflict', c3_body['request_id'], c3_body, c3,
        '新身份但 expected_revision=0 已落后，期望 revision_conflict')
    # 新身份 + 正确修订1 但位置不前进(offset 3 < 10) -> offset_not_forward
    c4_body = {'subscription': csub, 'shard': 8, 'request_id': f'{csub}:offset-backward',
               'expected_revision': 1, 'offset': 3}
    c4 = post('/span/confirm', c4_body)
    add('conflict', c4_body['request_id'], c4_body, c4,
        '修订正确但 offset 不前进，期望 offset_not_forward')

    # ---------- 无持久证据的其余子类 ----------
    # 从未发送的身份，仅事后回查
    never_id = f'{csub}:never-sent'
    never_lookup = hclient.lookup_receipt(never_id)
    add('no_evidence', never_id,
        {'subscription': csub, 'shard': 8, 'request_id': never_id,
         'expected_revision': 1, 'offset': 99, '_status': 'intended_but_never_dispatched'},
        {'lookup': never_lookup}, '意图存在但请求从未发出，期望 unknown_receipt')

    # 畸形 JSON：RST 发送，服务端 400，无身份可持久
    malformed = hclient.abort_rst(None, malformed_raw=b'{broken-json')
    add('no_evidence', f'{SUB_RUN}:malformed-json#1',
        {'_status': 'malformed_json_no_identity'}, malformed,
        '非法 JSON，服务端 invalid_json(400)，不存在请求身份，无持久效果')

    # 缺 Content-Length/空体的坏请求
    empty = post('/span/confirm', {})
    add('no_evidence', f'{SUB_RUN}:empty-body#1', {'_status': 'empty_body'}, empty,
        '空 JSON 对象无法通过身份校验，期望 4xx，无持久效果')

    # ---------- 停止八路负载，等待镜写追平 ----------
    time.sleep(1.2)
    records = traffic.finish()
    dump('04_traffic_records', {'subscription': SUB_RUN, 'lanes': 7, 'records': records})
    wait_mirror()
    dump('05_injected', injected)
    clock['scenario_end_us'] = time.time_ns() // 1000
    dump('00_clock', clock)

    return outdir, SUB_RUN, injected, records


if __name__ == '__main__':
    outdir, sub, injected, records = main()
    print(json.dumps({'outdir': str(outdir), 'subscription': sub,
                      'injected_identities': len(injected), 'traffic_records': len(records)},
                     ensure_ascii=False, indent=2))
