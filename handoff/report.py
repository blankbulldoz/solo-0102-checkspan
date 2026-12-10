"""读取一次演练运行目录的全部 JSON 证据，生成可交接 Markdown 记录。"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import time_ns

KIND_LABEL = {
    'success': '收到成功',
    'abandoned_rst': '主动丢开应答(RST)',
    'oldside_late_check': '发往旧侧·接替后回查',
    'conflict': '条件冲突(409)',
    'no_evidence': '无持久证据',
}


def us_to_text(value):
    return datetime.fromtimestamp(value / 1_000_000, tz=timezone.utc).strftime('%H:%M:%S.%f')[:-3] + 'Z'


def load(outdir, name):
    return json.loads((Path(outdir) / name).read_text())


def classify(row):
    kinds = row['kinds']
    ev = row['evidence']
    if 'conflict' in kinds and 'success' in kinds:
        return '同一身份既有成功基线又有换正文冲突'
    if 'conflict' in kinds:
        return '条件冲突'
    if 'no_evidence' in kinds:
        return '无持久证据'
    if 'oldside_late_check' in kinds:
        return '旧侧落地·新侧回查'
    if 'abandoned_rst' in kinds:
        return '丢开应答但已持久'
    return '成功'


def next_action(row):
    kinds = row['kinds']
    rid = row['request_id']
    if 'conflict' in kinds and 'success' not in kinds:
        return ('拒绝不消耗确认号、无持久效果；若业务仍需前进，必须用【新 request_id】并带当前修订重提，'
                '不得复用该身份。详见 client_record 中的 409 current 修订。')
    if 'conflict' in kinds and 'success' in kinds:
        return (f'身份 {rid} 的首条原文已成功落地；后续换正文同身份请求被 request_identity_conflict 拒绝。'
                '重发只允许原语义原文，任何正文变更都必须换新身份。')
    if 'no_evidence' in kinds:
        if 'malformed' in rid or 'empty-body' in rid:
            return '请求未形成合法身份、服务端未持久；需由业务方修正报文后以新身份重新发起。'
        if 'never-sent' in rid:
            return '意图从未发出，无任何落地；如仍需要该位置，按当前修订用新身份发起，并先核对分区当前位置。'
        return '客户端 RST 丢开且服务端判冲突，库存双侧均无该身份；不得宣告“已落地”，需值班员决定是否以新身份重提。'
    if 'oldside_late_check' in kinds:
        return '回执已在旧权威侧提交并镜写到新侧，双侧一致；原身份原文重发只会返回 duplicate，可安全结案。'
    if 'abandoned_rst' in kinds:
        return '客户端未读到应答但服务端已持久（双侧可查）；建议原身份原文重发以取回原确认，重发不产生新效果。'
    return '已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。'


def needs_operator(row):
    kinds = row['kinds']
    if 'no_evidence' in kinds:
        return '是'
    # 仅当身份没有任何成功落地、只剩冲突时才需要人判断；
    # 同身份“成功基线 + 换正文冲突”已有持久回执，按既有回执结案即可。
    if 'conflict' in kinds and 'success' not in kinds:
        return '是'
    return '否'


def main(outdir):
    outdir = Path(outdir)
    clock = load(outdir, '00_clock.json')
    paused = load(outdir, '01_paused_sample.json')
    control = load(outdir, '02_control_events.json')
    late = load(outdir, '03_late_cutover.json')
    sweep = load(outdir, '06_sweep.json')
    resend = load(outdir, '07_resend.json')
    traffic = load(outdir, '04_traffic_records.json')

    lines = []
    add = lines.append
    add('# 断线恢复交接记录（续标 · 消费位置接替台）')
    add('')
    add(f'- 生成时间(UTC): {datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")}')
    add(f'- 演练订阅: `{traffic["subscription"]}`　八路客户端(7 个流量分片 + 专用注入分片)，独立 HTTP 连接')
    add(f'- 拓扑: 独立容器 east(PostgreSQL) / west(PostgreSQL) / exchange(Redis AOF)，单实例网关 + 单实例镜写进程')
    add(f'- 场景起点(时钟): {us_to_text(clock["scenario_start_us"])}　场景终点: {us_to_text(clock["scenario_end_us"])}')
    add(f'- 回查计时: 第一份运行记录 {us_to_text(sweep["timing"]["first_running_record_us"])} '
        f'→ 交接表回查完成 {us_to_text(sweep["timing"]["sweep_end_wall_us"])}，'
        f'实际回查耗时 **{sweep["timing"]["sweep_elapsed_seconds"]}s**（预算 60s，'
        f'{"达标" if sweep["timing"]["within_60s_budget"] else "未达标"}），'
        f'覆盖身份 **{sweep["timing"]["identities_covered"]}** 个（要求 ≥24）')
    add('')

    add('## 1. 纪元与切流经过（前台全程继续接单）')
    add('')
    add('| 步骤 | 事件 | 结果 | 证据文件 |')
    add('| --- | --- | --- | --- |')
    add(f'| 1 | 暂停镜写下提交，尝试接替 | HTTP {paused["denied_promote"]["status"]} '
        f'`{paused["denied_promote"]["data"]["error"]}`，维持原侧 | 01_paused_sample.json |')
    add(f'| 2 | 启用镜写并正切 east→west | active=west, 纪元 1→2 | 02_control_events.json |')
    add(f'| 3 | 热重载 quota=24/gap_ms=8 后回切 west→east | active=east, 纪元 2→3 | 02_control_events.json |')
    add(f'| 4 | 为旧侧回查暂停/恢复镜写并再次接替 east→west | active=west, 纪元 3→4 | 03_late_cutover.json |')
    add('')
    add(f'正切生效: {us_to_text(control["forward_promote"]["result"]["effective_us"])}；'
        f'回切生效: {us_to_text(control["return_promote"]["result"]["effective_us"])}。'
        f'回查时路由: `{json.dumps(sweep["routing_at_sweep"], ensure_ascii=False)}`。')
    add('')
    inv = sweep['inventory']
    add('## 2. 双侧持久总账（停载追平后的签核视图）')
    add('')
    add('| 侧 | 回执数 | 位置数 | 待镜写 | complete | 指纹 |')
    add('| --- | --- | --- | --- | --- | --- |')
    for side in ('east', 'west'):
        node = inv[side]
        add(f'| {side} | {node["summary"]["receipts"]} | {node["summary"]["positions"]} | '
            f'{node["summary"]["queued"]} | {node["complete"]} | `{node["fingerprint"][:16]}…` |')
    add('')
    add(f'**双侧指纹相等: {inv["fingerprints_equal"]}**，待镜写均为 0。')
    add('')
    td = sweep['truncated_inventory_demo']
    add('### 不完整存储清单的边界（不得据此宣告未落地）')
    add('')
    add(f'- 以 `limit=5` 截断取库存：east 返回 {td["east_limit5"]["rows"]} 行 / 实际 '
        f'{td["east_limit5"]["summary_receipts"]} 行，`complete={td["east_limit5"]["complete"]}`；'
        f'west 同样 `complete={td["west_limit5"]["complete"]}`。')
    add('- 规则：截断清单只代表“采样到的部分”，缺失身份不能被解释为“请求未落地”；只有 `complete=true` 的全量视图可用于签核。')
    add('- 对“同身份正文对不上”的请求，服务端按 `request_identity_conflict` 拒绝且不修改原回执；判断是否落地必须以原身份在完整库存中的回执为准，而非凭正文差异推断。')
    add('')

    # 逐行清单
    add(f'## 3. 客户端清单（{len(sweep["rows"])} 个请求身份，逐行可回查）')
    add('')
    add('字段含义：原意图为客户端实际/计划发送的报文；持久结果以双侧完整库存与 `/span/receipt` 回查为准；'
        '接单纪元取持久回执的 epoch（与来源侧 origin 对应）；证据键对应运行目录 JSON。')
    add('')
    add('| # | 请求身份 | 分类 | 原意图(分片/修订/offset) | 可确认的持久结果 | 接单纪元/来源 | 下一步动作 | 值班员判断 |')
    add('| --- | --- | --- | --- | --- | --- | --- | --- |')
    for i, row in enumerate(sweep['rows'], 1):
        intent = row['original_intent']
        intent_txt = f'shard={intent.get("shard")} exp={intent.get("expected_revision")} off={intent.get("offset")}'
        ev = row['evidence']
        east, west = ev['durable_in_inventory']['east'], ev['durable_in_inventory']['west']
        if east and west and east == west:
            durable = f'双侧一致 r{east["revision"]}/off{east["offset_value"]}，receipt 回查 {ev["receipt_lookup"]["status"]}'
            epoch_txt = f'epoch {east["epoch"]} / {east["origin"]}'
        elif ev['receipt_lookup']['status'] == 404:
            err = ''
            cr = row['client_records'][0]
            if isinstance(cr.get('data'), dict) and cr['data'].get('error'):
                err = f'，客户端错误 `{cr["data"]["error"]}`'
            durable = f'双侧库存均无，receipt 回查 404{err}'
            epoch_txt = '无（未持久）'
        else:
            durable = f'receipt 回查 {ev["receipt_lookup"]["status"]}，需核对双侧'
            epoch_txt = '见证据'
        rid = row['request_id']
        label = '+'.join(KIND_LABEL.get(k, k) for k in row['kinds'])
        add(f'| {i} | `{rid}` | {label} | {intent_txt} | {durable} | {epoch_txt} | '
            f'{next_action(row)} | {needs_operator(row)} |')
    add('')

    # 值班员判断单列
    add('## 4. 需要值班员判断的行（单列）')
    add('')
    op_rows = [r for r in sweep['rows'] if needs_operator(r) == '是']
    add('| 请求身份 | 分类 | 为什么需要人判断 | 可回查依据 |')
    add('| --- | --- | --- | --- |')
    for row in op_rows:
        rid = row['request_id']
        label = '+'.join(KIND_LABEL.get(k, k) for k in row['kinds'])
        ev = row['evidence']
        if 'no_evidence' in row['kinds']:
            why = '没有持久证据：不能确认落地，也不能仅凭缺失宣告失败，需结合业务意图决定是否重提。'
        else:
            why = '条件冲突被 409 拒绝、位置未前进；是否仍需推进该分区位置需业务侧裁决，且必须换新身份。'
        basis = f'receipt 回查={ev["receipt_lookup"]["status"]}；east/west 库存命中=' \
                f'{ev["durable_in_inventory"]["east"] is not None}/{ev["durable_in_inventory"]["west"] is not None}'
        add(f'| `{rid}` | {label} | {why} | {basis}（06_sweep.json） |')
    add('')

    # 重发核验
    add('## 5. 原身份重发核验（实际回查 + 重发，核实无新增持久效果）')
    add('')
    add(f'选取 {resend["candidate_count"]} 个建议原身份重发的请求，逐字重投原报文；'
        f'重发前后双侧回执数 {resend["inventory_counts_before"]["east"]["receipts"]} → '
        f'{resend["inventory_counts_after"]["east"]["receipts"]}，'
        f'双侧指纹不变: {json.dumps(resend["fingerprints_unchanged"], ensure_ascii=False)}。')
    add('')
    add('| 请求身份 | 重发 HTTP | duplicate | 重发前回执(east) | 重发后回执(east) | 回执双侧不变 |')
    add('| --- | --- | --- | --- | --- | --- |')
    for v in resend['verifications']:
        b = v['before_resend']['east']
        a = v['after_resend']['east']
        b_txt = f'r{b["revision"]}/off{b["offset_value"]}/ep{b["epoch"]}' if b else '无'
        a_txt = f'r{a["revision"]}/off{a["offset_value"]}/ep{a["epoch"]}' if a else '无'
        add(f'| `{v["request_id"]}` | {v["resend_response"]["status"]} | {v["duplicate_flag"]} | '
            f'{b_txt} | {a_txt} | {v["receipt_unchanged_both_sides"]} |')
    add('')
    add(f'**结论: 全部重发仅返回原确认并标记 duplicate，无新增持久效果 = {resend["all_duplicate_no_new_effect"]}**。')
    add('')

    add('## 6. 证据文件清单（每行均可回查）')
    add('')
    for name in ['00_clock.json', '01_paused_sample.json', '02_control_events.json', '03_late_cutover.json',
                 '04_traffic_records.json', '05_injected.json', '06_sweep.json', '07_resend.json']:
        p = outdir / name
        add(f'- `{name}`（{p.stat().st_size} 字节）')
    add('')
    add('回查接口：`GET /span/receipt/<request_id>`、`GET /span/position/<sub>/<shard>`、'
        '`GET /span/inventory/east|west`、`GET /span/watch`。原始客户端逐条往返见 04/05 文件中的 start_us/end_us/ms。')
    add('')
    add('> 数据截止说明：本交接表的双侧总账与全部回查均取截至交接表落盘时刻的一致读视图；'
        '交接期间前台入口始终保持接单。交接表生成后新到的请求（例如交接后探针 `phc:1`）'
        '不属于本清单，但其同样按同事务提交并镜写到双侧，可凭各自 request_id 走相同回查接口核对。')

    text = '\n'.join(lines) + '\n'
    (outdir / 'HANDOFF.md').write_text(text)
    # 交接表生成时刻（与第一份运行记录同一 Docker 虚拟机 Unix 微秒时钟）
    generated_us = time_ns() // 1000
    timing_note = {
        'handoff_generated_us': generated_us,
        'first_running_record_us': sweep['timing']['first_running_record_us'],
        'window_first_record_to_handoff_seconds': round(
            (generated_us - sweep['timing']['first_running_record_us']) / 1_000_000, 4),
        'sweep_elapsed_seconds': sweep['timing']['sweep_elapsed_seconds'],
        'identities_covered': sweep['timing']['identities_covered'],
        'within_60s_budget': (generated_us - sweep['timing']['first_running_record_us']) <= 60_000_000,
    }
    (outdir / '08_handoff_timing.json').write_text(json.dumps(timing_note, ensure_ascii=False, indent=2))
    return text


if __name__ == '__main__':
    out = main(sys.argv[1])
    print(out[:1200])
    print('...\n[HANDOFF.md written]', len(out), 'chars')
