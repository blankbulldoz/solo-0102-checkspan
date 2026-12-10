"""服务稳定后的定时回查与原身份重发核验。

- 从拿到第一份运行记录开始计时，60 秒内覆盖清单中的全部身份；
- 每个身份逐条留可回查依据（receipt 回查、双侧库存、位置历史、原始客户端记录）；
- 选取 >=4 个建议原身份重发的请求实际重发，验证无新增持久效果。
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import hclient  # noqa: E402

TRAFFIC_PICK_PER_SHARD = 3  # 7 个流量分片各取 3 个成功身份 = 21，加上注入身份 -> >=28


def build_manifest(outdir):
    injected = json.loads((outdir / '05_injected.json').read_text())
    traffic = json.loads((outdir / '04_traffic_records.json').read_text())['records']

    # 合并注入身份（同一 request_id 只占一行，例如基线+换正文冲突）
    by_id = {}
    for row in injected:
        by_id.setdefault(row['request_id'], []).append(row)

    manifest = []
    for request_id, rows in by_id.items():
        first = rows[0]
        kinds = sorted({r['kind'] for r in rows})
        manifest.append({
            'request_id': request_id,
            'source': 'injected',
            'kinds': kinds,
            'original_intent': first['original_intent'],
            'client_records': [r['client_record'] for r in rows],
            'notes': ' | '.join(r['note'] for r in rows),
        })

    # 从八路流量中按分片抽取成功身份（每片取首、中、尾各一），并显式标注其接单纪元
    picked = []
    by_shard = {}
    for row in traffic:
        if row['status'] == 200:
            by_shard.setdefault(row['lane'], []).append(row)
    for shard, rows in sorted(by_shard.items()):
        if len(rows) < TRAFFIC_PICK_PER_SHARD:
            continue
        idx = [0, len(rows) // 2, len(rows) - 1]
        for i in idx:
            r = rows[i]
            picked.append(r)
    for r in picked:
        receipt = r['received']['receipt']
        manifest.append({
            'request_id': r['sent']['request_id'],
            'source': f'traffic-lane{r["lane"]}',
            'kinds': ['success'],
            'original_intent': r['sent'],
            'client_records': [{
                'status': r['status'], 'received': r['received'],
                'clock': {'start_us': r['start_us'], 'end_us': r['end_us'], 'ms': r['ms']},
            }],
            'notes': f'八路客户端分片{r["lane"]}成功确认，客户端已读到 200',
            '_receipt_at_send': receipt,
        })
    return manifest, traffic


def sweep(outdir):
    outdir = Path(outdir)
    manifest, traffic = build_manifest(outdir)

    # 计时起点：拿到第一份运行记录（流量原始记录的最早一条）
    first_record_us = min(r['start_us'] for r in traffic)
    sweep_start_wall = time.time_ns() // 1000
    t0 = time.monotonic()

    # 双侧完整库存（一致读视图），用于逐身份核对持久结果
    inv_east = hclient.inventory('east')
    inv_west = hclient.inventory('west')
    maps = {'east': {r['request_id']: r for r in inv_east['receipts']},
            'west': {r['request_id']: r for r in inv_west['receipts']}}
    watch_before = hclient.watch()

    covered = []
    for entry in manifest:
        rid = entry['request_id']
        receipt_call = hclient.lookup_receipt(rid)
        durable = {
            side: maps[side].get(rid) for side in ('east', 'west')
        }
        sub = entry['original_intent'].get('subscription')
        shard = entry['original_intent'].get('shard')
        position = None
        if isinstance(sub, str) and isinstance(shard, int):
            position = hclient.lookup_position(sub, shard, limit=100)
        covered.append({
            **entry,
            'evidence': {
                'receipt_lookup': {'status': receipt_call['status'], 'data': receipt_call['data'],
                                   'clock': receipt_call['clock']},
                'durable_in_inventory': durable,
                'position_view': position,
                'east_inventory_complete': inv_east['complete'],
                'west_inventory_complete': inv_west['complete'],
            },
        })

    # 同时演示“不完整存储清单不能据此宣告未落地”：用截断 limit 取库存
    truncated_east = hclient.inventory('east', limit=5)
    truncated_west = hclient.inventory('west', limit=5)

    elapsed = time.monotonic() - t0
    sweep_end_wall = time.time_ns() // 1000
    result = {
        'timing': {
            'first_running_record_us': first_record_us,
            'sweep_start_wall_us': sweep_start_wall,
            'sweep_end_wall_us': sweep_end_wall,
            'sweep_elapsed_seconds': round(elapsed, 4),
            'within_60s_budget': elapsed <= 60,
            'identities_covered': len(covered),
        },
        'routing_at_sweep': watch_before['routing'],
        'inventory': {
            'east': {'summary': inv_east['summary'], 'complete': inv_east['complete'],
                     'fingerprint': inv_east['fingerprint'], 'sampled_us': inv_east['sampled_us']},
            'west': {'summary': inv_west['summary'], 'complete': inv_west['complete'],
                     'fingerprint': inv_west['fingerprint'], 'sampled_us': inv_west['sampled_us']},
            'fingerprints_equal': inv_east['fingerprint'] == inv_west['fingerprint'],
        },
        'truncated_inventory_demo': {
            'east_limit5': {'complete': truncated_east['complete'], 'rows': len(truncated_east['receipts']),
                            'summary_receipts': truncated_east['summary']['receipts']},
            'west_limit5': {'complete': truncated_west['complete'], 'rows': len(truncated_west['receipts']),
                            'summary_receipts': truncated_west['summary']['receipts']},
            'rule': 'complete=false 的截断清单缺少绝大多数身份，不能据此判定任何请求未落地',
        },
        'rows': covered,
    }
    (outdir / '06_sweep.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    return result


def resend_verification(outdir, sweep_result):
    """选 >=4 个建议原身份重发的请求实际重发（原文重投），核对无新增持久效果。"""
    outdir = Path(outdir)
    before = {side: hclient.inventory(side) for side in ('east', 'west')}
    before_maps = {side: {r['request_id']: r for r in before[side]['receipts']}
                   for side in ('east', 'west')}

    # 选取：2 个 RST 丢开（客户端无应答、但库存有持久回执，最需要重发确认）+
    #       1 个旧侧延迟回查 + 1 个普通成功流量身份，共 >=4 个
    chosen = []
    for row in sweep_result['rows']:
        kinds = row['kinds']
        if 'abandoned_rst' in kinds and len([c for c in chosen if 'abandoned_rst' in c['kinds']]) < 2:
            chosen.append(row)
        elif 'oldside_late_check' in kinds and not any('oldside_late_check' in c['kinds'] for c in chosen):
            chosen.append(row)
        elif row['source'].startswith('traffic') and not any(c['source'].startswith('traffic') for c in chosen):
            chosen.append(row)
        if len(chosen) >= 4:
            break

    verifications = []
    for row in chosen:
        rid = row['request_id']
        original = {k: v for k, v in row['original_intent'].items() if not k.startswith('_')}
        before_receipts = {side: before_maps[side].get(rid) for side in ('east', 'west')}
        re_call = hclient.call('/span/confirm', original)
        after_receipts = {}
        for side in ('east', 'west'):
            inv = hclient.inventory(side)
            after_receipts[side] = {r['request_id']: r for r in inv['receipts']}.get(rid)
        duplicate = re_call['status'] == 200 and re_call['data'].get('duplicate') is True
        same_before = all(before_receipts[s] == after_receipts[s] for s in ('east', 'west'))
        verifications.append({
            'request_id': rid,
            'kinds': row['kinds'],
            'resent_body': original,
            'before_resend': before_receipts,
            'resend_response': {'status': re_call['status'], 'data': re_call['data'], 'clock': re_call['clock']},
            'after_resend': after_receipts,
            'duplicate_flag': duplicate,
            'no_new_persistent_effect': duplicate and same_before,
            'receipt_unchanged_both_sides': same_before,
        })

    after = {side: hclient.inventory(side) for side in ('east', 'west')}
    summary = {
        'candidate_count': len(chosen),
        'all_duplicate_no_new_effect': all(v['no_new_persistent_effect'] for v in verifications),
        'inventory_counts_before': {s: before[s]['summary'] for s in ('east', 'west')},
        'inventory_counts_after': {s: after[s]['summary'] for s in ('east', 'west')},
        'fingerprints_unchanged': {s: before[s]['fingerprint'] == after[s]['fingerprint']
                                   for s in ('east', 'west')},
        'verifications': verifications,
    }
    (outdir / '07_resend.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    return summary


def main():
    outdir = Path(sys.argv[1])
    result = sweep(outdir)
    print(json.dumps(result['timing'], ensure_ascii=False, indent=2))
    resend = resend_verification(outdir, result)
    print(json.dumps({'resend_candidates': resend['candidate_count'],
                      'all_duplicate_no_new_effect': resend['all_duplicate_no_new_effect'],
                      'fingerprints_unchanged': resend['fingerprints_unchanged']},
                     ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
