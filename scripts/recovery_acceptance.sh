#!/usr/bin/env bash
# =============================================================================
# 续标 Checkspan · 镜写进程重启恢复验收（可重复运行的一键入口）
#
# 做什么：
#   1. 构建并启动 east/west/exchange/gateway/mirrorworker（首次构建包含固定
#      版本 Python 驱动；构建与启动不计入 60 秒验收预算）。
#   2. 启动一个标记监视者：drill.recovery 在验收容器内通过
#      evidence/coord/*.request 请求停止/重启 mirrorworker，监视者在宿主机
#      执行 `docker compose stop|restart mirrorworker` 并写 *.done。
#   3. 在 load 容器内运行 `python -m drill.recovery`：
#      - 接收请求时制造 A（只在权威库）/B（候选已落地、消息仍 PEL）各 24 条；
#      - 逐条记录初始所在侧与修订；
#      - 重启真实 mirrorworker 进程，验证 A 补候选、B 幂等消化且位置不二次推进；
#      - 8 路背景写入跨一次正切与一次回切，两次控制窗口均与背景往返相交；
#      - 24 个分区历史可复算；
#      - 用同一轮材料演示等总数下身份替换必判失败并指出原身份；
#      - 从服务及依赖就绪到出结果 <= 60s。
#   4. 收集 JSON 证据、mirrorworker/gateway 日志并打印中文裁决。
#
# 用法：
#   ./scripts/recovery_acceptance.sh                # 默认项目 checkspan102
#   SPAN_COMPOSE_PROJECT=myproj ./scripts/recovery_acceptance.sh
#
# 退出码：验收全部成立为 0；任一验收项失败或编排错误为非 0。
# 证据落在仓库 evidence/ 目录（已 gitignore）。
# =============================================================================
set -euo pipefail

PROJECT="${SPAN_COMPOSE_PROJECT:-checkspan102}"
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVIDENCE_DIR="$REPO/evidence"
COORD_DIR="$EVIDENCE_DIR/coord"
mkdir -p "$COORD_DIR"
cd "$REPO"

COMPOSE=(docker compose -p "$PROJECT" -f compose.yaml -f compose.recovery.yaml)

# 清理上一轮协调标记，避免监视者误处理旧请求。
rm -f "$COORD_DIR"/*.request "$COORD_DIR"/*.done "$COORD_DIR"/*.handled
WATCH_LOG="$EVIDENCE_DIR/coord-watch.log"
: > "$WATCH_LOG"

echo "==> [1/4] 构建并启动服务与依赖（构建耗时不计入 60s 验收预算）"
${COMPOSE[@]} up -d --build --wait gateway mirrorworker

watcher_pid=""
collect_logs() {
  if [ -n "$watcher_pid" ]; then
    kill "$watcher_pid" 2>/dev/null || true
    wait "$watcher_pid" 2>/dev/null || true
    watcher_pid=""
  fi
  ${COMPOSE[@]} logs --no-color mirrorworker > "$EVIDENCE_DIR/mirrorworker.log" 2>&1 || true
  ${COMPOSE[@]} logs --no-color gateway > "$EVIDENCE_DIR/gateway.log" 2>&1 || true
}
trap collect_logs EXIT

echo "==> [2/4] 启动镜写进程控制标记监视者（$COORD_DIR）"
(
  shopt -s nullglob
  while true; do
    for req in "$COORD_DIR"/*.request; do
      [ -e "$req" ] || continue
      base="${req%.request}"
      if [ -f "$base.done" ]; then
        mv -f "$req" "$base.handled" 2>/dev/null || true
        continue
      fi
      op="$(python3 - "$req" <<'PY'
import json, sys
try:
    print(json.load(open(sys.argv[1], encoding='utf-8')).get('op', ''))
except Exception:
    print('')
PY
)"
      echo "$(date -u +%Y-%m-%dT%H:%M:%S.%N) request op=${op:-?} file=$(basename "$req")" >> "$WATCH_LOG"
      case "$op" in
        stop)
          ${COMPOSE[@]} stop mirrorworker >> "$WATCH_LOG" 2>&1 || true
          ;;
        restart)
          ${COMPOSE[@]} restart mirrorworker >> "$WATCH_LOG" 2>&1 || true
          ;;
        start)
          ${COMPOSE[@]} start mirrorworker >> "$WATCH_LOG" 2>&1 || true
          ;;
        *)
          echo "unknown op: $op" >> "$WATCH_LOG"
          ;;
      esac
      printf '{"op":"%s","answered_us":%s}\n' "$op" \
        "$(date +%s%N | cut -c1-16)" > "$base.done"
      mv -f "$req" "$base.handled" 2>/dev/null || true
    done
    sleep 0.15
  done
) &
watcher_pid=$!

echo "==> [3/4] 在 load 容器内执行镜写恢复验收（就绪到裁决预算 60s）"
set +e
${COMPOSE[@]} run --rm -T load python -m drill.recovery \
  --lanes 8 \
  --class-count 24 \
  --budget-seconds 60 \
  --coord-dir /evidence/coord \
  --out /evidence/recovery-acceptance.json \
  > "$EVIDENCE_DIR/run.stdout.json" 2> "$EVIDENCE_DIR/run.stderr.log"
run_rc=$?
set -e

echo "==> [4/4] 汇总同一轮验收材料并给出裁决"
python3 - "$EVIDENCE_DIR/recovery-acceptance.json" \
        "$EVIDENCE_DIR/run.stdout.json" \
        "$EVIDENCE_DIR/recovery-summary.txt" \
        "$run_rc" <<'PY'
import json
import sys

report_path, stdout_path, summary_path, run_rc = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
try:
    with open(report_path, encoding='utf-8') as handle:
        report = json.load(handle)
except Exception:
    with open(stdout_path, encoding='utf-8') as handle:
        report = json.load(handle)

lines = []
def out(text=''):
    print(text)
    lines.append(text)

out('=' * 72)
out('续标 Checkspan · 镜写恢复验收结果')
out('=' * 72)
out(f"轮次订阅 run_id      : {report.get('run_id', '<fatal>')}")
out(f"就绪到裁决耗时        : {report.get('elapsed_from_ready_ms', '?')} ms "
    f"(预算 {report.get('budget_ms', 60000)} ms, "
    f"within_budget={report.get('within_budget')})")

checks = report.get('checks', [])
passed = sum(1 for c in checks if c.get('ok'))
out(f"验收项                : {passed}/{len(checks)} 通过")
for check in checks:
    out(f"  [{'PASS' if check.get('ok') else 'FAIL'}] {check.get('id')} — {check.get('title')}")

scene = report.get('scene', {})
a = scene.get('class_a_authority_only', {})
b = scene.get('class_b_candidate_pending', {})
out('-' * 72)
out(f"A 类 只在权威库       : {a.get('count')} 条 (要求 >=16)，"
    f"重启后补到候选 {report.get('recovery', {}).get('a_backfilled', {}).get('candidate_matching')} 条")
bd = report.get('recovery', {}).get('b_redelivery_digested', {})
out(f"B 类 候选已落地/消息PEL: {b.get('count')} 条 (要求 >=16)，"
    f"重复投递 {bd.get('redelivered_messages')} 条被消化，"
    f"位置二次推进={bd.get('positions_advanced_again')} (必须 False)")
bg = report.get('background', {})
out(f"8 路背景写入          : {bg.get('lanes')} 路 / {bg.get('records')} 条，"
    f"全部 200={bg.get('all_status_200')}")
for op in report.get('cuts', {}).get('operations', []):
    w = op.get('overlap_window', {})
    out(f"控制 {op.get('name')}: {op.get('active_before')}->{op.get('active_after')} "
        f"epoch {op.get('epoch_before')}->{op.get('epoch_after')}；"
        f"背景往返交叠数 overlap={w.get('overlap')} "
        f"(at_activation={w.get('overlap_at_activation')})，overlap_ok={op.get('overlap_ok')}")
hist = report.get('history_recompute', {})
out(f"分区历史可复算        : {hist.get('shard_count')} 个分区，"
    f"all_reproducible={hist.get('all_reproducible')}")
bil = report.get('bilateral', {})
out(f"双侧账项              : 本轮 east={bil.get('run_counts', {}).get('east')} / "
    f"west={bil.get('run_counts', {}).get('west')}，"
    f"指纹一致={bil.get('run_fingerprints_equal')}，"
    f"全局指纹一致={bil.get('global_fingerprints_equal')}，"
    f"inventory complete={bil.get('inventory_complete')}")
probe = report.get('identity_swap_probe') or {}
finding = (probe.get('adjudicator_on_tampered') or {}).get('primary_finding') or {}
out('-' * 72)
out('身份替换反例（同一轮材料）:')
out(f"  两侧确认总数相等     : {probe.get('equal_total_counts')}")
out(f"  被替换的原身份       : {probe.get('original_request_id')} "
    f"(shard {probe.get('original_shard')}, revision {probe.get('original_revision')})")
out(f"  替换身份             : {probe.get('replacement_request_id')}")
out(f"  裁决结果             : tampered passed="
    f"{(probe.get('adjudicator_on_tampered') or {}).get('passed')} (必须 False)，"
    f"code={finding.get('code')}，指出原身份={finding.get('original_request_id')}")
out('=' * 72)

verdict_passed = bool(report.get('verdict', {}).get('passed')) and run_rc == 0
out(f"最终裁决              : {'ACCEPTED（验收通过）' if verdict_passed else 'REJECTED（验收失败）'}")
if not report.get('verdict', {}).get('passed'):
    for failure in report.get('verdict', {}).get('failures', []):
        out(f"  失败项: {failure.get('id')} — {failure.get('title')}")
if report.get('fatal'):
    out(f"  致命错误: {report['fatal']}")

with open(summary_path, 'w', encoding='utf-8') as handle:
    handle.write('\n'.join(lines) + '\n')

sys.exit(0 if verdict_passed else 1)
PY
summary_rc=$?

echo ""
echo "证据目录: $EVIDENCE_DIR"
echo "  - recovery-acceptance.json  完整机器可读报告（同一轮验收材料）"
echo "  - recovery-summary.txt       中文裁决摘要"
echo "  - run.stderr.log             验收进程进度日志"
echo "  - mirrorworker.log / gateway.log / coord-watch.log"
exit "$summary_rc"
