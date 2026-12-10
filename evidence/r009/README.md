# r009 当班诊断原始记录

两次演练都在托管运行实例上执行：`east`/`west` 两个 PostgreSQL，`exchange` 上的 Redis Stream，
单实例网关（`checkspan.server`）与单实例镜写进程（`checkspan.mirrorworker`），
用 `drill.scene` 驱动，用 `drill.relayctl` 模拟消息传送中断。

| 文件 | 现场 | 结果 |
| --- | --- | --- |
| `r009g-slow.json` | 消息端可达但推进很慢（enabled、quota=1、gap_ms=500） | 8 条欠账 4.7 秒内降到 4 条，候选侧收到 9 条最新确认，判定继续观察 |
| `r009g-down.json` | 消息端不可达（Redis TCP 转发进程停止，镜写保持原配置） | 8 条欠账只增不减（13 条），候选侧 0 条，判定恢复消息传送 |

每个文件都是 `drill.scene run` 的完整输出：`samples` 是全部只读状态采样（含时间戳、耗时与
TCP 可达性），`controls` 是控制命令，`seed_records`/`load_records` 是逐请求回执，
`mirror_worker_log` 是本次演练新增的投递阻塞记录，`inventory`/`identity_check`/`position_check`
是恢复后停载的双方核对。`*.summary.json` 由 `python -m drill.scene summarize <file>` 生成，
只使用原始样本复算，不读服务内部状态。

重建步骤（在实例上）：

```bash
export SPAN_RELAY_CTL="python -m drill.relayctl" SPAN_MIRROR_LOG=/path/to/mirrorworker.log
python -m drill.scene run slow --run diag-slow --out evidence/diag-slow.json
python -m drill.scene run unreachable --run diag-down --out evidence/diag-down.json
```

两次演练之间需要清空两个库的 `confirmations`/`positions` 并重置消息流；`--run` 必须是新的订阅名。
