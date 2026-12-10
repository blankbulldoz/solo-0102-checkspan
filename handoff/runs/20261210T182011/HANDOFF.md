# 断线恢复交接记录（续标 · 消费位置接替台）

- 生成时间(UTC): 2026-12-10 18:20:20
- 演练订阅: `signal-1bebc5d11b`　八路客户端(7 个流量分片 + 专用注入分片)，独立 HTTP 连接
- 拓扑: 独立容器 east(PostgreSQL) / west(PostgreSQL) / exchange(Redis AOF)，单实例网关 + 单实例镜写进程
- 场景起点(时钟): 18:20:11.651Z　场景终点: 18:20:19.888Z
- 回查计时: 第一份运行记录 18:20:11.675Z → 交接表回查完成 18:20:20.006Z，实际回查耗时 **0.1116s**（预算 60s，达标），覆盖身份 **32** 个（要求 ≥24）

## 1. 纪元与切流经过（前台全程继续接单）

| 步骤 | 事件 | 结果 | 证据文件 |
| --- | --- | --- | --- |
| 1 | 暂停镜写下提交，尝试接替 | HTTP 409 `mirror_behind`，维持原侧 | 01_paused_sample.json |
| 2 | 启用镜写并正切 east→west | active=west, 纪元 1→2 | 02_control_events.json |
| 3 | 热重载 quota=24/gap_ms=8 后回切 west→east | active=east, 纪元 2→3 | 02_control_events.json |
| 4 | 为旧侧回查暂停/恢复镜写并再次接替 east→west | active=west, 纪元 3→4 | 03_late_cutover.json |

正切生效: 18:20:14.821Z；回切生效: 18:20:16.281Z。回查时路由: `{"active": "west", "epoch": 4, "revision": 6, "enabled": 1, "quota": 24, "gap_ms": 8}`。

## 2. 双侧持久总账（停载追平后的签核视图）

| 侧 | 回执数 | 位置数 | 待镜写 | complete | 指纹 |
| --- | --- | --- | --- | --- | --- |
| east | 1134 | 9 | 0 | True | `a8efbb6296067b9a…` |
| west | 1134 | 9 | 0 | True | `a8efbb6296067b9a…` |

**双侧指纹相等: True**，待镜写均为 0。

### 不完整存储清单的边界（不得据此宣告未落地）

- 以 `limit=5` 截断取库存：east 返回 5 行 / 实际 1134 行，`complete=False`；west 同样 `complete=False`。
- 规则：截断清单只代表“采样到的部分”，缺失身份不能被解释为“请求未落地”；只有 `complete=true` 的全量视图可用于签核。
- 对“同身份正文对不上”的请求，服务端按 `request_identity_conflict` 拒绝且不修改原回执；判断是否落地必须以原身份在完整库存中的回执为准，而非凭正文差异推断。

## 3. 客户端清单（32 个请求身份，逐行可回查）

字段含义：原意图为客户端实际/计划发送的报文；持久结果以双侧完整库存与 `/span/receipt` 回查为准；接单纪元取持久回执的 epoch（与来源侧 origin 对应）；证据键对应运行目录 JSON。

| # | 请求身份 | 分类 | 原意图(分片/修订/offset) | 可确认的持久结果 | 接单纪元/来源 | 下一步动作 | 值班员判断 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `signal-1bebc5d11b-manual:manual-ok` | 收到成功 | shard=7 exp=0 off=9001 | 双侧一致 r1/off9001，receipt 回查 200 | epoch 3 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 2 | `signal-1bebc5d11b-s4:rst-valid-1` | 主动丢开应答(RST) | shard=4 exp=103 off=314 | 双侧一致 r104/off314，receipt 回查 200 | epoch 3 / east | 客户端未读到应答但服务端已持久（双侧可查）；建议原身份原文重发以取回原确认，重发不产生新效果。 | 否 |
| 3 | `signal-1bebc5d11b-s4:oldside-late-check` | 发往旧侧·接替后回查 | shard=4 exp=104 off=319 | 双侧一致 r105/off319，receipt 回查 200 | epoch 3 / east | 回执已在旧权威侧提交并镜写到新侧，双侧一致；原身份原文重发只会返回 duplicate，可安全结案。 | 否 |
| 4 | `signal-1bebc5d11b-s4:rst-valid-2` | 主动丢开应答(RST) | shard=4 exp=105 off=324 | 双侧一致 r106/off324，receipt 回查 200 | epoch 4 / west | 客户端未读到应答但服务端已持久（双侧可查）；建议原身份原文重发以取回原确认，重发不产生新效果。 | 否 |
| 5 | `signal-1bebc5d11b-s4:rst-stale-rev` | 无持久证据 | shard=4 exp=105 off=333 | 双侧库存均无，receipt 回查 404 | 无（未持久） | 客户端 RST 丢开且服务端判冲突，库存双侧均无该身份；不得宣告“已落地”，需值班员决定是否以新身份重提。 | 是 |
| 6 | `signal-1bebc5d11b-conflict:identity-base` | 条件冲突(409)+收到成功 | shard=8 exp=0 off=10 | 双侧一致 r1/off10，receipt 回查 200 | epoch 4 / west | 身份 signal-1bebc5d11b-conflict:identity-base 的首条原文已成功落地；后续换正文同身份请求被 request_identity_conflict 拒绝。重发只允许原语义原文，任何正文变更都必须换新身份。 | 否 |
| 7 | `signal-1bebc5d11b-conflict:stale-revision` | 条件冲突(409) | shard=8 exp=0 off=20 | 双侧库存均无，receipt 回查 404，客户端错误 `revision_conflict` | 无（未持久） | 拒绝不消耗确认号、无持久效果；若业务仍需前进，必须用【新 request_id】并带当前修订重提，不得复用该身份。详见 client_record 中的 409 current 修订。 | 是 |
| 8 | `signal-1bebc5d11b-conflict:offset-backward` | 条件冲突(409) | shard=8 exp=1 off=3 | 双侧库存均无，receipt 回查 404，客户端错误 `offset_not_forward` | 无（未持久） | 拒绝不消耗确认号、无持久效果；若业务仍需前进，必须用【新 request_id】并带当前修订重提，不得复用该身份。详见 client_record 中的 409 current 修订。 | 是 |
| 9 | `signal-1bebc5d11b-conflict:never-sent` | 无持久证据 | shard=8 exp=1 off=99 | 双侧库存均无，receipt 回查 404 | 无（未持久） | 意图从未发出，无任何落地；如仍需要该位置，按当前修订用新身份发起，并先核对分区当前位置。 | 是 |
| 10 | `signal-1bebc5d11b:malformed-json#1` | 无持久证据 | shard=None exp=None off=None | 双侧库存均无，receipt 回查 404 | 无（未持久） | 请求未形成合法身份、服务端未持久；需由业务方修正报文后以新身份重新发起。 | 是 |
| 11 | `signal-1bebc5d11b:empty-body#1` | 无持久证据 | shard=None exp=None off=None | 双侧库存均无，receipt 回查 404，客户端错误 `invalid_request_id` | 无（未持久） | 请求未形成合法身份、服务端未持久；需由业务方修正报文后以新身份重新发起。 | 是 |
| 12 | `signal-1bebc5d11b-s0:1` | 收到成功 | shard=0 exp=0 off=3 | 双侧一致 r1/off3，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 13 | `signal-1bebc5d11b-s0:86` | 收到成功 | shard=0 exp=85 off=258 | 双侧一致 r86/off258，receipt 回查 200 | epoch 2 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 14 | `signal-1bebc5d11b-s0:171` | 收到成功 | shard=0 exp=170 off=513 | 双侧一致 r171/off513，receipt 回查 200 | epoch 4 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 15 | `signal-1bebc5d11b-s1:1` | 收到成功 | shard=1 exp=0 off=3 | 双侧一致 r1/off3，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 16 | `signal-1bebc5d11b-s1:86` | 收到成功 | shard=1 exp=85 off=258 | 双侧一致 r86/off258，receipt 回查 200 | epoch 2 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 17 | `signal-1bebc5d11b-s1:171` | 收到成功 | shard=1 exp=170 off=513 | 双侧一致 r171/off513，receipt 回查 200 | epoch 4 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 18 | `signal-1bebc5d11b-s2:1` | 收到成功 | shard=2 exp=0 off=3 | 双侧一致 r1/off3，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 19 | `signal-1bebc5d11b-s2:87` | 收到成功 | shard=2 exp=86 off=261 | 双侧一致 r87/off261，receipt 回查 200 | epoch 2 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 20 | `signal-1bebc5d11b-s2:172` | 收到成功 | shard=2 exp=171 off=516 | 双侧一致 r172/off516，receipt 回查 200 | epoch 4 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 21 | `signal-1bebc5d11b-s3:1` | 收到成功 | shard=3 exp=0 off=3 | 双侧一致 r1/off3，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 22 | `signal-1bebc5d11b-s3:86` | 收到成功 | shard=3 exp=85 off=258 | 双侧一致 r86/off258，receipt 回查 200 | epoch 2 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 23 | `signal-1bebc5d11b-s3:170` | 收到成功 | shard=3 exp=169 off=510 | 双侧一致 r170/off510，receipt 回查 200 | epoch 4 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 24 | `signal-1bebc5d11b-s4:1` | 收到成功 | shard=4 exp=0 off=3 | 双侧一致 r1/off3，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 25 | `signal-1bebc5d11b-s4:52` | 收到成功 | shard=4 exp=51 off=156 | 双侧一致 r52/off156，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 26 | `signal-1bebc5d11b-s4:103` | 收到成功 | shard=4 exp=102 off=309 | 双侧一致 r103/off309，receipt 回查 200 | epoch 3 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 27 | `signal-1bebc5d11b-s5:1` | 收到成功 | shard=5 exp=0 off=3 | 双侧一致 r1/off3，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 28 | `signal-1bebc5d11b-s5:86` | 收到成功 | shard=5 exp=85 off=258 | 双侧一致 r86/off258，receipt 回查 200 | epoch 2 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 29 | `signal-1bebc5d11b-s5:171` | 收到成功 | shard=5 exp=170 off=513 | 双侧一致 r171/off513，receipt 回查 200 | epoch 4 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 30 | `signal-1bebc5d11b-s6:1` | 收到成功 | shard=6 exp=0 off=3 | 双侧一致 r1/off3，receipt 回查 200 | epoch 1 / east | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 31 | `signal-1bebc5d11b-s6:86` | 收到成功 | shard=6 exp=85 off=258 | 双侧一致 r86/off258，receipt 回查 200 | epoch 2 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |
| 32 | `signal-1bebc5d11b-s6:171` | 收到成功 | shard=6 exp=170 off=513 | 双侧一致 r171/off513，receipt 回查 200 | epoch 4 / west | 已成功且双侧持久一致；原身份原文重发返回 duplicate，无需额外动作。 | 否 |

## 4. 需要值班员判断的行（单列）

| 请求身份 | 分类 | 为什么需要人判断 | 可回查依据 |
| --- | --- | --- | --- |
| `signal-1bebc5d11b-s4:rst-stale-rev` | 无持久证据 | 没有持久证据：不能确认落地，也不能仅凭缺失宣告失败，需结合业务意图决定是否重提。 | receipt 回查=404；east/west 库存命中=False/False（06_sweep.json） |
| `signal-1bebc5d11b-conflict:stale-revision` | 条件冲突(409) | 条件冲突被 409 拒绝、位置未前进；是否仍需推进该分区位置需业务侧裁决，且必须换新身份。 | receipt 回查=404；east/west 库存命中=False/False（06_sweep.json） |
| `signal-1bebc5d11b-conflict:offset-backward` | 条件冲突(409) | 条件冲突被 409 拒绝、位置未前进；是否仍需推进该分区位置需业务侧裁决，且必须换新身份。 | receipt 回查=404；east/west 库存命中=False/False（06_sweep.json） |
| `signal-1bebc5d11b-conflict:never-sent` | 无持久证据 | 没有持久证据：不能确认落地，也不能仅凭缺失宣告失败，需结合业务意图决定是否重提。 | receipt 回查=404；east/west 库存命中=False/False（06_sweep.json） |
| `signal-1bebc5d11b:malformed-json#1` | 无持久证据 | 没有持久证据：不能确认落地，也不能仅凭缺失宣告失败，需结合业务意图决定是否重提。 | receipt 回查=404；east/west 库存命中=False/False（06_sweep.json） |
| `signal-1bebc5d11b:empty-body#1` | 无持久证据 | 没有持久证据：不能确认落地，也不能仅凭缺失宣告失败，需结合业务意图决定是否重提。 | receipt 回查=404；east/west 库存命中=False/False（06_sweep.json） |

## 5. 原身份重发核验（实际回查 + 重发，核实无新增持久效果）

选取 4 个建议原身份重发的请求，逐字重投原报文；重发前后双侧回执数 1134 → 1134，双侧指纹不变: {"east": true, "west": true}。

| 请求身份 | 重发 HTTP | duplicate | 重发前回执(east) | 重发后回执(east) | 回执双侧不变 |
| --- | --- | --- | --- | --- | --- |
| `signal-1bebc5d11b-s4:rst-valid-1` | 200 | True | r104/off314/ep3 | r104/off314/ep3 | True |
| `signal-1bebc5d11b-s4:oldside-late-check` | 200 | True | r105/off319/ep3 | r105/off319/ep3 | True |
| `signal-1bebc5d11b-s4:rst-valid-2` | 200 | True | r106/off324/ep4 | r106/off324/ep4 | True |
| `signal-1bebc5d11b-s0:1` | 200 | True | r1/off3/ep1 | r1/off3/ep1 | True |

**结论: 全部重发仅返回原确认并标记 duplicate，无新增持久效果 = True**。

## 6. 证据文件清单（每行均可回查）

- `00_clock.json`（219 字节）
- `01_paused_sample.json`（1098 字节）
- `02_control_events.json`（2376 字节）
- `03_late_cutover.json`（1322 字节）
- `04_traffic_records.json`（829445 字节）
- `05_injected.json`（10165 字节）
- `06_sweep.json`（842096 字节）
- `07_resend.json`（9159 字节）

回查接口：`GET /span/receipt/<request_id>`、`GET /span/position/<sub>/<shard>`、`GET /span/inventory/east|west`、`GET /span/watch`。原始客户端逐条往返见 04/05 文件中的 start_us/end_us/ms。

> 数据截止说明：本交接表的双侧总账与全部回查均取截至交接表落盘时刻的一致读视图；交接期间前台入口始终保持接单。交接表生成后新到的请求（例如交接后探针 `phc:1`）不属于本清单，但其同样按同事务提交并镜写到双侧，可凭各自 request_id 走相同回查接口核对。
