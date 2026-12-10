# 断线恢复交接工具（handoff）

本目录与应用代码（`checkspan/`、`drill/`）分离，用于在客户端断线、权威库接替后，
用实际运行的续标生成可交接记录。所有输入均为合成数据，落到 east/west 两个独立
PostgreSQL 容器与 exchange(Redis AOF) 容器。

## 运行前提

环境已托管独立容器 east、west、exchange（见 `SPAN_EAST/SPAN_WEST/SPAN_BROKER`）。
本机不使用 Docker，改用运行指南中的虚拟环境：

```bash
export SPAN_RUNTIME_DIR=/tmp/checkspan-runtime
export SPAN_BOARD="$SPAN_RUNTIME_DIR/board.db"
export SPAN_URL=http://127.0.0.1:8080
P="$SPAN_RUNTIME_DIR/venv/bin/python"
```

## 一键流水线

```bash
$P -I handoff/reset_env.py     # 清库、清 Redis、重启网关与镜写进程
$P -I handoff/pipeline.py      # 演练 + 60 秒窗口回查 + 重发 + 出表
```

产物写入 `handoff/runs/<时间戳>/`，核心是 `HANDOFF.md` 与同名编号 JSON 证据。

## 脚本职责

| 文件 | 职责 |
| --- | --- |
| `hclient.py` | HTTP 往返；`abort_rst` 发完请求即 RST 关闭、不读应答，模拟主动丢开 |
| `traffic.py` | 八路独立客户端（独立 HTTP 连接）按分片持续提交，逐条留原始往返 |
| `rehearse.py` | 暂停镜写→欠账拒切→启用→正切 east/west→热重载→回切→再接替；注入 RST、旧侧延迟回查、三类 409、无持久证据身份 |
| `sweep.py` | 服务稳定后对清单全部身份回查（receipt/双侧库存/位置），并对 ≥4 个身份原身份重发核验 |
| `report.py` | 汇总为 `HANDOFF.md`，逐行写原意图、持久结果、接单纪元、下一步，并单列值班员判断行 |
| `pipeline.py` | 以第一份运行记录为计时起点、交接表落盘为终点，强制校验 60 秒与 ≥24 身份 |
| `reset_env.py` | 重置双侧库、Redis Stream 与纪元板，重启服务进程 |

## 关键判定口径（与确认契约一致）

- 同 request_id 原文重投：返回原回执且 `duplicate=true`，不产生新持久效果。
- 同 request_id 换正文：`request_identity_conflict`（409），原回执不变。
- 新身份带旧修订：`revision_conflict`；位置不前进：`offset_not_forward`。拒绝不消耗确认号。
- RST 丢开连接不影响服务端事务：有效请求仍持久，是否落地只能事后按身份回查。
- 库存 `complete=false`（被 limit 截断）或缺身份，均不能据此宣告请求未落地。
