# 续标 · 消费位置接替台

续标为消息消费者保存分区恢复位置。值班员可在同一个入口维持读写，开通镜写、核验候选库，再移交读写权。网页和 HTTP 接口读取同一现场。

## 本机运行

需要 Docker 和 Compose，默认端口为 `8102`。已占用时设置 `SPAN_PORT`。首次构建会安装固定版本的 Python 驱动。

```bash
docker compose up --build -d --wait gateway mirrorworker
docker compose run --rm -T load
```

打开 `http://127.0.0.1:8102/`。演练从独立容器复用 8 条 HTTP 连接，持续按分区提交。先暂停镜写验证欠账会拒切，再启用镜写、正切、热重载、回切，最后核对双方持久确认。用 `docker compose run --rm -T load python -m drill.run --evidence` 输出逐请求往返、切流时间、分区位置、两边确认以及失败分类。输出中的时钟使用同一 Docker 虚拟机的 Unix 微秒，延迟使用客户端单调时钟。窗口的 `overlap` 统计写入往返区间与控制请求往返区间相交的数量，`overlap_at_activation` 使用服务端接收至生效区间，`near_before` 和 `near_after` 分别按窗口前后 150 毫秒计数。运行 `docker compose logs mirrorworker` 查看投递阻塞。`docker compose down` 停止服务并保留持久卷。每次演练会留下自己的确认历史。

## 镜写恢复验收（重启两分支，一键可重复）

`drill.run` 证明切换结束后两库对上；`drill/recovery.py` 专门把**镜写进程重启时的两个恢复分支放在同一轮**验收，入口脚本为：

```bash
./scripts/recovery_acceptance.sh
# 可选：SPAN_COMPOSE_PROJECT=checkspan102 SPAN_PORT=8102 ./scripts/recovery_acceptance.sh
```

脚本用 `-f compose.yaml -f compose.recovery.yaml` 启动同一套 Compose 拓扑（`./evidence` 挂载进 load 容器），先 `up --build --wait`，再运行验收引擎，并由宿主机标记监视者在 `evidence/coord/` 协调真实的 `docker compose stop/restart mirrorworker`。首次构建依赖安装不计入 60 秒预算。验收引擎在 load 容器内执行 `python -m drill.recovery --lanes 8 --class-count 24 --budget-seconds 60 --coord-dir /evidence/coord --out /evidence/recovery-acceptance.json`，逐项断言并在失败时以非零码退出。

同一轮的现场与判据：

1. **两类持久现场各 24 条（下限 16），全部经 `POST /span/confirm` 接收路径制造**，每条记录请求原文、回执、修订、接单侧/纪元和客户端实测往返窗口，并在封场普查后回填“初始所在侧”：
   - `a` 类（分区 20–27，每分区 3 条）：暂停镜写后提交，确认只在当时权威库（east）且 `mirror_due=true`，候选库缺失；
   - `b` 类（分区 30–37，每分区 3 条）：先经真实镜写落到候选库并确认消息，随后停镜写进程，用同一回执信封重投并以消费者 `mirrorworker` 名投递进 Stream 消费者组 PEL 但不 ACK，还原“候选已持久化、消息仍待确认”的崩溃残留。
2. **重启真实 mirrorworker 进程**后：A 类逐条补到候选库且回执逐字段一致、权威待办清零；B 类的 24 条重复投递被 `replica.apply` 的同身份同回执幂等消化，PEL/lag 清零、重投消息 ID 被 XACK+XDEL，候选侧分区位置与回执在重启前后快照完全一致（不再次推进修订）。
3. **8 路背景写入**（分区 0–7，8 条独立 HTTP 连接）全程不断，实际完成一次 `east→west` 正切（纪元 +1）和一次 `west→east` 回切（纪元再 +1），最终权威回到 east；两次 `POST /span/promote` 的客户端实测往返窗口都与背景确认窗口有至少 1 个交叠（报告给出 `overlap`、`overlap_at_activation` 及跨纪元样本）。
4. **每个分区的历史顺序可复算**：验收方从自己记录的全部请求按分区重建 `revision=1..N` 无洞且偏移严格前进的链，与两侧 inventory 导出、以及 `GET /span/position/{subscription}/{shard}` 排他分页历史三方对齐；本轮共覆盖 24 个分区（8 背景 + 8 A + 8 B）。
5. **60 秒预算**：引擎以服务、双库与消息流全部就绪为 `ready_us` 起算，到报告落盘给出 `elapsed_from_ready_ms` 并断言 ≤ 60000ms（本机原生栈实测约 6–8 秒；Docker 编排含两次进程控制通常仍在数十秒内）。
6. **等总数身份替换反例**：用同一轮导出的 west 验收材料深拷贝，在两侧确认总数（981/981/篡改 981 之类）完全相等的前提下，把其中一个已确认身份（默认取 A 类首条，如 `recov-<run>-a-s20-1`）替换为 `<原身份>-swapped`；同一套裁决函数必须判 `identity_replaced` 失败， finding 中同时给出 `original_request_id`（原身份）与 `replacement_request_id`。未篡改材料则必须零 finding。

产物在仓库 `evidence/`（已 gitignore）：`recovery-acceptance.json` 是完整机器可读报告（含逐条现场、窗口、快照、全部 check），`recovery-summary.txt` 是中文裁决摘要，`run.stderr.log` 是进度，`mirrorworker.log`/`gateway.log`/`coord-watch.log` 是重启协调与服务日志。重复运行会生成新的 `recov-<hex>` 订阅，不依赖上一轮数据。维护者也可用 `--worker-control-cmd /path/to/control.sh` 把进程控制接到本机脚本（参数为 `stop|restart|start`），或用 `--class-count 16` 验证下限布局。


## 请求

| 入口 | 输入与结果 |
| --- | --- |
| `POST /span/confirm` | `{"request_id":"field-01","subscription":"signal","shard":0,"expected_revision":0,"offset":18}`。返回原始持久确认、是否重复，以及本次接单侧和纪元。 |
| `GET /span/position/signal/0?after=0&limit=20` | 当前恢复位置和可选历史。`after` 是排他修订边界，`limit` 为 0–100。 |
| `GET /span/receipt/field-01` | 按身份查原确认。 |
| `GET /span/watch` | 路由、配置版本、消息流、双侧汇总及最近 40 个控制事件。 |
| `GET /span/inventory/east?limit=10000` | 在单侧一致读视图内导出位置、确认和指纹。`complete` 表示未被行数限制截断。全局核验时停载、等待镜写清空，再取两侧。 |
| `POST /span/reload` | `{"revision":1,"enabled":true,"quota":32,"gap_ms":4}`。以当前配置版本提交，生效后递增配置版本。 |
| `POST /span/promote` | `{"epoch":1}`。以当前纪元尝试接替，通过后递增纪元。欠账较多时立即返回 `409 mirror_behind` 并维持原侧。 |

缺省位置和修订为 0。确认必须前进并匹配上次见到的修订。旧身份原文重投返回原确认，换正文返回 `request_identity_conflict`。新身份的旧修订返回 `revision_conflict`，有效修订和落后位置返回 `offset_not_forward`。这些 409 不推进位置。

## 运行组成

入口和镜写工作进程使用 Python，值班台使用 HTML、CSS 和浏览器原生 JavaScript。`east`、`west` 各使用自己的 PostgreSQL 持久卷，`exchange` 在独立卷积存消息，入口用 SQLite 记录纪元和热重载配置。单实例入口和单实例镜写进程是当前部署契约。控制入口绑定本机演练端口。

自动化测试套件延后。除 `drill.run` 外，可通过 `docker compose run --rm -T load python -m drill.probe --help` 查找针对确认、冲突、镜写、核验和重载的短流程。
