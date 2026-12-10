# 续标 · 消费位置接替台

续标为消息消费者保存分区恢复位置。值班员可在同一个入口维持读写，开通镜写、核验候选库，再移交读写权。网页和 HTTP 接口读取同一现场。

## 本机运行

需要 Docker 和 Compose，默认端口为 `8102`。已占用时设置 `SPAN_PORT`。首次构建会安装固定版本的 Python 驱动。

```bash
docker compose up --build -d --wait gateway mirrorworker
docker compose run --rm -T load
```

打开 `http://127.0.0.1:8102/`。演练从独立容器复用 8 条 HTTP 连接，持续按分区提交。先暂停镜写验证欠账会拒切，再启用镜写、正切、热重载、回切，最后核对双方持久确认。用 `docker compose run --rm -T load python -m drill.run --evidence` 输出逐请求往返、切流时间、分区位置、两边确认以及失败分类。输出中的时钟使用同一 Docker 虚拟机的 Unix 微秒，延迟使用客户端单调时钟。窗口的 `overlap` 统计写入往返区间与控制请求往返区间相交的数量，`overlap_at_activation` 使用服务端接收至生效区间，`near_before` 和 `near_after` 分别按窗口前后 150 毫秒计数。运行 `docker compose logs mirrorworker` 查看投递阻塞。`docker compose down` 停止服务并保留持久卷。每次演练会留下自己的确认历史。

## 请求

| 入口 | 输入与结果 |
| --- | --- |
| `POST /span/confirm` | `{"request_id":"field-01","subscription":"signal","shard":0,"expected_revision":0,"offset":18}`。返回原始持久确认、是否重复，以及本次接单侧和纪元。 |
| `POST /span/group/confirm`（别名 `/span/group-confirm`、`/span/confirm-group`） | `{"request_id":"group-01","subscription":"signal","members":[{"shard":0,"expected_revision":0,"offset":18},{"shard":1,"expected_revision":0,"offset":21}]}`。一个请求身份提交同一次检查点的 2–8 个分区，组内分区不重复。整组在单个数据库事务内按分区顺序锁定并校验：任一成员的预期修订失效（`revision_conflict`）或目标位置不前进（`offset_not_forward`），整组回滚，其他成员也不前进，两库都不留半份组回执。成功返回 `group` 组回执（每个成员的确定性确认号 `<组身份>:g<序号>`、预期/生效修订、目标位置）、`duplicate` 与接单侧/纪元；同身份同正文重投取回同一份组回执并标记重复；同身份换正文返回 `request_identity_conflict`。 |
| `GET /span/group-receipt/group-01`（别名 `/span/group/group-01`） | 按组请求身份查回整份组回执与全部成员。 |
| `GET /span/group-position/signal?shards=0,1,2` | 在单个可重复读快照内一次读取整组分区位置；恢复读取只能看到整组确认之前或之后的位置。`shards` 为 1–16 个不重复分区。 |
| `GET /span/position/signal/0?after=0&limit=20` | 当前恢复位置和可选历史。`after` 是排他修订边界，`limit` 为 0–100。 |
| `GET /span/receipt/field-01` | 按身份查原确认。 |
| `GET /span/watch` | 路由、配置版本、消息流、双侧汇总及最近 40 个控制事件。 |
| `GET /span/inventory/east?limit=10000` | 在单侧一致读视图内导出位置、确认和指纹。`complete` 表示未被行数限制截断。全局核验时停载、等待镜写清空，再取两侧。 |
| `POST /span/reload` | `{"revision":1,"enabled":true,"quota":32,"gap_ms":4}`。以当前配置版本提交，生效后递增配置版本。 |
| `POST /span/promote` | `{"epoch":1}`。以当前纪元尝试接替，通过后递增纪元。欠账较多时立即返回 `409 mirror_behind` 并维持原侧。 |

缺省位置和修订为 0。确认必须前进并匹配上次见到的修订。旧身份原文重投返回原确认，换正文返回 `request_identity_conflict`。新身份的旧修订返回 `revision_conflict`，有效修订和落后位置返回 `offset_not_forward`。这些 409 不推进位置。

组回执与其成员确认在权威侧同一事务提交；镜写时整组作为一条 Redis Stream 信封投递，候选侧在一个事务内应用全部成员与组回执，重复信封按组身份和整条回执核对，每个成员在双库各仅生效一次。`drill.run` 的八路持续写入贯穿正切（east→west）与回切（west→east），并在三个阶段穿插至少 8 组两分区确认、4 组八分区确认、一次并发组内竞争、一次旧修订成员的整组拒绝、一次并发快照原子可见性采样，以及跨切流重发已成功整组的同回执核对。`--evidence` 输出的 `group_report` 给出计数、竞争胜负、混合快照数（必须为 0）、重发纪元和双库成员一次生效核验；`summary.p95_ms` 守护原单分区首发请求 P95 不超过 150 ms。短流程可运行 `docker compose run --rm -T --no-deps load python -m drill.probe group` 单独核验组契约。

## 运行组成

入口和镜写工作进程使用 Python，值班台使用 HTML、CSS 和浏览器原生 JavaScript。`east`、`west` 各使用自己的 PostgreSQL 持久卷，`exchange` 在独立卷积存消息，入口用 SQLite 记录纪元和热重载配置。单实例入口和单实例镜写进程是当前部署契约。控制入口绑定本机演练端口。

自动化测试套件延后。除 `drill.run` 外，可通过 `docker compose run --rm -T load python -m drill.probe --help` 查找针对确认、冲突、镜写、核验和重载的短流程。
