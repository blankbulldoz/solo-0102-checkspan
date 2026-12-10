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
| `POST /span/confirm`（目标判定） | `{"request_id":"field-02","subscription":"signal","shard":0,"expected_revision":3,"offset":18,"mode":"target"}`。按目标判断：位置已达目标时返回可核对的已满足结果且不写；仍低于目标时保留条件确认所需的修订保护。 |
| `GET /span/position/signal/0?after=0&limit=20` | 当前恢复位置和可选历史。`after` 是排他修订边界，`limit` 为 0–100。 |
| `GET /span/receipt/field-01` | 按身份查原确认。 |
| `GET /span/watch` | 路由、配置版本、消息流、双侧汇总及最近 40 个控制事件。 |
| `GET /span/inventory/east?limit=10000` | 在单侧一致读视图内导出位置、确认和指纹。`complete` 表示未被行数限制截断。全局核验时停载、等待镜写清空，再取两侧。 |
| `POST /span/reload` | `{"revision":1,"enabled":true,"quota":32,"gap_ms":4}`。以当前配置版本提交，生效后递增配置版本。 |
| `POST /span/promote` | `{"epoch":1}`。以当前纪元尝试接替，通过后递增纪元。欠账较多时立即返回 `409 mirror_behind` 并维持原侧。 |

缺省位置和修订为 0。确认必须前进并匹配上次见到的修订。旧身份原文重投返回原确认，换正文返回 `request_identity_conflict`。新身份的旧修订返回 `revision_conflict`，有效修订和落后位置返回 `offset_not_forward`。这些 409 不推进位置。

`mode: "target"`（也可用 `target_mode`、`at_least` 或布尔标志）表示按目标判定。位置已由任何请求推到目标或更远时，返回 `satisfied: true, advanced: false`，附上原确认、目标与当前位置；不新增修订，也不隐藏更晚的位置。目标仍高于位置时，调用保留条件确认：`expected_revision` 必须等于当前修订，写入只把位置推进到自己声明的目标并返回 `advanced: true, satisfied: false`，较晚的位置不会被覆盖；修订在看目标期间被他人推进时返回 `revision_conflict` 并带上当前修订，调用方据此重发同一目标即可。目标模式下相同请求号只按订阅、分区与目标匹配，忽略已经过时的修订；同一身份改目标返回 `request_identity_conflict`。已满足结果以真实确认所在修订为锚，切换后重发仍可核对。普通条件确认不受影响，仍按原冲突规则执行。

## 运行组成

入口和镜写工作进程使用 Python，值班台使用 HTML、CSS 和浏览器原生 JavaScript。`east`、`west` 各使用自己的 PostgreSQL 持久卷，`exchange` 在独立卷积存消息，入口用 SQLite 记录纪元和热重载配置。单实例入口和单实例镜写进程是当前部署契约。控制入口绑定本机演练端口。

自动化测试套件延后。除 `drill.run` 外，可通过 `docker compose run --rm -T load python -m drill.probe --help` 查找针对确认、冲突、镜写、核验和重载的短流程。目标确认争用可用 `docker compose run --rm -T load python -m drill.targets` 复现：默认 8 个客户端轮流争用 4 个分区，每轮每个分区分到 2 次请求（40 轮即每分区 64 次），混合高低目标；端到端计入终局结果所需的全部往返，P95 不超过 150 ms，并在两次切换后核对原身份重发与改目标拒绝。`--clients`、`--shards`、`--rounds` 可调整规模。
