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
| `GET /span/position/signal/0?after=0&limit=20` | 当前恢复位置和可选历史。`after` 是排他修订边界，`limit` 为 0–100。 |
| `GET /span/receipt/field-01` | 按身份查原确认。 |
| `GET /span/watch` | 路由、配置版本、消息流、双侧汇总及最近 40 个控制事件。 |
| `GET /span/inventory/east?limit=10000` | 在单侧一致读视图内导出位置、确认和指纹。`complete` 表示未被行数限制截断。全局核验时停载、等待镜写清空，再取两侧。 |
| `POST /span/reload` | `{"revision":1,"enabled":true,"quota":32,"gap_ms":4}`。以当前配置版本提交，生效后递增配置版本。 |
| `POST /span/promote` | `{"epoch":1}`。以当前纪元尝试接替，通过后递增纪元。欠账较多时立即返回 `409 mirror_behind` 并维持原侧。可附 `wait_ms`（0–10000）与唯一 `request_id` 让请求在期限内等候合适窗口：期限内需带请求号，等候期间纪元被其他接替推进时按 `promote_superseded` 明确落败，期限届满未等到窗口按 `promote_expired` 到期。同一请求号最多生效一次，重发返回原结果并标记 `replayed`。 |
| `GET /span/promote/field-01` | 按请求号查询接替请求状态：`waiting` 正在等候、`promoted` 已接任、`expired` 已到期、`superseded` 已被取代。到期结果在期限后 250 毫秒内可查询。 |

缺省位置和修订为 0。确认必须前进并匹配上次见到的修订。旧身份原文重投返回原确认，换正文返回 `request_identity_conflict`。新身份的旧修订返回 `revision_conflict`，有效修订和落后位置返回 `offset_not_forward`。这些 409 不推进位置。

## 运行组成

入口和镜写工作进程使用 Python，值班台使用 HTML、CSS 和浏览器原生 JavaScript。`east`、`west` 各使用自己的 PostgreSQL 持久卷，`exchange` 在独立卷积存消息，入口用 SQLite 记录纪元和热重载配置。单实例入口和单实例镜写进程是当前部署契约。控制入口绑定本机演练端口。

自动化测试套件延后。除 `drill.run` 外，可通过 `docker compose run --rm -T load python -m drill.probe --help` 查找针对确认、冲突、镜写、核验和重载的短流程。`docker compose run --rm -T load python -m drill.waiting` 演练等待式接替：八路持续确认下，一轮 32 条欠账在接替请求发出 1 秒左右恢复（两个值班客户端同时发起，恰一个接任，落选者被取代，成功后重发返回原结果），一轮整段 4 秒期限未恢复（请求到期、纪元保持，恢复后重发仍不得生效），两轮分别核对首发 P95、随后读取与双边对账。
