# 续标 · 消费位置接替台

续标为消息消费者保存分区恢复位置。值班员可在同一个入口维持读写，开通镜写、核验候选库，再移交读写权。网页和 HTTP 接口读取同一现场。

## 本机运行

需要 Docker 和 Compose，默认端口为 `8102`。已占用时设置 `SPAN_PORT`。首次构建会安装固定版本的 Python 驱动。

```bash
docker compose up --build -d --wait gateway mirrorworker
docker compose run --rm -T load
```

打开 `http://127.0.0.1:8102/`。演练从独立容器复用 8 条 HTTP 连接，持续按分区提交。先暂停镜写验证欠账会拒切，再启用镜写、正切、热重载、回切，最后核对双方持久确认。用 `docker compose run --rm -T load python -m drill.run --evidence` 输出逐请求往返、切流时间、分区位置、两边确认以及失败分类。输出中的时钟使用同一 Docker 虚拟机的 Unix 微秒，延迟使用客户端单调时钟。窗口的 `overlap` 统计写入往返区间与控制请求往返区间相交的数量，`overlap_at_activation` 使用服务端接收至生效区间，`near_before` 和 `near_after` 分别按窗口前后 150 毫秒计数。运行 `docker compose logs mirrorworker` 查看投递阻塞。`docker compose down` 停止服务并保留持久卷。每次演练会留下自己的确认历史。

### 镜写节奏与自动加速

值班台保存的单批上限和批间间隔是常用的正常节奏。欠账时不必手工调高配额：打开“欠账时自动加速”后，镜写工作进程在待办积到一定规模时临时借更大批次、取消批间停顿，把欠账清完；待办回落后重新使用保存的配额和间隔。`/span/watch` 的 `pace` 同时给出 `saved_quota`/`saved_gap_ms`（保存值）和 `effective_quota`/`effective_gap_ms`（最近一轮实际值）、`mode`（`steady`、`catchup`、`paused`）以及最近的节奏变化。值班台显示“自动加速清欠”或“正常节奏”，保存值始终可以在设置框和接口里查到。热重载仍以当前配置版本提交。

自动加速的演练分两组各跑一遍，两组都先从暂停镜写积累 256 条确认，再以 8 路、每秒约 24 条、每秒一次 16 条突发的同一组输入恢复：

```bash
docker compose run --rm -T load python -m drill.assist --mode manual --evidence
docker compose run --rm -T load python -m drill.assist --mode auto --evidence
```

`manual` 保持保存的 8 条 / 100 毫秒节奏，`auto` 开启自动加速。演练会检查起跑时的全部请求在候选库可查、首发请求端到端延迟、追平后 2 秒平稳输入里节奏回到保存值、追赶中途短时中断消息传送后继续清欠且同一身份只落地一次，最后带载正切与回切并核对两库确认与位置。`--mode both` 连续跑两组。

## 请求

| 入口 | 输入与结果 |
| --- | --- |
| `POST /span/confirm` | `{"request_id":"field-01","subscription":"signal","shard":0,"expected_revision":0,"offset":18}`。返回原始持久确认、是否重复，以及本次接单侧和纪元。 |
| `GET /span/position/signal/0?after=0&limit=20` | 当前恢复位置和可选历史。`after` 是排他修订边界，`limit` 为 0–100。 |
| `GET /span/receipt/field-01` | 按身份查原确认。 |
| `GET /span/watch` | 路由、配置版本、消息流、双侧汇总、镜写节奏 `pace` 及最近 40 个控制事件。 |
| `GET /span/inventory/east?limit=10000` | 在单侧一致读视图内导出位置、确认和指纹。`complete` 表示未被行数限制截断。全局核验时停载、等待镜写清空，再取两侧。 |
| `POST /span/reload` | `{"revision":1,"enabled":true,"quota":32,"gap_ms":4,"assist":true}`。以当前配置版本提交，生效后递增配置版本。省略 `assist` 时保留当前开关。 |
| `POST /span/promote` | `{"epoch":1}`。以当前纪元尝试接替，通过后递增纪元。欠账较多时立即返回 `409 mirror_behind` 并维持原侧。 |

缺省位置和修订为 0。确认必须前进并匹配上次见到的修订。旧身份原文重投返回原确认，换正文返回 `request_identity_conflict`。新身份的旧修订返回 `revision_conflict`，有效修订和落后位置返回 `offset_not_forward`。这些 409 不推进位置。

## 运行组成

入口和镜写工作进程使用 Python，值班台使用 HTML、CSS 和浏览器原生 JavaScript。`east`、`west` 各使用自己的 PostgreSQL 持久卷，`exchange` 在独立卷积存消息，入口用 SQLite 记录纪元和热重载配置。单实例入口和单实例镜写进程是当前部署契约。控制入口绑定本机演练端口。

自动化测试套件延后。除 `drill.run` 外，可通过 `docker compose run --rm -T load python -m drill.probe --help` 查找针对确认、冲突、镜写、核验和重载的短流程，用 `python -m drill.assist --help` 查看镜写恢复节奏演练。
