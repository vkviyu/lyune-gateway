# 两阶段真实环境验证

> 建立日期：2026-08-27
>
> 当前状态：Raw QUIC 与 WSS 的 Mac 自动化 M0–M18 均已通过。用户已在真实浏览器确认共享历史，以及 Raw→WSS、WSS→Raw 两个方向的同时在线实时消息；多传输双向实时互通的人工证据已经关闭，完整 UI 操作/负例清单仍单独跟踪。继续在 Mac 上进行源码审计和回归。尚未进入远程 Linux 阶段，也未创建 release。

2026-12-30 的[资源与运维回归](#资源与运维回归)覆盖双向背压、接收过载、多域配置、排空与诊断。详细负载和测量数据见[资源验证记录](resource_validation.md)。

2026-12-30 的[交换与推送回归](#交换与推送回归)记录了在途表、连接代次、节点控制和原生客户端的验证范围。

2026-12-21 增补 [Core NATS 后端回归](#core-nats-后端回归)，覆盖混合路由、双向 TLS、两副本流亲和、断线恢复与真实 IM。

2026-12-20 增补 [QUIC 调度与群聊延迟回归](game_regression.md)，覆盖并发建连、游戏 DATAGRAM、后端回程及 OpenSSL 构建。

此前的 [组件化重构回归](#组件化重构回归) 包含独立 Reactor、双 Worker 的真实 React 操作、原生绑定和四个下游项目的接口复核。

本文既是验证计划，也是持续更新的验证记录。它回答三个问题：当前真实链路怎样搭建、每一项怎样判定通过、实际执行时观察到了什么。设计能力是否存在仍以源码和 `status.md` 为准；本文件只记录真实进程与真实网络中的证据。多传输的代码边界与门禁以 [多传输客户端会话设计](transport_session_design.md) 为准。

## 1. 验证目标与边界

本文保留完整的两阶段验证计划，但当前执行停在 Mac 阶段与源码审计之间：

1. 在真实 MacBook 上启动带 SQLite、真实用户和群成员授权的 Go 后端、Zig 网关与轻量客户端，让浏览器 WSS 与 Raw QUIC 都跑通登录、业务鉴权、持久化群消息和双用户实时推送；
2. Mac 证据和源码审计均通过后，再由项目所有者决定是否把相同组件和场景迁移到远程 Linux，验证跨平台构建、网络 I/O 与 Linux 专属路径；
3. 每次执行保留环境、命令、配置、日志、预期结果、实际结果和问题编号，不能只留下“测试过”的结论；
4. 当前没有生产环境和外部用户。本轮不创建 tag、release、镜像或兼容性承诺。

本轮不是性能宣称，也不以单次 echo 成功代替完整正确性验证。吞吐、长时间 soak、多节点集群和生产安全配置仍需独立证据。

## 2. 组件与真实数据路径

阶段一使用以下四个独立进程。主验收链路不是 echo，而是带真实业务状态的 IM；浏览器可直接走 WSS，也可经轻量 agent 走 Raw QUIC：

```text
Browser / React UI :5173
        ├── WSS + subprotocol lyune.v2 ───────────────> Gateway TCP :8444
        └── HTTP/JSON ─> client-agent :8787
                              └── QUIC + ALPN lyune/2 ─> Gateway UDP :8443
                                                              |
                                                              | 共用 Worker/认证/Exchange/路由
                                                              v
                                                        DirectTransport
        |
        | QUIC + ALPN lyune/2（真实 DirectTransport）
        v
lyune-reactor :9443
```

端口 `8443/UDP` 与 `8444/TCP` 只属于网关；Reactor 固定使用 `9443/UDP`，默认配置与验证配置均保持前后端端口分离。主验收使用 `config/validation-im-macos.json`：WSS 精确 Origin 白名单、认证路由 `.service(1,1)`、IM 路由 `.service(1,2)`、认证门禁和 `.peer` 回推全部开启。`config/validation-macos.json` 只保留为协议 echo/长流诊断配置，`config/validation-pressure-macos.json` 只用于人为缩小队列的 M7 压力负对照；三者都不改写日常默认配置。

### 为什么仍保留 client-agent

浏览器 JavaScript 不能打开任意 UDP socket，也不能直接协商自定义 `lyune/2` QUIC ALPN。现在浏览器默认通过 `lyune.v2` WSS 直接连接 Gateway；client-agent 不再是浏览器使用网关的必需组件，但仍是同一页面切换到 Raw QUIC、对照两种 binding 和验证 UDP 首选路径的必要工具。

两种 binding 的 payload 都是相同 OPEN/DATA：WSS 只在 WebSocket binary message 外增加逻辑 stream envelope，agent 则使用真实 QUIC stream。两者在 Worker 内汇入相同 `TransportSession` 事件，网关到 Reactor 仍走真实 QUIC。WebTransport 当前不在前置路径中。

对应资产：

- `validation/web-client`：浏览器直连 WSS / Raw QUIC 对照的真实登录、建群、邀请码入群、历史消息与实时聊天页面；
- `validation/client-agent`：每个浏览器会话一条独立 QUIC 连接，保存应用 token，并接收后端主动打开的 `.peer` 流；
- `validation/wss-smoke.mjs`：无第三方依赖的 TLS/Upgrade/envelope 登录探针；
- `validation/wss-mixed-im.mjs`：创建两个一次性 WSS 用户与一个 Raw QUIC 用户，执行真实授权、三向群聊、推送和历史一致性检查；
- `validation/wss-negative.mjs`、`validation/wss-capacity.mjs`：逻辑流/WebSocket 违规和每 Worker 连接容量的真实负门禁；
- `validation/wss-protocol.mjs`：WSS ping、单帧/多帧 echo、请求结束前响应、32 并发、required/none 与 RESET/STOP；
- `validation/wss-reconnect-im.mjs`：WSS 接收者离线期间持久化、重新登录后的 SQLite 历史补偿与实时推送恢复；
- `validation/wss-slow-consumer.mjs`：暂停一个真实 WSS TCP 接收端，压满其独立输出边界并确认健康会话继续持久化、请求和接收推送；
- `validation/wss-presence.mjs`：同账号双 WSS 连接聚合、单连接退出、跨续租周期和最终离线；
- `validation/wss-long-stream.mjs`：120 秒活跃流、60 秒静默 sibling、75 秒迟到 DATA 与后续连接复用；
- `validation/wss-fault-recovery.mjs`：自管临时数据库与进程，反复停止 Reactor、强杀 Gateway，并核验恢复时间和 `conn_token` incarnation；
- `validation/reactor/examples/im-sqlite`：Go/quic-go + SQLite 后端，负责密码校验、session、群成员授权、消息持久化与推送目标计算；
- `config/validation-im-macos.json`：阶段一真实 IM 主配置；
- `config/validation-macos.json`、`config/validation-pressure-macos.json`：协议诊断与 M7 专用配置。

## 3. 阶段一：真实 MacBook 单机验证

### 3.1 环境基线

每次正式执行前记录：

- Mac 型号、CPU 架构、macOS 版本；
- Zig、Go、Node.js 和 npm 版本；
- 三个仓库或项目的 commit/工作树状态；
- 实际使用的配置文件摘要、证书指纹和监听端口；
- 防火墙、VPN、代理或端口占用等可能影响结果的本机条件。

工作树允许处于开发状态，但记录中必须写出未提交改动；否则后续无法复现同一个结果。

### 3.2 启动顺序

推荐先从 Gateway 根目录使用一键脚本；它构建并启动四个进程、检查端口、保留日志与 SQLite，按 `Ctrl+C` 有序关闭：

```bash
./run-im-demo.sh
```

Mac 多 Worker/reuseport 增量门禁使用 `./run-im-demo.sh --workers 2`。脚本只在
`/private/tmp/lyune-im-demo/gateway-config.json` 生成运行期配置，不修改版本库中的
单 Worker 基线文件。

首次使用浏览器 WSS 前，在 macOS“钥匙串访问”中导入项目根目录的 `server.crt` 并仅用于本地开发。证书包含 `localhost` 和 `127.0.0.1` SAN，但自签名证书仍必须由用户明确设置信任；页面代码不能绕过 TLS 校验。需要逐进程诊断时再从各项目根目录执行：

```bash
# 1. Go 后端，监听 127.0.0.1:9443
go -C validation/reactor/examples/im-sqlite run . --config config/reactor.json

# 2. Zig 网关，监听 127.0.0.1:8443/UDP 与 :8444/TCP，并连接 Reactor :9443
zig build run -- server --config config/validation-im-macos.json

# 3. 原生 QUIC client-agent
go -C validation/client-agent run . --config config/client-agent.json

# 4. React 验证页面
cd validation/web-client
npm install
npm run dev
```

正式记录时分别保存 Reactor、Gateway、agent 三份日志，不要只保留浏览器截图。

M7 Raw QUIC 压力负对照另开 Reactor `9444/UDP` 和 Gateway `8444/UDP`；UDP 与主验证的 WSS `8444/TCP` 可共用端口号，但日志必须写明协议。Reactor JSON 设置 `"echo_delay": "250ms"`，Gateway 使用 `config/validation-pressure-macos.json`。该配置故意把 `runtime.backend_receive_slots_per_worker` 设为 8，只用于证明满载时的失败是完整、及时且可解释的，不能拿它做吞吐结论。

### 3.3 场景顺序

必须按下面的顺序逐项推进。前置项失败时不继续叠加后续变量。

| 编号 | 场景 | 最低通过条件 |
| --- | --- | --- |
| M0 | 构建与监听 | 原生进程正常构建；`:9443/UDP`、`:8443/UDP`、`:8444/TCP`、`:8787/TCP` 分别由预期进程监听 |
| M1 | 双 QUIC 握手 | agent → Gateway 与 Gateway → Reactor 均协商 `lyune/2`，没有降级或证书误判 |
| M2 | 网关控制交换 | heartbeat/ping 收到正确 ack/pong；Reactor 不应收到该流量 |
| M3 | 单帧 service echo | `.service(1,0)` 的 OPEN+EOF 到达 Reactor，响应原样回到同一客户端流 |
| M4 | 多帧 streaming echo | OPEN、多个 DATA、末帧 EOF 顺序不变；首包响应可在请求结束前返回 |
| M5 | 单连接并发流 | 同一 QUIC 连接上至少 32 个并发双向流全部正确关联，无串流 |
| M6 | 生命周期 | 主动断开、Reactor 重启、Gateway 重启后的失败与恢复均可观察且无假成功 |
| M7 | 压力与慢端 | 慢 Reactor、慢读取和队列压力产生可解释的流控/拒绝，不出现静默截断 |
| M8 | 长流 | 总时长超过 120 秒且至少每 30 秒有一次应用帧的流完整返回；静默超过 60 秒的负对照明确失败而不继续投递 |
| M9 | 真实 IM | 两个真实注册用户获得不同 `dest_id`；错误密码被拒；未入群用户不能读群历史；邀请入群后，双方经 Gateway 收到同一条后端 `.peer` 实时消息；重读 SQLite 历史与实时消息一致 |
| M10 | 显式响应模式 | `required` 返回完整业务帧；`none` 只回空 FIN且后端不回业务帧；错误模式与未知取值明确拒绝；typing 使用 `none` 仍产生对端推送 |
| M11 | 连接级 lifecycle/presence | online/offline、15 秒续租与严格 sequence 生效；同一用户两条连接聚合为 2，关闭一条后仍在线；Gateway 崩溃后孤儿租约在 45 秒内收敛 |
| M12 | 流方向与单向流 | 客户端请求只在 client-initiated bidi；Gateway 推送只在 server-initiated bidi；客户端向推送流回写会只关闭违规连接；单向流额度为 0且不影响同连接后续合法流 |
| M13 | 流取消 | 请求输入 RESET、响应 STOP_SENDING、后端 reset/stop 都按方向精确清理/传播；无 Exchange 泄漏、无客户端 deadline 悬挂、同连接其他流可继续 |
| M14 | 进程重启身份隔离 | `conn_token` 固定 16 字节且含随机 incarnation；重启前后 token 不同，旧 sequence/kick 不命中新连接；旧 presence 只经租约退出 |
| M15 | 混合负载 | 多真实用户在同一时间混合 required、none、typing、持久消息、推送与取消；成功/拒绝均完整可解释，无串流、错投或长期挂起 |
| M16 | 反复故障恢复 | 多轮 Reactor/Gateway/agent 中断与恢复；记录首请求语义、重连时间、在途结果和租约收敛，不出现假成功、身份碰撞或无法恢复的池状态 |
| M17 | soak 与资源趋势 | 真实 IM 活跃流量和定期故障注入持续运行；RSS、FD、连接、Exchange、inflight、接收槽位和 SQLite 增长符合负载，不单调泄漏 |
| M18 | 干净环境总复跑 | 新数据库、新进程、固定命令完整复跑 M0–M17；源码/文档/配置一致，无阻断项后形成候选 Mac 基线；进入 Linux 还需通过源码审计并由项目所有者明确决定 |

M0–M4 构成“传输最小闭环”，M9 构成有业务意义的应用闭环，M10–M14 固化协议基础能力，M15–M18 才证明这些能力能在混合负载、故障和时间维度下共同工作。阶段一必须 M0–M18 全部通过；echo 成功不能代替身份、授权、持久化、主动推送或资源稳定性。

### 3.4 阶段一退出条件

- M0–M18 有可复现记录，已知失败有稳定复现步骤和问题编号；
- 至少完成一次全新进程启动后的 M0–M5，而不是复用未知状态的长驻进程；
- Web UI 展示的结果与三份原生日志能按时间和 stream 对上；
- Reactor 和 client-agent 的 codec 均有当前线格式单元测试；
- 文档中的启动命令在新的 shell 会话可直接执行；
- 阶段一发现的阻断性协议错误先修复并重新验证；是否进入远程 Linux 还取决于源码审计结论和项目所有者决定。

截至 2026-08-29，commit `425f2a6` 的原始 Raw QUIC M0–M18 和之后的 TransportSession Raw-only M0–M18 均已满足。2026-08-30 加入 WSS 后，又独立完成真实 QUIC↔WSS 混合用户闭环、协议并发/取消、畸形输入、慢消费者、断线补偿、presence、120 秒长流、双 Worker、反复进程故障、混合 soak 与干净 M18 自动化总复跑。2026-08-31 至 09-01 的人工浏览器操作又证明 WSS 与 Raw 共享用户/历史路径，并且双方同时在线时两个方向的新消息都能实时到达。多传输双向实时互通的人工证据已经关闭；错误密码、注册和建群/入群仍未形成完整的逐项人工记录。

### 3.5 多传输增量门禁

WSS 轮逐项复用 M0–M18 的业务判据，并至少覆盖三种会话组合：WSS↔WSS、WSS↔Raw QUIC、Raw QUIC↔Raw QUIC。除此之外必须增加：

- 有效/缺失/错误 Origin、Host-SNI 不一致、错误 path/subprotocol、未 masked、分片、超大或畸形 frame；
- 单 WSS 会话输出队列打满时只隔离该会话，其他 WSS/QUIC 用户仍可收发；EPHEMERAL 可丢，可靠消息不能静默丢；
- WSS TCP 中断、Gateway/Reactor 重启后失败明确，重连后按 `message_id`/cursor 补齐持久消息，typing 等瞬时事件不重放；
- `runtime.workers > 1` 时 TCP reuseport、连接所有权和 SessionHandle generation 正确；
- 混合负载后的 RSS、accepted/listener FD、clients、Exchange、inflight、receive slot 和 SQLite 趋势有明确基线。

### 3.6 人工浏览器验收状态

| 检查项 | 当前状态 | 说明 |
| --- | --- | --- |
| 浏览器信任本地开发证书并建立 WSS | 已完成 | 用户已在 macOS 钥匙串中信任 `server.crt`，真实页面可登录 |
| WSS 读取 Raw 用户已持久化的群消息 | 已完成 | 证明两种 binding 汇入相同认证、路由和 SQLite 历史路径 |
| WSS→Raw 同时在线实时推送 | 已完成 | WSS 用户发送的两条消息均由 Raw 用户实时看到 |
| Raw→WSS 同时在线实时推送 | 已完成 | 双方同时在线时，Raw 用户发送的新消息由 WSS 浏览器页面实时收到，无需刷新或重读历史 |
| 错误密码、注册、建群/邀请码入群 | 待完整人工记录 | 自动化已覆盖，但仍需 UI 级证据才能关闭人工清单 |

双向实时互通已经关闭；剩余 UI 操作清单不再自动触发下一阶段。当前先执行 [源码逐行审计](code_audit.md)，之后再决定补齐人工清单、修改实现或进入 Linux 的顺序。

## 4. 阶段二：远程 Linux 真实验证

> 当前暂停。以下内容保留为未来可执行计划，不代表已经批准开始。

阶段二不重新发明测试工具。应固定阶段一通过时的 Gateway、Reactor、client-agent、场景数据和记录格式，只改变操作系统、网络边界和 Linux 专属配置。

### 4.1 第一组拓扑

```text
Mac Browser + client-agent
            |
            | Internet / private network UDP
            v
remote Linux: lyune-gateway
            |
            | loopback QUIC
            v
remote Linux: lyune-reactor
```

先在一个 Linux 主机上验证跨公网或跨私网的真实客户端链路。通过后再把 Reactor 移到另一台主机，区分“客户端跨网”和“后端跨网”的问题。双网关、anycast/l4_lb 和 peer link 属于其后的 Linux 集群验证，不应与第一轮跨平台冒烟同时引入。

### 4.2 Linux 增量检查

除重跑 M0–M18 中适用于远程拓扑的场景外，至少增加：

- 发行版、内核、CPU 架构、libc、文件描述符和 UDP 缓冲区限制；
- `io_uring` 实际启用情况及回退路径；
- `SO_REUSEPORT` 与 cBPF attach，多个 Worker socket 的真实内核分流；
- 主机防火墙、安全组、NAT、MTU 与 UDP 空闲超时；
- `runtime.workers > 1` 下 CID owner、内核分流和用户态 handoff 的一致性；
- Mac 与 Linux 上相同场景的握手、错误、延迟和资源趋势对照；
- 服务重启、远端网络中断、丢包/延迟/重排，之后再进入 `tc netem` 与 soak。

### 4.3 阶段二退出条件

- Mac client-agent → Linux Gateway → Linux Reactor 的 M0–M18 适用场景全部完成；
- Linux 多 Worker 的 reuseport/cBPF 有内核层证据，不只依赖应用日志推断；
- 至少一次 Reactor 跨主机部署通过 M3–M6；
- macOS 与 Linux 的差异、规避方式和未解决风险已经写入执行记录；
- 没有阻断性跨平台问题；未完成的集群/netem/soak 项进入后续明确任务。

## 5. 执行记录模板

每次执行在本节追加一条，不覆盖旧记录。大体积原始日志可以放在不入库的临时目录，文档中记录其保存位置和摘要；关键失败片段应去除隐私后随问题保存。

```markdown
### YYYY-MM-DD / run-id / Mx

- 执行人：
- 环境：硬件、OS/内核、工具版本
- 代码：Gateway commit/dirty、Reactor commit/dirty、client commit/dirty
- 配置：文件、关键覆盖项、证书指纹
- 命令：
- 预期：
- 实际：
- 证据：三端日志时间点、UI 截图或统计
- 结果：PASS / FAIL / BLOCKED
- 问题：编号、复现步骤、临时规避
- 下一步：
```

## 6. 执行记录

### 2026-08-27 / baseline-audit / M0

- 环境：macOS arm64；Zig 0.16.0；Go 1.26.2；Node.js 22.23.2；npm 10.9.8。
- 代码：Gateway 冻结基线已存在；Reactor 工作树包含一处未提交的 ALPN 调整。
- 实际：准备检查发现 Reactor 仍使用旧 v3/16B 帧格式，ALPN 为 `lyune-im`；默认 Gateway 和 Reactor 同时使用 `8443`；仓库中的 client simulator 尚未实现；浏览器不能直连 `lyune/1`。
- 结果：M0 尚未执行，准备项 FAIL。
- 下一步：对齐 Reactor codec/ALPN/端口，增加阶段一配置、client-agent 与 React UI 后重新执行 M0。

### 2026-08-27 / macos-smoke-001 / M0–M6、M8

- 环境：MacBook，Apple Silicon arm64；macOS 26.3.1（25D2128）；Zig 0.16.0；Go 1.26.2；Node.js 22.23.2；npm 10.9.8。
- 代码：Gateway `005ff52` + dirty；Reactor `7d18720` + dirty；client-agent 和 Web UI 位于 Gateway 未提交工作树。Gateway 与 Reactor 的改动详情应随本轮提交一同保留。
- 配置：`config/validation-macos.json`；Gateway `127.0.0.1:8443`；Reactor `127.0.0.1:9443`；agent `127.0.0.1:8787`；单 Worker；auth/cluster 关闭；开发证书 SHA-256 `245f48605345f71405a88b5fbc1d649b56e6632dd6a79efcfe3f308d520af7c1`。
- M0：PASS。三个原生进程均成功启动并监听预期端口；Gateway 单元测试 244 pass、1 skip。
- M1：PASS。agent → Gateway 协商 ALPN `lyune/1`；Gateway 创建到 Reactor 的真实 QUIC 连接。
- M2：PASS。ping/pong 用时 0 ms；Reactor 日志没有出现控制帧。
- M3：PASS。`.service(1,0)` 单帧请求用时 2 ms，响应正文为 `echo: hello through lyune`。
- M4：PASS。请求 OPEN、DATA、DATA+EOF 分别在 0/400/801 ms 发出；响应在 55/460/863 ms 到达，顺序正确，且首包早于请求 FIN。
- M5：PASS。同一 QUIC 连接上的 32 个并发流全部返回且无串流；单流完成时间约 7–69 ms。Gateway 日志记录了 32 组独立的 client/backend stream 映射，Reactor 日志记录了 32 次对应请求。
- UI 复验：PASS。真实浏览器依次点击 M2–M5，页面记录 M2/M3/M4 为 1/1、M5 为 32/32 且 0 失败；M4 显示首响应早于请求 FIN，浏览器控制台没有错误。
- M6：PASS，但恢复不是无损的。Reactor 停机后，下一次 M3 在 22 ms 收到网关 `backend unavailable` 并被 agent 正确判为 FAIL；Reactor 重启后第一次请求仍以 `backend unavailable` 失败并触发重连，随后一次请求 PASS。Gateway 停机时，在途 M3 于 10,001 ms 读取截止后 FAIL；quic-go 约一个空闲检测周期后才把连接状态更新为 DISCONNECTED，显式重新握手后 M3 PASS。整个过程没有把错误当成功，但调用方必须承担失败与重试。
- M8：FAIL，已稳定复现。61 秒两帧对照流 PASS：响应分别在 11 ms 和 61,057 ms 返回；这不能关闭缺口，因为回收每 60 秒摊薄执行，实际失效点受清理相位影响。125 秒两帧流中 Reactor 在 0 秒收到 `expiry-open`、125 秒收到 `expiry-final`，Gateway 随后记录 `orphan backend response: backend_stream=8`，agent 于 140,002 ms 以 `context deadline exceeded` 结束。它证明映射按创建时间回收，但两帧之间也静默了 125 秒，因此不能直接作为空闲超时修复后的正向标准。
- 发现并修复：① DirectTransport 写入 picoquic 后没有立即驱动客户端，数据可能等待旧的 10 秒定时器；② libxev 定时器已激活时只更新了内存中的间隔，没有 `reset` 到更早的 picoquic deadline。修复后 M3–M5 重跑通过，原先约 10 秒的延迟消失。
- 仍需跟踪：首次运行时观察到 Reactor 连接在空闲关闭边界仍被池视作 ready，请求可能先超时、下一次才返回 `backend unavailable` 并触发重连。本轮专用配置把空闲超时提高到 120 秒并启用 Reactor keepalive，只用于稳定执行；M6 证明了失败可见和后续恢复，但没有提供首请求透明重试。
- 结果：M0–M6 PASS；M8 FAIL；阶段一尚未完成，M7/M9 未执行，M8 阻断未关闭。
- 下一步：先把普通 service 回程映射改为空闲超时并重跑 125 秒场景，再执行 M7 慢端/压力；M9 认证与推送使用独立配置执行。阶段一退出条件满足前不进入远程 Linux。

### 2026-08-27 / macos-m8-idle-fix-001 / M8

- 代码：Gateway `005ff52` + dirty，在 `inflight.Route` 中以 `last_active_at` 替代创建时间；完整客户端 DATA 被接纳和后端响应成功写回都会刷新。认证等待仍使用 `created_at` 绝对超时。
- 单元验证：新增“活跃 route 刷新而同龄 auth 仍过期”用例；完整 Zig 结果为 245 pass、1 skip，共 246 项。
- 正向场景：同一流发送 `active-0/30/60/90/120` 五帧，分片间隔 30,000 ms，总时长 120,063 ms，超时 150,000 ms。
- 正向实际：请求在 0/30,000/60,002/90,003/120,004 ms 发出；响应在 45/30,012/60,013/90,012/120,063 ms 返回；1/1 PASS。Gateway 没有产生该流的 orphan 日志，Reactor 收到全部五帧。
- 静默负对照：`idle-open` 与 `idle-final` 间隔 125,000 ms。首帧响应在 10 ms 返回；末帧在 125,001 ms 收到 Gateway `request expired`，0/1、按预期 FAIL。Reactor 只收到 `idle-open`，未收到过期后的业务末帧。
- 观测细节：Gateway 给已过期后端流补 FIN 后，Reactor 的空 EOF 响应会被记为一次 orphan；这是收尾响应无客户端映射的日志噪声，不改变“业务末帧未继续投递、客户端收到明确错误”的结果，后续可单独降噪。
- 结果：M8 PASS。普通 service 映射现为应用层空闲超时，不再按总存活时间误杀持续活跃的长流；真实静默流仍能回收。
- 下一步：执行 M7 慢 Reactor、慢客户端读取和队列压力；M9 使用独立认证配置。

### 2026-08-28 / macos-m7-pressure-001 / M7

- 配置：Reactor `127.0.0.1:9444 --echo-delay 250ms`；Gateway `config/validation-pressure-macos.json` 监听 `8444`，单 Worker、当时的后端轮询 10 ms、后端接收池人为限制为 8 槽；agent 使用一条真实 QUIC 连接。
- 慢 Reactor：单请求响应正文完整，约 260 ms 返回。首次执行曾稳定延迟到约 10 秒；根因是 Worker 定时器收割后端响应并写入客户端 picoquic 队列后，没有主动驱动客户端侧 ServerDriver。增加应用写 flush 后重跑通过。
- 队列压力：同一客户端 QUIC 连接发起 32 个并发流。8 个收到完整 echo；24 个因 8 槽上限被拒，全部约 260 ms 收到 `gateway_error: backend connection failed`，没有一项等到 5/10 秒客户端 deadline。
- 失败传播修复：接收池满仍按既有安全策略废弃后端连接，已入池的完整帧先交付；随后 Worker 按失败后端连接 id 精确摘除普通与认证 inflight，分别回 `gateway_error`/`auth_failure` 并回收配额和认证 buffer。同一逻辑 transport 的健康副本不被误伤。
- 恢复：压力触发断连后，第一次请求收到 3 ms 的 `backend unavailable` 并唤醒重连；Gateway 随后重新建立到 Reactor 的 QUIC 连接。
- 慢客户端：agent 延迟 3,000 ms 才开始读响应，最终在 3,001 ms 读到完整帧 `echo: M7 slow client retains full frame`，无截断或错序。
- 结果：M7 PASS。这里证明的是有界压力下的完整成功或明确失败，不是吞吐/容量宣称；跨两段 QUIC 的主动背压仍是后续独立设计项。

### 2026-08-28 / macos-real-im-002 / M9

- 组件：React/Vite 页面、Go client-agent、最新 ReleaseSafe Gateway、Go Reactor、SQLite `/private/tmp/lyune-im-mac-stage.sqlite`；Gateway 使用 `config/validation-im-macos.json`，认证为必需。
- 后端语义：用户密码采用带随机 salt 的 Argon2id；应用 token 随机生成且只以 SHA-256 摘要存库；SQLite 保存用户、session、群、成员关系与消息；所有群历史和发消息操作都在 Reactor 重新校验 token 与成员资格。
- 认证：`alice_final_mac` 注册成功并获 `dest_id=3`、TTL 3600 秒；同一用户错误密码登录得到 HTTP 401 与 `invalid username or password`；`bob_final_mac` 注册成功并获独立的 `dest_id=4`。Gateway 日志分别记录 auth success/failure。
- 授权：Alice 创建群 `Mac 最终真实验证群`；Bob 入群前读取历史得到 `not authorized for this group`，使用邀请码加入后才能读取和发送。
- 双向实时消息：Alice 消息和 Bob 回复都先经 `.service(1,2)` 到 Reactor、写入 SQLite，再由 Reactor 主动开 `.peer` 流回 Gateway。每次 Gateway 都记录 `targets=2 delivered=2 routed=0 unreachable=0`；双方 agent 事件队列收到相同目标 `[3,4]` 与完整 JSON 消息，历史接口按 id 返回同样两条记录。
- 浏览器复验：两个真实浏览器标签页分别登录不同用户、加入同一群并双向发送；页面在对端长轮询周期内实时出现消息。修复了 React effect 把 `scrollIntoView()` 返回的 Promise 误当 cleanup 导致状态更新后崩溃的问题，修复后控制台无错误。
- 结果：M9 PASS；M0–M9 至此全部通过，Mac 阶段完成。SQLite 数据位于临时目录，仅作本地验证证据，不是生产数据。

> 后续协议基础能力扩展使原“Mac 阶段完成”结论失效；该记录仍准确描述当时的 M0–M9，
> 当前阶段门禁已经扩展为 M0–M18，以本文顶部状态和 3.3/3.4 为准。

### 2026-08-28 / macos-protocol-v2-003 / M10–M14

- 代码：Gateway、Reactor、client-agent 与 Web UI 均为 dirty 开发工作树；当前不做兼容层，ALPN 破坏性提升为 `lyune/2`。Gateway 默认测试 254 pass、1 skip，共 255 项；ReleaseSafe 构建通过；Reactor/client-agent Go 测试和 React 生产构建通过。
- M10：PASS。OPEN byte 5 从保留字节改为显式 `response_mode`。required 的持久消息返回业务结果；typing 使用 none，在 0.7 ms 左右只收到空 FIN，而 Bob 收到真实 `.peer` typing 推送。Gateway/peer/lifecycle 的模式白名单和错误模式均有回归覆盖。
- M11：PASS。Gateway 在认证后发 online、关闭时发 offline、每 15 秒发续租；Reactor 默认租约 45 秒并按 sequence 拒绝迟到事件。Alice 两连接聚合为 2，关闭一条后为 1；崩溃来不及发 offline 时由租约收敛。聚合属于 Reactor，Gateway 不关心设备类型或“用户整体在线”。
- M12：PASS。client-initiated bidi 承载请求，server-initiated bidi 承载推送且反向只接受空 FIN。故意让 Alice 在推送流写应用帧后，Gateway 以 protocol violation 只关闭 Alice；Bob 的连接继续 ping/收发。单向流传输额度为 0，尝试打开在 deadline 内失败，之后同连接合法 bidi 仍工作。
- M13：PASS。客户端在首帧竞态中 RESET 输入能立即收到 reset 确认而不悬挂；STOP 返回方向后请求可继续处理，后续同连接 ping 成功。picoquic 的 stream_reset/stop_sending 事件已贯通 ServerDriver、ClientDriver、DirectTransport/BackendPool 和 Worker，后端取消不再只靠超时回收。
- M14 发现：旧 64 位 token 仅含 node/worker/slot/generation，Gateway 重启后确定性复用；旧 presence 的高 sequence 会吞掉新进程的 sequence=1，迟到 kick 也可能误伤新连接。没有清空数据库规避，而是把 token 改成含 64 位随机 incarnation 的 128 位不透明身份，AuthContext 18 字节、SessionLifecycle 51 字节、kick/group 使用独立 TokenList，SQLite 按 BLOB 存储。
- M14 复验：PASS。全新 SQLite 中 token 长度均为 16。Gateway 崩溃前 Alice token 为 `1430C16A752388800001000000010001`，重启后为 `6CFE7886CB4DCF8E0001000000000001`；新 token 的 sequence=1 正常入库。短暂窗口显示 Alice 2 条在线租约，旧租约过期后收敛为 1，Bob 的孤儿租约收敛为 0。
- 真实业务复验：错误密码 HTTP 401；Bob 入群前历史授权失败；入群后 typing 与持久消息均经 Gateway 到达双方；presence 为两用户各一连接。数据库确认消息持久化和 16 字节 token。随后真实 React 页面登录 Alice，展示 `dest_id=2`、`lyune/2`、在线汇总和 SQLite 历史，并从页面发送持久消息 #2。
- 已知行为：长时间挂起/系统休眠使后端 QUIC 空闲关闭后，DirectTransport 仍可能让恢复后的第一个请求明确失败并触发重连，下一次成功；没有假成功，但不是透明恢复。此项纳入 M16，不以本轮成功掩盖。
- 结果：M10–M14 PASS；Mac 阶段整体为 M0–M14 PASS、M15–M18 PENDING，尚不允许进入 Linux。
- 下一步：依次执行 M15 混合负载、M16 多轮故障恢复、M17 soak/资源趋势、M18 干净环境总复跑；不增加新的 IM 产品功能。

### 2026-08-29 / macos-m15-mixed-001 / M15

- 工具：新增 `validation/client-agent/cmd/im-mixed-load`。它只驱动 loopback agent API；每个用户仍由 agent 建立独立原生 QUIC 连接，业务命令仍经 Gateway 到 Reactor/SQLite，不用内存假数据替代任一段链路。
- 单轮负载：8 个真实注册用户加入同一群，并发完成 32 条 required 持久消息、64 个 none typing、32 次 history/presence 查询；每位用户都精确收到 32 条 message push 和 64 条 typing push，SQLite 重读包含全部 32 条消息。
- 同时诊断：16/16 required echo、16/16 none echo、8/8 请求输入 RESET、8/8 响应 STOP_SENDING，取消后的同连接 ping 1/1。没有串流、错投、重复 push、客户端 deadline 挂起或 Exchange 遗留。
- 结果：M15 PASS。真实业务负载与协议取消/无响应模式可以同时工作，不能再用“分别跑过”掩盖组合问题。

### 2026-08-29 / macos-m16-recovery-001 / M16

- Reactor、Gateway、agent 均做过多轮停止/重启，并在每次恢复后继续执行混合负载。后端连接句柄加入 16 位 generation，QUIC 重连从原始 stream 0 重新编号时不会与旧 inflight 发生 ABA。
- Gateway 强制终止时，在途客户端请求于自身 10,001 ms deadline 明确失败，没有假成功；Gateway 重启并重新认证后首个 echo 7 ms 成功。相同用户重启前后 token 分别为 `A5CA992675F9E0E80001000000080003` 与 `76DD95F8CF29A67B0001000000000001`，均为 16 字节且 incarnation 不同。
- Reactor 停机后下一请求 0 ms 收到 `backend unavailable`；Reactor 使用同一 SQLite 重启后首次重试即在 1 ms 成功。agent 重启后第二轮 8 用户、32 消息、64 typing、32 查询混合负载在 802 ms 完成。
- 失败通知不再折叠为一个“全部 transport”标志：DirectTransport 为每个连接代际定容保留并逐项消费 failure selector，多个副本同时失败也不会误杀健康副本或漏掉失败域。
- 结果：M16 PASS。恢复语义仍是“失败可见、调用方重试”，不是承诺在途请求透明重放。

### 2026-08-29 / macos-m17-soak-001 / M17

- 初轮 soak 曾出现 64 个 typing push 偶发只有 63 个。线级诊断定位到 Reactor `protocol.WriteFrame` 把 header/body 分两次写且忽略短写计数；并发 server-initiated push 因而可能在流上出现不完整帧。修复为先 `MarshalFrame` 得到不可变完整线帧，再循环写到全部字节完成，并加入短写 writer 回归测试。
- 修复后连续 70 批真实混合负载全部通过；每批 4 用户、8 条持久消息、64 个 typing、8 次查询，并包含 required/none、RESET、STOP 与取消后 ping。第 10 批后重启 Reactor，第 15 批后重启 Gateway+agent，后续批次仍全部通过。
- 其中连续 50 批资源窗口的 SQLite 计数从 `users/groups/members/messages/sessions/presence = 168/41/164/328/168/168` 精确增长到 `368/91/364/728/368/368`，文件从 139,264 增到 278,528 字节，与 200 个用户、50 个群、400 条消息完全对应。
- 同一窗口 Reactor/Gateway/agent RSS 由 `23248/3456/10016 KiB`，中点 `124496/5216/22800 KiB`，结束时回落到 `26320/4544/21184 KiB`；FD 始终为 `14/9/8`。Gateway 空闲快照始终为 4 条后端连接，Exchange、inflight、recv slot 和 pending failure 全部归零。
- 结果：M17 PASS。该记录证明受控 workload 下没有单调资源泄漏，不是生产容量、无限时长稳定性或 Linux 行为宣称。

### 2026-08-29 / macos-m18-final-001 / M0–M18

- 环境：macOS 26.3.1（25D2128）arm64；Zig 0.16.0；Go 1.27.0；Node 22.23.2；npm 10.9.8。Gateway 基点 `564b897` + 本轮 dirty，Reactor 基点 `00d553e` + 本轮 dirty；全新数据库 `/private/tmp/lyune-im-v2-m18-001.sqlite`，全新 Reactor/Gateway/agent 进程。
- M0–M7：`:9443/:8443/:8787` 归属正确，双段 ALPN 均为 `lyune/2`；ping 0 ms，单帧 echo 11 ms，streaming 在请求完成前逐帧返回，32/32 单连接并发通过。M7 的 8 槽负对照仍为 8 个完整成功、24 个约 278 ms 明确失败；连接恢复后 3,001 ms 慢读取拿到完整响应。
- M8 在总复跑中发现新的复用隔离错误：活跃流与静默流的后端句柄高 32 位相同、低 32 位分别为 stream 0/4；静默流到 deadline 后，旧 `invalidateStream` 关闭了整条后端连接，导致活跃兄弟流在 60 秒被错误终止。修复为 picoquic `discard_stream`，只对目标流发送 RESET_STREAM + STOP_SENDING 并立即 flush，共享连接保持 ready。
- M8 最终复验：活跃流在 `0/30,001/60,003/90,005/120,007 ms` 发出，五个响应在 `8/30,003/60,009/90,012/120,015 ms` 全部返回；同连接静默流在 60,007 ms 收到 `backend response timeout`。此时后端连接仍为 4，随后同一认证连接 ping 0 ms、echo 8 ms。
- M9–M14：错误密码拒绝；未入群历史拒绝；入群后两位用户分别发送消息 33/34，双方收到目标 `[2,11]` 的相同 `.peer` 事件，SQLite 历史一致。同用户双连接 presence 为 2，关一条后为 1。非法向 Gateway-initiated 流回写只关闭违规用户，健康用户 echo 10 ms；单向流在 3,005 ms 被拒，后续 bidi 3 ms 成功。RESET/STOP 混合诊断均通过，Gateway 崩溃前后 16 字节 token 不同。
- M15–M17 代表性复跑：两轮 8 用户、32 消息、64 typing、32 查询均通过；之后 10 批 4 用户短 soak 全部通过。10 批前后 Gateway RSS `5648→5776 KiB`，Reactor `121392→92960 KiB`，agent `25120→23904 KiB`；FD 为 `9/14/8` 不变。SQLite 精确新增 40 用户、10 群、40 成员和 80 条消息，文件 `73728→90112` 字节。
- 最终浏览器：两个 React 标签页分别注册为 `dest_id=60/61`，创建并加入 group 14；两边均显示 2/2 在线、2 条连接，并实时看到对方经 Gateway 发送、SQLite 分配 id 148/149 的双向消息。两个页面控制台均无 error。
- 最终静态门禁：`zig fmt --check build.zig src`、257 pass/1 skip 的 Zig 测试、ReleaseSafe、Reactor/client-agent Go 测试、React production build 和两个仓库 `git diff --check` 全部通过。
- 当时结果：Raw QUIC M0–M18 PASS，并冻结了该验证资产。后续因增加 WSS/TCP 回退而重新打开 Mac 阶段；本条历史记录不再代表当前允许进入远程 Linux。不创建 tag、release 或生产承诺。

### 2026-08-29 / macos-transport-session-raw-001 / M0–M18

- 目标与隔离：只引入 tagged `TransportSession` 和唯一的 `RawQuicSession`。客户端 ALPN、OPEN/DATA 字节、真实 QUIC stream/datagram、Gateway → Reactor 和 peer link 均保持不变；本轮没有 WSS listener、WebSocket envelope 或 TCP 代码。
- 结构结果：`ConnectionContext.transport` 成为 Worker 客户端写流、主动开流、临时消息、RESET/STOP/discard 和关闭的统一入口；服务端主动流号 1/5/9… 的分配也归属 Raw binding。代码扫描确认客户端业务路径不再直接调用 `QUICConnection.fromRaw`，剩余调用只位于 binding 本身和明确排除的 Gateway peer link。
- M0–M7：双段仍协商 `lyune/2`；ping、单帧、请求 FIN 前逐帧响应和同连接 32 并发均通过。修复后单独重跑 M7：250 ms 慢 Reactor 的单请求在 255 ms 完整返回；8 槽负对照仍为 8 个完整成功、24 个在 254 ms 明确 `backend connection failed`；压力后请求 257 ms 恢复，延迟读取 3,000 ms 时在 3,001 ms 得到完整帧。
- M8 首次结果：FAIL，并暴露原实现已有的流/连接故障分类错误。静默 sibling 在 60 秒被周期回收后，client-agent 仍按负对照计划于 75 秒发送迟到 DATA；Gateway 又尝试给已经 discard 的后端流补 FIN。picoquic 正确返回单流 `SendFailed`，但 DirectTransport 把它错误放大为共享后端连接故障，导致同连接上每 30 秒活跃的 120 秒长流在约 90 秒被误杀。
- M8 修复与复验：过期 route 的迟到 DATA 现在只清理本地 inbound 状态，不再二次结束已经 discard 的后端流；已有流上的 `SendFailed/Closed` 视为 exchange-local，只有明确的 `ConnectionFailed` 才使共享连接失效。复验中活跃流在 `0/30,001/60,002/90,003/120,004 ms` 发出，响应在 `10/30,004/60,015/90,016/120,011 ms` 全部返回；静默 sibling 在 `60,013 ms` 明确得到 `backend response timeout`，75 秒迟到 DATA 没有影响活跃流或其他后端连接。
- M9–M15：错误密码 HTTP 401；两名真实用户 `raw_gate_alice/raw_gate_bob` 获得不同 `dest_id=10/11`。Bob 入群前历史授权失败，凭邀请码入群后，双方消息 33/34 经 Gateway 主动推送到目标 `[10,11]` 且 SQLite 历史一致。同用户双连接 presence 为 2，关闭一条后为 1；违规回写 server-initiated 流只关闭 Alice，Bob 后续 ping 0 ms；单向流被拒后合法 bidi 仍为 0 ms。required/none、RESET、STOP、typing、查询和推送混合负载均通过。
- M14/M16：Gateway 重启前后 Bob 的 16 字节 token 分别为 `81FEAF8753503D950001000000080002` 与 `FBC22EE63209B6BB0001000000000001`，incarnation 不同。两轮 Reactor 停止都使下一请求 0 ms 明确 `backend unavailable`，重启后分别在 10/11 ms 成功；强制终止 Gateway 时请求在 5,001 ms deadline 失败，重启、显式重连后 5 ms 成功，无假成功。
- M17：修复后连续 10 批真实混合负载全部通过；每批 4 用户、8 条持久消息、32 typing、8 查询，并同时完成 required 16/16、none 16/16、RESET 8/8、STOP 8/8 和取消后 ping。SQLite 精确增加 40 用户、10 群、40 成员、80 消息、40 session/presence；Gateway 空闲时 Exchange/inflight/recv slot/pending failure 全部归零，FD 维持稳定。
- 静态门禁：`zig fmt --check build.zig src`、259 pass/1 skip 的 Zig 测试、ReleaseSafe、Reactor/client-agent Go 测试、React production build 和两个仓库 `git diff --check` 全部通过。
- 结果：TransportSession Raw-only M0–M18 PASS。该结构基线允许开始 WSS 阶段，但不等于 WSS 已实现，也不允许跳过 WSS 自身的浏览器直连、QUIC↔WSS 混合用户、TCP 回退、慢消费者和断线恢复矩阵；当前不创建 tag 或 release。

### 2026-08-30 / macos-wss-initial-001 / WSS 第一轮混合门禁

- 实现范围：新增 libxev TCP listener、当时的 BoringSSL TLS BIO driver（现已迁移到 OpenSSL）、严格 HTTP Upgrade/Origin/Host-SNI、RFC 6455 parser、固定 20 字节逻辑流 envelope、单会话定容输出队列和 `WssSession` vtable；Worker 的认证、Exchange、路由、push、lifecycle 和 Reactor 路径没有复制分叉。默认配置继续关闭 WSS，`validation-im-macos.json` 才显式监听 `127.0.0.1:8444/TCP`。
- 协议边界：有效 Origin 的 Upgrade 返回 HTTP 101 和 `Sec-WebSocket-Protocol: lyune.v2`；缺失 Origin 的原生 WebSocket 被拒绝；重复 Host/version、错误版本、header folding、非法 masking/长度、分片控制帧、错误 envelope 和 close code 均有纯字节测试。新的开发证书沿用现有私钥并补 `DNS:localhost`、`IP:127.0.0.1` SAN，Gateway 实际下发 TLS 1.3 证书已核验；它仍是自签名证书，浏览器必须由用户显式信任。
- 真实登录：无第三方依赖的 Node TLS/WebSocket 客户端经 WSS 使用真实用户 `m15_8decc2797a_01` 登录成功，得到 `dest_id=2`、TTL 3600 秒并读取 1 个 SQLite 群。React 页面已默认选择浏览器直连 `wss://localhost:8444/lyune/v2` 并完成生产构建；实际浏览器登录仍保留为用户手工信任开发证书后的门禁，自动化不得绕过证书安全页。
- 混合 IM：最终验证程序创建两个一次性 WSS 用户 `wss_a_b66c974373`/`wss_b_b66c974373`（`dest_id=60/61`）与 Raw QUIC 用户 `raw_b66c974373`（`dest_id=62`）。WSS A 创建真实 SQLite group 16；WSS B 和 Raw 入群前读取历史均被拒，凭邀请码入群后，三个方向消息 123/124/125 都持久化并分别以 `.peer` 主动流送达三个目标，日志三次均为 `targets=3 delivered=3`；WSS 重读历史同时找到三条消息。typing 使用 `response_mode=none` 得到空 FIN。
- 负门禁：真实 TLS/WebSocket 连接分别尝试复用 client logical stream 0、伪造尚未由 Gateway 创建的 server stream 1、发送未 masked client frame；三者都只关闭自己的会话并收到 close code 1002，随后健康 WSS 登录仍成功。WSS 对首次 OPEN 使用单调 high-water，永久补齐 QUIC 原生的 stream id 不可复用保证；Gateway 主动 stream 也只允许按 1/5/9… 创建。
- 容量与资源回收：修复 macOS/kqueue 下把需要 thread pool 的异步 `xev.TCP.close` 错当成已完成所造成的 accepted FD 残留；现在只在 read/write completion 均不活跃后同步关闭并由 listener 周期泵回收。12 路并发登录退出和 64 条同时完成 TLS+Upgrade 均成功；配置上限为 64 时第 65 条被明确拒绝，全部关闭后 `lsof` 只显示 `8444` listener FD，Worker 指标回到 clients/exchanges/inflight/receive-slots 全零。
- 诊断修复：Raw QUIC 的 `getConnectionIdBytes` 曾返回指向局部 CID 副本的悬空切片，使 close 日志打印栈垃圾；改为在日志调用域内持有按值 CID 后，真实 Raw 会话关闭稳定输出 `4c590100010075592ae06c4c`。
- 静态门禁：`zig build test --summary all` 为 282 pass/1 skip（283 total）；ReleaseSafe、React production build、Node 语法检查和 WSS/Raw 混合真实进程验证通过。
- 结果：WSS 实现与第一轮混合 IM PASS，但不是完整 WSS M0–M18。慢消费者/队列打满、畸形网络输入、断线游标补偿、WSS↔WSS、进程故障矩阵、多 Worker TCP reuseport 和混合 soak 仍需执行；这些完成前不冻结新的 Mac 基线、不进入远程 Linux、不创建 tag/release。

### 2026-08-30 / macos-wss-resilience-002 / WSS 增量门禁

- 协议路径：`validation/wss-protocol.mjs` 在一条真实 WSS 上完成 Gateway ping、单帧 echo、OPEN+DATA+DATA 三帧 streaming echo、同连接 32 并发、required/none 和 RESET/STOP。三段响应的首段在 12 ms 返回且早于请求 FIN；两个取消场景之后的新 ping 均成功，未扩大为连接故障。
- 网络负例：`validation/wss-negative.mjs` 扩展为 14 类实际网络拒绝，包括 stream reuse、未来 server stream、未 masked、RSV、非 canonical length、分片控制帧、超大 frame、错误 envelope version、Origin、Host/SNI、path、subprotocol、WebSocket version 与超大 HTTP head；协议违规均为 1002 或 Upgrade 前 TCP 拒绝，只影响本会话。合法 binary fragments 中插入 ping 可重组，全部负例后真实认证仍成功。
- 断线与慢端：接收者离线期间消息 1346 已先写 SQLite，重连历史补齐后消息 1347 实时推送恢复。真实暂停 TCP reader 后连续写入 1200 条约 1900 字节消息，慢会话在独立输出边界关闭；健康发送者随后请求成功并收到消息 2548 的 push，Gateway 只剩 listener FD。
- lifecycle 与长流：同账号两条 WSS 的 presence 为 `2 → 1 → 跨 16 秒续租仍为 1 → 0`。120,007 ms 活跃流在 `11/30,014/60,011/90,009/120,005 ms` 收到五段响应；静默 sibling 在 60,012 ms 得到 `backend response timeout`，75 秒迟到 DATA 被隔离，之后同连接 ping 成功。
- 双 Worker：`./run-im-demo.sh --workers 2` 启动两套 Raw UDP listener、WSS TCP listener、事件循环和每 Worker 4 条后端连接。首次三用户混合测试暴露旧 `.peer` 路径把 HRW 首选 Worker 当成实际连接所有者：三条会话都由 reuseport 放在 worker 1，但一个目标被错误转投 worker 0，日志为 `targets=3 delivered=2 routed=1` 并最终 push timeout。
- 修复：HRW 继续只决定跨节点 home；目标节点内无论 WSS/Raw 都对其他 Worker 各交接一次，并在发起 Worker 无条件查本地索引。一次性 `.peer`、peer 入站和流式 OPEN 共用这一规则，位图 `RouteSet` 保证每个 Worker 每帧最多一份。新增单测专门钉住“HRW 首选为当前 Worker 时仍必须探测其他 Worker”。修复后连续五轮两个 WSS + 一个 Raw 群聊全部通过，四次 push/轮均为 `targets=3 delivered=3 routed=1 unreachable=0`；断线、负例、慢消费者和 64/65 容量随后在双 Worker 配置复跑通过。
- 静态门禁：新增回归后 `zig build test --summary all` 为 283 pass/1 skip（284 total）；代码格式检查通过。完整 ReleaseSafe、Go、React 与文档一致性在本轮最终收口时统一复跑。
- 结果：WSS 的 M2–M5、M7–M13 主要传输语义和多 Worker 增量风险已关闭；仍需反复 Gateway/Reactor/agent 故障恢复、混合 soak/资源趋势、M18 新数据库总复跑，以及用户手工信任开发证书后的真实浏览器双标签页。此前不进入远程 Linux、不创建 tag/release。

### 2026-08-30 / macos-wss-m18-final-003 / WSS M14–M18 与自动化总复跑

- 故障矩阵：`validation/wss-fault-recovery.mjs` 使用独立临时 SQLite 与自管 Reactor/Gateway 进程。连续 3 次停止 Reactor 后，现有 WSS 的下一请求均明确失败，停止到失败为 `3/5/5 ms`；同一 WSS 会话在 Reactor 重启后分别于 `236/245/249 ms` 恢复。随后连续 2 次 `SIGKILL` Gateway，客户端均观察到传输关闭，新 Gateway 启动、WSS 重连、同用户登录和 SQLite 查询分别在 `125/123 ms` 内完成。
- 身份隔离：初始进程和两次 Gateway 重启共观察到 3 个不同的 128 位 `conn_token` incarnation；旧连接身份没有命中新进程会话。失败语义仍是“明确失败、调用方重试”，不承诺在途请求透明重放。
- 干净综合轮：`./run-im-demo.sh --reset --no-open --workers 2` 从新 SQLite 启动。协议、14 类负例、20 轮 WSS↔WSS↔Raw 群聊、断线补偿、presence、64/65 容量、1200 条大消息慢消费者和 120 秒长流全部通过。长流五段响应为 `11/30015/60007/90012/120010 ms`；静默 sibling 在 `60019 ms` 结束，75 秒迟到 DATA 被隔离，后续 ping 正常。慢端退出后 Gateway 只保留两个 reuseport listener FD；两条预期 `StreamWriteFailed` 与慢会话关闭时间一致，健康会话继续收发。
- 独立资源轮：再次清空数据库，以固定的 2 WSS + 1 Raw 三用户群聊连续运行 30 批，精确得到 90 用户、30 群、90 成员、90 条消息。Gateway RSS 在 baseline/10/20/30 批为 `19600/22000/22448/22464 KiB`，Reactor 为 `22160/188672/188832/188880 KiB`，第 10 批后进入平台区；agent 为 `11744/18032/19232/19552 KiB`。三者 FD 始终为 `15/15/9`，Gateway/Reactor 严格 error/fatal/panic 计数为 0。这是受控 M17 趋势，不是生产容量或无限时长稳定性宣称。
- 静态门禁：`zig fmt --check build.zig src`、283 pass/1 skip（284 total）的 Zig 测试、ReleaseSafe 9/9、Reactor/client-agent Go 测试、React production build、全部 Node 脚本语法检查和 `git diff --check` 通过。
- 结果：WSS/混合 binding 自动化 M0–M18 PASS。阶段一仍未最终关闭，因为浏览器证书安全页不能由自动化绕过；用户手工信任本地开发证书后，还需在两个真实标签页完成注册、建群/邀请码、双向实时消息、错误密码和历史重读。该人工门禁通过前不进入远程 Linux、不创建 tag/release。

### 2026-08-30 / macos-session-boundary-refactor-004 / 架构重构回归

- 结构：客户端会话契约提升到顶层 `session/`，WSS Listener 与 Worker 改经
  `Handler`/`Acceptor` 装配；`TransportSession` 改为类型擦除 vtable，Raw QUIC adapter
  归入 `quic/session.zig`。Worker 不再 import WSS，WSS 不再经 session 间接依赖 picoquic。
- 资源修复：运行期 DirectTransport 创建后若注册失败，会回滚最后一个工厂槽位，避免
  后续重试耗尽定容 route capacity；工厂测试覆盖回滚后同一地址可安全复用。
- 静态门禁：`zig fmt --check build.zig src`、284 pass/1 skip（285 total）、ReleaseSafe
  9/9 与 `git diff --check` 通过。
- 真实进程：`./run-im-demo.sh --reset --no-open --workers 2` 启动全新 SQLite、Reactor、
  双 Worker Gateway、client-agent 与 Web；`node validation/wss-mixed-im.mjs` 创建两个 WSS
  用户和一个 Raw QUIC 用户，共同加入 group 1，三方向消息 1/2/3 均持久化并推送到三人，
  `response_mode=none` 返回空 FIN，历史一致。结果 PASS。
- 结论：本次依赖倒置与类型擦除没有改变 Raw/WSS 可观察协议语义；它是结构回归，不替代
  已完成的 M0–M18，也不关闭仍需用户手工完成的真实浏览器双标签页门禁。

### 2026-08-31 / macos-browser-manual-005 / Raw QUIC↔WSS 人工体验

- 环境：用户在 macOS 钥匙串中导入并信任项目开发证书，使用真实 Web UI、Gateway、Reactor 和 SQLite 数据库；Raw 用户为 `raw_deea39849a`，WSS 用户为 `wss_a_deea39849a`。
- 实际：Raw 用户先发送消息；WSS 用户登录后能看到该消息。随后 WSS 用户分别向 `dest_id=3` 和 `dest_id=2` 发送两条消息，Raw 用户均能看到；网关日志显示 Raw/WSS 会话分别认证成功，并出现 `targets=3 delivered=2` 的在线推送记录。SQLite 中对应持久消息连续写入。
- 后续人工确认（2026-09-01）：Raw 与 WSS 双方同时在线时，Raw 用户又发送了新消息，WSS 浏览器页面无需刷新或重新读取历史即可实时看到。至此 Raw→WSS 与 WSS→Raw 两个方向都由真实页面操作确认。
- 能证明：真实证书与浏览器 WSS 握手成功；两种 transport binding 汇入同一用户认证、群路由、SQLite 历史和消息投递路径；Raw↔WSS 双向同时在线实时投递成功。
- 尚未逐项记录：错误密码、注册、建群和邀请码入群的完整 UI 操作清单；这些不影响“双向实时互通已通过”的结论。
- 结果：TRANSPORT PASS / UI CHECKLIST PARTIAL。多传输双向实时链路已由真实用户确认；当前按项目决定暂停继续扩展测试，先进入源码审计。

## 7. 与 CI、发布和后续演进的关系

CI 不是当前阻断项。当前优先完成源码逐行审计和文档/实现对齐；现有本机脚本与自动化证据已经足够支持审计期间的回归。最小 CI 能固定格式化、单元测试和干净构建，但不能替代真实浏览器、Linux 内核路径或故障验证。

源码审计完成、下一阶段明确后再决定是否引入最小 CI，并逐步接入成本可控的冒烟场景。高成本的 Linux cBPF、netem 和 soak 应使用独立流水线或手工验证窗口，不进入每次提交。任何阶段都不自动发布版本。

## 按 realm 认证与 IM 回归

2026-12-06 在 Apple Silicon Mac、Zig 0.16.0 上使用真实网关、Go Reactor 和独立的临时 SQLite 数据库。重跑 SDK 和多域用例可在仓库根目录执行 `./validation/run-client-sdk-im.sh`。设置 `ELECTRON_BIN` 可在 Electron 主进程重复单域 IM 验收。

| 场景 | 观测结果 |
| --- | --- |
| 独立认证 | realm 7 在 `(1,1)` 使用 required，realm 65535 在 `(9,17)` 使用 optional。两个 Reactor 分别注册同名用户，各自密码成功、交换密码失败。直接查询两个 SQLite 库，session 中的 realm 分别为 7 和 65535。 |
| 准入与热加载 | required 在认证前拒绝 echo，optional 允许 echo，disabled 允许 echo 且显式登录失败。热加载新增 realm 和 SNI 别名后可登录。未知 SNI 被拒。尝试更改已有 realm 策略后，老连接继续工作，新连接仍受原准入策略约束。 |
| Zig 回归 | 启动独立 Go Reactor 作为外部集成测试后端，开启 `-Denable-integration-tests=true`，Debug 与 ReleaseSafe 各 311/311 通过。React 的 TypeScript 检查和 Vite 生产构建通过。 |
| SDK 双向群聊 | Node 和 Electron 分别注册 Raw QUIC 与 WSS 用户，建群、入群、双向实时推送及持久化历史一致。错误密码和不受信任的网关证书被拒，UDP 握手超时后回退 WSS。 |
| React 页面 | 一键脚本以两个 Worker 启动。两个独立 Chromium 渲染窗口通过页面注册、建群、输入邀请码，分别选择 Raw QUIC（本地 agent）和浏览器直连 WSS。两条消息均在对方页面实时显示。 |
| 混合负载 | 双 Worker，8 个真实用户，32 条持久消息、64 次 typing、32 次查询。SQLite 历史核对了全部 32 条消息。 |
| IM 回归 | 三用户混合群聊、离线后从 SQLite 补历史及恢复实时推送、同账号双连接在线计数 2 → 1 → 续租 → 0 均通过。另用独立进程重复停止/恢复 Reactor 三次、重启 Gateway 两次，恢复登录成功。 |

本次一键脚本使用 `LYUNE_IM_RUN_DIR` 和 `LYUNE_IM_DATABASE` 指向独立路径；日常演示库保留。混合负载命令为 `go -C validation/client-agent run ./cmd/im-mixed-load`。重跑页面和现有 IM 门禁时，先执行 `./run-im-demo.sh --workers 2 --no-open`，再在另一终端运行 `node validation/wss-mixed-im.mjs`、`node validation/wss-reconnect-im.mjs` 和 `node validation/wss-presence.mjs`。故障恢复脚本需要先停止演示环境以释放端口。

## Go SDK 和仓库内 Reactor 的 Mac 复验（2026-12-06）

本次使用独立的临时数据库。运行入口、应用处理器的职责和模块依赖见 [Go SDK 与 Reactor](go_sdk.md)。

| 检查 | 本次结果 |
| --- | --- |
| Go 模块 | 关闭 Go workspace 后，SDK、Reactor、client-agent、IM 示例均独立构建。Reactor 的包依赖不包含 SQLite。 |
| 用户认证与 realm | 连续两次冷启动中，Node 和 Electron 主进程均通过认证、拒绝错误密码、Raw/WSS 双向群聊。验收脚本先用未注册账号探测认证路由就绪，再执行注册。realm 7 和 65535 的独立数据库允许同名账号使用不同密码，跨域密码被拒，realm 8 的禁用认证策略通过。 |
| 双 Worker IM | 两个 WSS 用户和一个 Raw 用户实时互推，三条消息均可从历史取回。断线重连补回消息后，实时推送恢复。在线连接数从 2 降到 1，跨过 16 秒续租后最终归零。 |
| 负载与进程恢复 | 8 用户共发送 32 条持久消息、64 条 typing、32 次查询，每个用户收到全部消息和 typing 推送。通过 3 次 Reactor 停止再启动和 2 次 Gateway 重启。 |
| 流收尾 | 真实 Zig 网关下 Raw 与 WSS 均通过后端提前响应 FIN 后继续读取上传，以及单独停止上传。`TestBackendReleasesCompletedUploads` 在同一连接连续完成 120 次请求，覆盖应用 EOF 与传输 FIN 分开到达时的流名额回收。 |

从项目根目录复现带竞态检测的 Go 和半关闭集成测试，先构建网关再执行以下命令。真实多 realm 和原生客户端验收使用 `validation/run-client-sdk-im.sh`，设置 `ELECTRON_BIN` 可同时复验 Electron 主进程。

```sh
zig build -Doptimize=ReleaseSafe
LYUNE_GATEWAY_BIN="$PWD/zig-out/bin/lyune_gateway" go -C validation test -race -count=1 -tags=integration ./sdk/... ./reactor/... ./reactor/examples/im-sqlite/... ./client-agent/...
```


## 组件化重构回归

2026-12-19 在 Apple Silicon Mac 上使用 Zig 0.16.0、Go 1.27.4、Node 24.22.3 和 Electron 41.1.1 复核。以下命令均在网关根目录执行，子模块已经初始化。本轮保留既有协议版本、认证配置和 SQLite 表结构。

### 可重复执行的命令

```bash
node validation/check-architecture.mjs
./validation/run-core-tests.sh
./validation/run-core-tests.sh ReleaseSafe

npm --prefix validation/web-client ci
npm --prefix validation/web-client run build
export ELECTRON_BIN="$HOME/work/liky/node_modules/electron/dist/Electron.app/Contents/MacOS/Electron"
./validation/run-client-sdk-im.sh
./validation/run-im-regression.sh --full
```

- [核心回归](../validation/run-core-tests.sh) 在本机临时端口启动 Go Reactor，使用一次性 SQLite。脚本将 `LYUNE_REACTOR_TEST_PORT` 传给 Zig 外部测试。手动执行 `zig build test -Denable-integration-tests=true` 时，若未指定该变量，需要有支持 echo 的 Reactor 监听 `127.0.0.1:8443`。常规 `zig build test` 跳过这一项。
- [原生 SDK 验收](../validation/run-client-sdk-im.sh) 自行生成证书并启动两份独立后端。`ELECTRON_BIN` 按本机安装位置调整，未设置时只运行 Node 路径。
- [IM 回归](../validation/run-im-regression.sh) 使用临时运行目录和数据库，复用演示配置的端口。先停止占用这些端口的演示实例。设置 `ELECTRON_BIN` 且浏览器信任本地开发证书时，会在两个独立渲染窗口中操作 React 界面。未设置时跳过页面验证。普通模式覆盖一、双 Worker 和混合消息，`--full` 追加容量、慢消费者、120 秒长流与进程故障恢复。成功时脚本清理临时文件，失败时打印保留路径。
- 已安装前端依赖时可直接构建。首次安装按仓库锁文件使用 `npm ci`。核心、原生和 IM 脚本应依次执行，避免同时更新 `zig-out`。

### 结果与边界

| 检查 | 观察结果 |
| --- | --- |
| 组件关系 | 检查 135 个 Zig 文件、5 个 Go 包。临时副本中的跨组件内部引用、导入环、数据面直接导入 QUIC 和协议包导入 quic-go 均被检出 |
| 端口与交接 | 客户端 UDP、节点 UDP 和 WSS TCP 各自复用端口。验证非阻塞和 close-on-exec 标志、两个 Worker 分别接管套接字、节点端口冲突时部分回滚、启动取消后全部回收 |
| Zig 与真实 Reactor | Debug 和 ReleaseSafe 分别 350/350 通过，均包含外部 Reactor 的完整 OPEN、响应和 FIN，以及真实 picoquic 下 STOP 与响应并存的用例 |
| Go 与网关 | 两轮 `go vet` 与启用集成标签的 `go test -race` 通过，覆盖 Raw 与 WSS 的后端半关闭。关闭工作区后，SDK、agent、Reactor、IM 示例各自以 `-mod=readonly` 运行 vet 和竞态测试也通过 |
| 公开接口 | 对比重构前基线 `7aafaf1` 的 Go 编译器导出信息，protocol、client、backend、reactor 的公开类型、字段、方法、函数及常量相同。C ABI v1 的头文件未改，动态库保留 10 个 `lyune_client_*` 符号。另用一次性 C11 和 C++17 程序直接链接产物，各验证 256 次回复与 256 次取消，涵盖迟到字节、事件借用与销毁 |
| Linux 交叉构建 | 在 Mac 上按 [README](../README.md#构建与测试) 交叉编译 `x86_64-linux-musl` ReleaseSafe，12/12 步通过。网关为静态链接的 x86-64 ELF，客户端共享库的 10 个导出函数与 C 头文件匹配，C11 宿主交叉链接成功。未在 Linux 上运行 |
| 原生客户端和多 realm | Node 与 Electron 各自完成 Raw/WSS 注册与双向推送、密码错误、证书错误和 UDP 不可达回退。realm 7、65535、8 分别验证路由与策略，独立账号库、跨域密码拒绝、未登记 SNI、增量添加和拒绝变更后的策略均符合预期 |
| 前端与浏览器 | 38 项 Node 测试通过，TypeScript 和 Vite 生产构建通过。两个 Chromium 渲染窗口完成注册、建群与入群、双向实时显示、刷新、错误密码拒绝、历史和恢复推送 |
| WSS 与混合负载 | 单 Worker 接纳 64 条连接并拒绝第 65 条。32 条并发逻辑流、错误帧、取消与重连均通过。慢消费者测试保存 1,200 条消息，健康用户仍可请求和接收推送。双 Worker 的 8 个用户各收到 32 条消息和 64 次 typing |
| 独立超时与恢复 | 活跃流在第 9、30,010、60,016、90,017、120,005 ms 收到 5 帧。同连接的静默流在 60,016 ms 明确超时，迟到数据被隔离，后续 ping 成功。3 次 Reactor 故障均明确返回 `backend unavailable`，恢复耗时 247、260、261 ms。2 次网关重启后重新登录耗时 133、104 ms，观察到 3 个不同进程代次 |
| 下游兼容 | 使用独立临时 `go.work` 并核对实际 SDK 路径。独立 lyune-reactor 和 converyn_orchestrator 通过本地竞态测试。converyn_desktop 与 converyn_runner 编译通过，未执行远程登录。四个下游模块的 `go.mod` 和 `go.sum` 保持原样 |

一次 Debug 联调在 `TestBackendHalfCloseSDK/RawQUIC/stop=true` 建连阶段出现超时。日志显示后端已就绪，网关当时未登记该客户端，尚未进入 STOP 或响应处理。保持原超时配置，单独重复 50 轮 Raw SDK 用例（100 项），再重复 25 轮所有半关闭用例（250 项），均未复现。完整 Debug 和 ReleaseSafe 联调也通过。保留为待观察项，根因未确认。

本轮没有重跑历史记录的全部 M0–M18 长时压力矩阵。上述计时来自本机回环环境，只用于复查行为。远程 Linux、跨主机集群、真实网络故障注入和生产容量仍待验证。

## 2026-12-20 QUIC 调度与 OpenSSL 回归

在同一台 Apple Silicon Mac 上，以 `f64405b` 为修改前基线。Zig 0.16.0、Go 1.27.4、Node 24.22.3、Electron 41.1.1。单独运行性能测试，功能回归期间允许并行构建。负载定义、逐项判据、对照方法、未通过的样本和测量范围见[游戏与群聊回归](game_regression.md)，修复位置见[审计记录](code_audit.md)。

```bash
./validation/run-core-tests.sh Debug
./validation/run-core-tests.sh ReleaseSafe
./validation/run-client-sdk-im.sh
./validation/run-im-regression.sh --full
./validation/run-game-regression.sh -test.count=3
./validation/run-game-regression.sh -test.run='^Test(Concurrent|MultiWorker)Admission$' -test.count=250
```

前四条命令沿用上节的工具、端口和 `ELECTRON_BIN` 设置。游戏测试独立启动网关和 Go 后端，不读取演示数据库。两套 IM 验收都启用了 Electron。

| 验收项 | 本次结果 |
| --- | --- |
| 构建与核心行为 | 架构检查覆盖 138 个 Zig 文件和 5 个 Go 包。Debug、ReleaseSafe 各 362/362 通过，含外部 Reactor、UDP 批次与背压、kqueue 即时就绪、节点间 mTLS、后端空闲与重连。Go vet 和集成竞态测试通过。另以 4 人、120 帧和独立采样验证游戏工具的竞态检测。 |
| 认证和原生客户端 | Node 和 Electron 均通过两种传输的注册、登录失败、证书拒绝、UDP 不可达回退和双向推送。多 realm 认证、增量配置和隔离通过。 |
| 真实 IM | 38 项前端测试通过。两个 Chromium 渲染窗口完成注册、建群、入群、双向推送、重载、错误密码拒绝、历史和恢复推送。慢消费者场景保存 1,200 条消息，64/65 容量边界、120 秒长流与同连接静默流、三次 Reactor 故障和两次网关重启恢复通过。 |
| 混合群聊 | 包含 HTTP 桥和三人推送的路径，默认维护周期。Raw → WSS 与 WSS → Raw 的 P50 在单 Worker 下为 1.370、0.865 ms，双 Worker 下为 1.957、1.210 ms，各测 100 条。四组 P99 为 4.920–6.411 ms。此前并行编译时四组 P50 为 3.364–5.415 ms，均通过 8 ms 门槛。独立双人组从 SDK 计时，见[单独对照](game_regression.md#真实-im-的独立对照)。 |
| 游戏 DATAGRAM | 三轮 20 人、60 Hz，同帧与错开共计 1,368,000 次投递，缺失、重复、乱序均为 0。超过一帧 2,072 次，每组超期率为 0.008–0.333%。将维护周期设为 250 ms，回显 P95 最高 1.138 ms。另见[控制 TLS 变量的两次对照](game_regression.md#两种-tls-的单独对照)。 |
| 冷启动 | 单 Worker 与四 Worker 各启动 250 个新网关进程，每轮 20 人。10,000 次握手、认证、频道绑定、离线事件核对全部通过，未报 libxev 提交队列异常。 |
| 构建目标和 ABI | Mac arm64 本机运行。交叉构建 `x86_64-macos.13.0`、`x86_64-linux-musl` 和 `aarch64-linux-musl` 的网关与客户端 SDK。两个 Linux 网关均为静态 ELF。四个目标的客户端动态库均只导出头文件规定的 10 个函数，均无动态 TLS 依赖。 |

上节的一次握手超时没有保留双方端口，无法追溯当时的具体原因。本次独立重现了 Mac 双栈临时端口冲突，修复了拨号套接字及事件重注册，并用不重拨的并发入场验证。对早期记录中休眠导致连接过期的边界，新增了 [AUDIT-008](code_audit.md#2026-12-20-连接寿命和节点间投递) 回归。

本次没有重跑全部历史 M0–M18，也没有在 Intel Mac 或远程 Linux 上运行网关。交叉构建结果只能确认编译、链接与导出边界。

## Core NATS 后端回归

2026-12-21，Apple Silicon Mac，Zig 0.16.0、Go 1.27.4、nats.c 3.15.0、nats-server 2.15.4。基线为 `3675af6`。协议与配置示例见 [Core NATS 后端传输](nats_transport.md)。验证使用独立临时目录和 SQLite 文件。双窗口验收沿用上节的 `ELECTRON_BIN`。需要先停止占用 IM 固定端口的演示进程。

```bash
./validation/run-core-tests.sh Debug
./validation/run-core-tests.sh ReleaseSafe
./validation/run-nats-regression.sh -count=10
./validation/run-client-sdk-im.sh
./validation/run-im-regression.sh --full
./validation/run-im-regression.sh --nats --full
./validation/run-game-regression.sh
```

| 场景 | 在 Mac 上观察到的结果 |
|---|---|
| 架构与构建 | 145 个 Zig 文件和 6 个 Go 包边界检查通过。Debug 与 ReleaseSafe 各通过 370/370 项 Zig 测试。禁用 `go.work` 后，SDK、Reactor、SQLite IM 示例和 client-agent 均通过只读模式竞态测试、`go vet` 和 `go mod tidy -diff`。 |
| 原生客户端与平台 | Node 和 Electron 的双向推送、错误密码、证书拒绝、UDP 不通时的回退和多 realm 认证通过。交叉构建 Intel Mac、Linux x86_64 musl 和 Linux ARM64 musl。两个 Linux 网关均为静态 ELF，四个目标的客户端动态库各导出 10 个头文件函数，均无动态 TLS 依赖。 |
| 真实 NATS | 随机回环端口、临时双向 TLS 证书，第一个代理出示由同一 CA 签发但地址不匹配的证书，网关拒绝它并切换到第二个地址。两个 Go 副本使用同一队列组。Debug 与 ReleaseSafe 各跑十轮双向 TLS 和十轮双向 TLS 加用户 JWT，共 40 轮带竞态检测的回归通过。 |
| 代理凭据与权限 | 代理在 JWT 模式下拒绝只有有效客户端证书的连接。网关凭据允许向业务路由发布，但订阅同一请求主题会收到权限拒绝。副本凭据可接收请求并向网关回程发布，重连后仍能完成握手和收发。 |
| 路由与身份 | realm 7 和 8 的认证服务使用不同 route_key，两边都授予 dest_id 101。跨域凭据被拒，独立流式推送只到达目标域。连接令牌入组后组播成功，未命中的用户和组分别出现在报告中。关闭客户端与网关后收到对应的离线事件。 |
| 上传与响应 | 24 个并发上传各接 8 个 DATA，返回内容和顺序正确。65,535 字节的业务正文无截断。覆盖响应先结束、STOP、单向上传、部分响应后重置和取消。应用 EOF 前的传输 FIN 被服务识别为截断。 |
| 故障与容量 | 占满 32 个在途名额时第 33 个收到明确错误，释放后 32 个全部完成。服务端另用单个处理器和单帧缓存验证并发超限与上传队列溢出，独立路由正常且受限路由可重新接单。同一客户端的 Direct 请求始终可用。无人订阅、非法绑定、首帧 DATA、错投推送、拼接双帧均被拒绝，后续请求正常。 |
| 网关接收超限 | [接收回归](../validation/sdk/backend/nats/failures_test.go) 将上限调至 256 字节，服务返回 2 KiB 的合法响应。Debug 与 ReleaseSafe 各跑十轮，每轮连续触发四次。80 次请求均明确失败，同一客户端仍可使用 Direct，每次 NATS 重建订阅后都能收到正常响应。 |
| 恢复 | SIGHUP 新增路由复用原代理连接。停止代理时，进行中的写操作失败，处理器收到取消。代理重启后两域恢复，写操作只执行一次。此处验证的是网关不重放，业务仍须处理结果不确定的情况。 |
| 真实 IM | 38 项前端测试通过。两个 Chromium 渲染窗口完成注册、入群、双向推送、重载、错误密码拒绝、历史和恢复推送。WSS 接入 64 条连接并拒绝第 65 条。32 条并发流、14 个负例、慢消费者下持久化 1,200 条消息及健康流回声通过。 |
| 长流和在线状态 | 活跃流在 120 秒内收到 5 帧，同连接的静默流约 60 秒取消，迟到帧没有影响新请求。另一用户的在线设备数依次为 2、1，16 秒后续租，再降至 0。8 个用户各收到 32 条消息和 64 个输入状态推送。 |
| 进程恢复 | 在同一 WSS 会话上，Direct、NATS 各经历三次 Reactor 停机恢复。各自强制停止并重启两次网关，重登后均观察到三个不同的连接令牌。NATS 另做两次代理中断。停机期间的群聊写入分别在 0、1 ms 内明确失败，恢复后首次成功发送、推送并读回历史分别用时 1,025、1,022 ms。两条失败的消息都没有进入历史。 |
| Direct 游戏回归 | 两轮 20 人、60 Hz，同帧和错开各预期 228,000 次投递，合计 912,000 次。缺失、乱序、重复均为零。两轮同帧迟到 81、751 次，错开迟到 2、555 次。维护周期设为 250 ms 时，回显 P95 为 0.288、0.433 ms。 |

### 同机混合群聊延迟

[混合群聊探针](../validation/wss-mixed-im.mjs) 在真实网关、Go 服务、SQLite 上测量。每次发送都等到业务响应、两条 WSS 推送和一条经 HTTP 桥取得的 Raw 推送完成，核对四处的消息 ID。每组每方向 100 条。顺序跑完两种后端后，单次完整回归得到以下结果，单位为 ms。

| 后端 | Worker | Raw → WSS P50 | P95 | P99 | WSS → Raw P50 | P95 | P99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Direct | 1 | 1.870 | 4.573 | 12.668 | 1.106 | 3.199 | 3.765 |
| Direct | 2 | 1.817 | 3.521 | 4.602 | 1.205 | 2.926 | 3.380 |
| NATS | 1 | 2.110 | 4.843 | 5.476 | 1.504 | 3.105 | 4.931 |
| NATS | 2 | 2.322 | 5.432 | 6.128 | 2.416 | 8.168 | 72.943 |

为复核 72.943 ms 的 P99，每个后端用两个 Worker 和独立临时数据库各追加五轮 `node validation/wss-mixed-im.mjs --latency`。使用临时探针记录等待四个结果各自完成的时间。将每方向的 500 个端到端样本合并排序后取分位数，单位为 ms。

| 后端 | 方向 | P50 | P95 | P99 | 最大值 |
|---|---|---:|---:|---:|---:|
| Direct | Raw → WSS | 2.045 | 5.028 | 6.944 | 30.355 |
| Direct | WSS → Raw | 1.472 | 3.399 | 4.593 | 7.801 |
| NATS | Raw → WSS | 2.006 | 4.545 | 6.003 | 11.998 |
| NATS | WSS → Raw | 1.491 | 3.690 | 4.729 | 7.351 |

复测未重现 72.943 ms 的尖峰，首次测量没有保留逐环节时间，原因未定。这些数据包含本机调度、数据库和客户端桥接成本，不能直接推算代理自身的耗时或生产环境的尾延迟。

### 回归中发现的问题和边界

在双向 TLS 上增加用户 JWT 后，首次认证触发 nats.c 3.15.0 内置 `crypto.c` 的负数左移检查，Debug 与 ReleaseSafe 都会退出。保留构建检查，由 [OpenSSL 适配器](../src/backend/nats/credentials.c) 接管签名并清理临时数据。凭据文件解析、代理握手和重连仍由 nats.c 与网关的连接管理逻辑负责。[独立凭据测试](../validation/sdk/backend/nats/credentials_test.go) 每轮在临时目录生成有效期十分钟的用户凭据，服务端、网关使用不同的主题权限。

验证时发现服务端原定的 30 秒空闲时间刚好落在活跃流的发帧间隔上。Go 适配器的默认回收期调整为 90 秒，让网关先按 60 秒空闲期限取消。部分响应后的失败会重置流，不再追加第二个 OPEN。两种后端的完整验收共用 [IM 故障恢复脚本](../validation/wss-fault-recovery.mjs) 和 [配置生成器](../validation/im-config.mjs)。

一次与交叉编译重叠的 Raw → WSS 测量得到 P50 8.072 ms，未通过 8 ms 门槛。表中数据取自单独运行，保持同一门槛。首次并行构建 Debug 原生客户端时 Zig 编译进程收到一次 SIGBUS。单独重编及随后完整回归通过，未能确定该次编译器退出的原因。

修复凭据路径后，单独复跑 `./validation/run-im-regression.sh --nats --full`，使用本地明文代理和临时 SQLite。双 Worker 两个方向各 100 条样本，Raw → WSS 的 P50、P99 为 2.482、8.595 ms，WSS → Raw 为 1.554、4.586 ms。静默流在 60,009 ms 取消，活跃流在 120,004 ms 内收到 5 帧。两次代理停止期间的写入均在 1 ms 内明确失败，代理恢复后新消息完成发送、推送和历史读取分别耗时 1,015、1,022 ms。独立凭据测试使用双向 TLS 和 JWT，浏览器回归使用演示脚本的本机配置。

以上是单机验证。Core NATS 没有持久化和自动补发保证，跨主机网络分区、远程 Linux 运行及生产规模负载仍未验收。

## 2026-12-21 后端路由与 NATS 重构复核

以 `433a9e7` 为基线，在同一台 Apple Silicon Mac 上使用 Zig 0.16.0、Go 1.27.4、Node 24.22.3 和 nats-server 2.15.4。核心测试和联调入口见[上节命令](#core-nats-后端回归)。对外帧格式、协议版本、JSON 键和 Go SDK 公开 API 保持不变。内部 `BackendTransport` 已经绑定路由，调用时无需再次提供 RouteId。

| 检查 | 结果 |
| --- | --- |
| 组件边界 | 149 个 Zig 文件、6 个 Go 包通过。用临时文件分别验证架构检查会拒绝业务层直接包含 `nats.h` 和绕过客户端引用 `broker.zig`。 |
| 核心与 SDK | Debug、ReleaseSafe 各 375/375 项 Zig 测试通过，均包含外部 Reactor。Go 集成竞态检查通过。另设 `GOWORK=off`，四个模块各自通过 `go vet -mod=readonly` 和 `go test -mod=readonly -race`。 |
| 中继 | 两个构建模式各跑 10 轮真实代理回归。每轮都覆盖 mTLS 和 mTLS 加 JWT、混合路由、流亲和、无订阅者、过载、重载、取消和断线重连。 |
| 资源回收 | 一次失联清理 1,024 条请求与推送，每条句柄恰好收到一个终止事件。逐次分配失败、取消后的本地 FIN、过期回调与迟到回报见[审计记录](code_audit.md#2026-12-21-nats-请求准入与回收)。 |
| 原生客户端 | Node 加载本地插件，双向推送、错误密码、证书拒绝和 UDP 回退通过。realm 7、65535、8 的独立认证路由和数据库、跨域密码拒绝、未知 SNI、追加及拒绝热加载均通过。 |
| 游戏 DATAGRAM | 单独运行 20 人、60 Hz 房间。集中发送与错峰发送各核对 228,000 次投递。两组均无缺失、迟到、乱序或重复。 |
| 交叉构建 | 在 Mac 上交叉编译 `x86_64-macos.13.0`、`x86_64-linux-musl` 和 `aarch64-linux-musl`。两份 Linux 网关均为静态 ELF。含本机 arm64 在内的四套客户端库均只导出头文件声明的 10 个函数。未在远端 Linux 上运行。 |

本轮第一次并行构建时，ReleaseSafe 的 `zig test` 编译进程收到 SIGBUS。当次网关和客户端库编译成功。单独重编测试程序成功。重新启动外部 Reactor 后完整回归通过。最终另设空的 `ZIG_LOCAL_CACHE_DIR`，从 OpenSSL 和 picoquic 开始重新构建并运行全套 ReleaseSafe 核心测试，未复现 SIGBUS。尚未确认首次异常的根因。

### 最终 IM 复测

按顺序运行 NATS 和 Direct 的完整 IM 场景。原有 Electron 路径已不可用。此次在临时目录适配了 [React 页面验收脚本](../validation/web-client-im.cjs) 的窗口驱动，使用 Playwright 启动本机 Chrome 138 的两个隔离会话，沿用原有页面操作和断言。仓库内的脚本仍使用 `ELECTRON_BIN`。本轮没有验证 Electron 宿主。

两种后端均通过注册、同群双向实时推送、错误密码拒绝、重新登录、历史恢复、在线状态、慢消费者和长流测试。活跃流持续约 120 秒，完整收到 5 帧，静默流在约 60 秒独立取消。两组各完成 3 次 Reactor 恢复与 2 次网关重启，NATS 另通过 2 次代理中断和恢复。

下表为本机双 Worker 的混合群聊样本，每个方向 100 条。长流等待期间同时进行了交叉构建，采样期间没有运行交叉构建。数值用于本地回归，不代表公网时延。

| 后端 | 方向 | P50（ms） | P95（ms） | P99（ms） |
| --- | --- | ---: | ---: | ---: |
| NATS | Raw → WSS | 1.497 | 2.782 | 3.199 |
| NATS | WSS → Raw | 1.000 | 1.743 | 3.927 |
| Direct | Raw → WSS | 1.157 | 2.170 | 2.609 |
| Direct | WSS → Raw | 0.702 | 1.017 | 1.161 |

## SDK 分层与端到端复验

2026-12-22 在 macOS arm64 上复验。基线为 `4a6fb6e` 加本轮工作区修改。使用 Zig 0.16.0、Go 1.27.4、Node 24.22.3、Electron 41.1.1 与 Core NATS 2.15.4。使用临时数据库、证书和独立进程。`lyune/2`、`lyune.v2` 和 C ABI 版本保持不变。调用示例见 [Go 与 Reactor](go_sdk.md) 及[原生与 Node](client_sdk.md)。

### 如何复跑

在网关根目录按顺序运行。要覆盖 Electron 主进程和 React 双窗口，先将 `ELECTRON_BIN` 设为本机 Electron 可执行文件的绝对路径。`LYUNE_NATS_SERVER` 可指定已安装的 NATS Server。游戏计时期间让机器保持空闲。

```bash
./validation/run-core-tests.sh Debug
./validation/run-core-tests.sh ReleaseSafe
./validation/run-nats-regression.sh -count=2
./validation/run-client-sdk-im.sh
./validation/run-client-sdk-im.sh --nats
./validation/run-im-regression.sh --full
./validation/run-im-regression.sh --full --nats
./validation/run-game-regression.sh
```

### 分层能力

| 验证项 | 实际观测 |
| --- | --- |
| 核心、Go 与 Reactor | Debug 和 ReleaseSafe 各通过 381/381 项 Zig 测试。验证架构依赖、真实 Go Reactor、Go vet 及竞态检测。关闭 go.work 后，SDK、Reactor、SQLite 示例和 client-agent 也分别通过只读模块测试。 |
| SDK 应用接入 | Direct、NATS 两轮各通过打包后的 8 项 Node 测试。Node 和 Electron 主进程在两种后端上均用 Raw QUIC 与 WSS 两个账号双向群聊，核对 SQLite 历史，验证错误密码、证书拒绝和 Raw 超时回退。 |
| 增量与双工 | 两种接入均在上传结束前读到第一块回复，再传输 18 × 16,384 字节。合计 294,912 字节超过原生整条接收的 256 KiB 限额。验证单流取消、提前退出迭代、单向通知和后续请求复用连接。 |
| 频道与推送 | Direct 下两个原生客户端分别将同一个组映射到频道 2、6，互发 Raw DATAGRAM 和 WSS EPHEMERAL，并各自收到完整的 99,000 字节流式组播。复现并修复 Direct 后端停止读取回报时，网关提前中止推送 DATA 的问题。 |
| 认证隔离 | Direct 验证 realm 7、65535、8 的独立认证、跨库密码拒绝、SNI、三种认证模式、新增路由和拒绝热更新后的原策略。 |
| Core NATS | 双向 TLS 和用户凭据分别通过两轮。覆盖流式请求与早回、144,000 字节定向推送、离线目标报告、频道组播、按连接踢下线、同一用户另一连接继续工作、断线与恢复。 |

### 调用方和构建范围

- C ABI v1 从 10 个函数扩展到 18 个。核对头文件和实际导出表。macOS arm64 执行了 C11 调用、C++17 头文件检查、独立目录 Node 加载和 TypeScript 严格类型检查。新增方法需要同时部署本轮生成的动态库、Node 插件及 JS 文件。
- macOS x86_64 与 Linux musl 的 x86_64、aarch64 完成交叉构建和符号核对。远程 Linux 与移动端没有执行运行测试。
- 通过临时 Go 工作区将独立 Reactor、Converyn Desktop、Orchestrator 和 Runner 指向本轮 SDK，四个调用方均通过只读构建。调用方仓库的依赖版本保持不变。

### 完整 IM 场景

Direct 和 Core NATS 分别跑完完整 IM 回归。每轮通过 38 项前端与取消测试。两个 Chromium 窗口分别使用 Raw 代理和 WSS，完成注册、入群、双向推送、刷新、错误密码拒绝、历史查询和重新接收推送。

- 单 Worker 下接纳 64 条 WSS 连接，明确拒绝第 65 条。慢消费者测试持久化 1,200 条消息，正常用户的请求和推送继续工作。活跃流 120 秒内收到 5 次响应，同连接的静默流约 60 秒被独立回收。
- 双 Worker 的混合负载中，8 名用户各收到 32 条群消息和 64 条输入状态。每种后端完成 3 次 Reactor、2 次网关重启及恢复。NATS 额外完成 2 次代理重启及恢复。
- 以下为双 Worker 回环的实时群推送延迟，每个方向各 100 条。样本用于复验，不能据此推断公网延迟或后端性能排名。

| 后端 | 方向 | P50（ms） | P95（ms） | P99（ms） |
| --- | --- | ---: | ---: | ---: |
| Direct | Raw → WSS | 1.234 | 2.043 | 3.114 |
| Direct | WSS → Raw | 0.733 | 1.010 | 1.527 |
| Core NATS | Raw → WSS | 1.292 | 1.989 | 2.592 |
| Core NATS | WSS → Raw | 0.798 | 1.140 | 1.359 |

### 游戏房间与调度

20 人每人发送 600 次，每次面向另外 19 人，每个模式应收到 228,000 份。单 Worker 计时，`GOMAXPROCS=2`。另测单 Worker 和四 Worker 并发入场，以及 Go SDK 的频道绑定、收发和解绑。

| 运行 | 发包速率 | 接收情况 |
| --- | --- | --- |
| 首轮错峰 | 56.82 Hz，低于 57 Hz 门槛，判定失败 | 缺失 0，迟到 2,190 份（0.961%），最大发送偏移 97.17 ms |
| `-observe-clock -test.count=3` | 六组 59.58–60.00 Hz，全部通过 | 每组缺失、重复和乱序均为 0，迟到率最高 0.508% |
| 关闭额外观测再跑一轮 | 突发与错峰均为 60.00 Hz，全部通过 | 两组缺失、迟到、重复和乱序均为 0，P99 分别为 4.174 ms 和 0.477 ms |

复验保留原有门槛。首次失败来自实测发送速率，单次样本不足以判断调度停顿的来源。最后一轮后端维护周期设为 250 ms 时，echo P50 为 203 µs，P95 为 242 µs。以上时延只描述本机回环。

## Go 客户端 WSS 与 QUIC 回退

2026-12-22 在 macOS arm64 本机验证，基线为 `0df51eb` 加工作区改动。`lyune/2`、`lyune.v2`、WSS 信封版本和原生 C ABI 均保持不变。入口为 [Go 客户端](go_sdk.md#go-客户端建连与回退) 和 [IM 验收脚本](../validation/run-client-sdk-im.sh)。

```bash
./validation/run-core-tests.sh Debug
./validation/run-core-tests.sh ReleaseSafe
./validation/run-nats-regression.sh
SDK_GO_IM_RUNS=10 ./validation/run-client-sdk-im.sh --go-only
SDK_GO_IM_RUNS=10 ./validation/run-client-sdk-im.sh --go-only --nats
```

每条 IM 命令独立启动网关、Reactor 和临时 SQLite。`SDK_GO_IM_RUNS` 默认 1，只控制 Go 群聊的重复次数。省略 `--go-only` 可同时跑 Node SDK。Go 使用实际 TLS 证书链和指定 Origin。UDP 回退用只收包、不响应握手的回环套接字复现，不改变本机网络设置。

| 验证 | 结果 |
| --- | --- |
| [登录与群聊](../validation/client-agent/sdk_im_test.go) | QUIC 优先、WSS 直连和 UDP 超时回退 WSS 的三名用户进入同一群。错误密码被拒，typing 收到空 FIN。Direct 和 Core NATS 各连续通过 10 轮 |
| 并发与恢复 | 每人并发发出 8 条消息，三人都按 ID 核对这 24 条推送和回执。另有 6 条顺序消息，覆盖离线期间发信、重新拨号、跨传输登录和恢复实时推送。每轮三份历史均与 30 条消息一致 |
| 同一连接复用 | 两种传输各完成 294,912 字节双工分块、主动取消、缺失路由拒绝、心跳、65,535 字节 Ping 和 24 个并发 Ping |
| [频道与控制](../validation/client-agent/game/sdk_interop_test.go) | 独立直连后端执行 QUIC 与 WSS 频道互发、后端数据报、99,000 字节增量组播和踢下线。两端均能识别 `client.ErrKicked` |
| [方向独立性](../validation/client-agent/backend_halfclose_loopback_test.go) | 先读完服务端响应 FIN 仍能继续上传。对端 STOP 结束上传时，完整业务回复仍可读 |
| 拨号与异常路径 | 本机 TLS 测试覆盖证书错误不回退、Host 与 SNI、Origin、子协议、握手取消、双路径错误、静默超时和关闭前最后一条通知。模拟对端下并发提交 160 个请求，核对流号与回复，和真实群聊的并发量分开统计 |

Debug 和 ReleaseSafe 各通过 381 项 Zig 测试，另通过 C ABI、Go vet、Go 竞态和 NATS 集成检查。Go 客户端包可交叉编译至 Linux amd64/arm64、Windows amd64、macOS amd64、Android arm64 和 iOS arm64。以上交叉编译只覆盖 Go 包，其他平台的应用链接、设备联网和远程 Linux 测试尚未执行。

## 网关结构与推送回归

本节保留上一轮收尾与推送重构的测量。就绪通知、节点位图和交接队列的最新结果见[路由和传输契约复验](#路由和传输契约复验)。

2026-12-30 在 macOS arm64 上使用 Zig 0.16.0、Go 1.27.4 和 Node.js 24.22.3。测试连接本机回环地址，使用临时 SQLite。控制事件与续传失败的最小复现见[审计记录](code_audit.md#2026-12-30-交换收尾与流式推送)，数据路径见[执行流](execution_flow.md)。

### 核心与传输

| 复验入口 | 本轮结果 |
| --- | --- |
| `./validation/run-core-tests.sh Debug` 和 `./validation/run-core-tests.sh ReleaseSafe` | 两种构建均通过 393 项 Zig 测试，包含真实 Go Reactor 和 mTLS 对等链路。架构检查、C 宿主、Go vet 与竞态检查通过。客户端动态库导出 18 个头文件声明的函数。 |
| `./validation/run-nats-regression.sh` | 本机 nats-server 2.15.4 通过普通与凭据模式，覆盖混合路由、队列组、取消、重载和断线。 |
| `SDK_GO_IM_RUNS=3 ./validation/run-client-sdk-im.sh`，另加 `--nats` 再跑 | 两种后端各通过 3 轮 Go 混合群聊，Node 通过双向推送和 QUIC 到 WSS 回退。Direct 另测多 realm 独立认证、热加载、Go 与原生客户端互通。 |
| `./validation/run-im-regression.sh --full`，另加 `--nats` 再跑 | 两种后端各通过 38 项 Node 测试。WSS 接纳 64 个连接并拒绝第 65 个，慢消费场景入库 1,200 条。活跃流持续 120 秒，静默流约 60 秒单独取消。 |
| 同一脚本的双 Worker 场景 | 两种后端均有 8 人入群，每人收到 32 条消息和 64 次输入状态推送。各通过 3 轮 Reactor 重启和 2 轮网关重启，NATS 另通过 2 轮 broker 重启。 |

Debug 检查将构建产物写入独立目录，保留原有 `zig-out`。本轮通过 Node 客户端、Go 代理和原生 SDK 验证协议与 IM。未启动 Electron 界面，未执行远程 Linux 测试。

### 双 Worker 延迟复查

在整理出站配置之前，一次 Direct 双 Worker 回归的 Raw → WSS 群聊 P50 为 8.348 ms，触发 `wss-mixed-im.mjs` 的 8 ms 门槛。三名客户端都在 Worker 1。数据库中 3 条功能消息和 100 条计时消息的 ID 连续，推送与回复一致。脚本在这一方向的延迟检查处退出。保留脚本和门槛，单独重跑整套 Direct 验证通过，双 Worker 的 Raw → WSS 和 WSS → Raw 中位数分别为 1.167 ms 与 1.302 ms。

以 `3f2d410` 和当时的重构版为对照，复查使用相同的 ReleaseSafe 参数和 C 依赖，只切换网关二进制。先按新、旧、旧、新的顺序启动四次，再反序启动四次。每次启动使用独立 SQLite，每次执行 3 组，每组每个方向 100 条。两版各 12 组均通过原门槛。

| 阶段与统计口径 | 旧版 Raw → WSS | 新版 Raw → WSS | 旧版 WSS → Raw | 新版 WSS → Raw |
| --- | ---: | ---: | ---: | ---: |
| 原脚本，每版 6 组 P50 的范围 | 1.403–3.357 ms | 1.177–5.015 ms | 0.830–2.030 ms | 0.757–3.433 ms |
| 反序复查，每版每方向合并 600 条的 P50 | 1.193 ms | 1.233 ms | 0.775 ms | 0.773 ms |
| 反序复查，同批消息的 Reactor `SaveMessage` P50 | 0.176 ms | 0.186 ms | 0.151 ms | 0.151 ms |

反序复查用临时 Go overlay 给 `SaveMessage` 计时，按消息 ID 关联客户端观测值。总耗时包含 HTTP 代理、消息入库、发送回执和三人推送。日志显示这些回环连接落在同一 Worker，无法据此估计跨 Worker 延迟。超限原因未确定，不能据此认定网关提速或退化。

单独构建旧版作对照时，Zig 的 Clang 前端曾在编译 OpenSSL 时以 138 退出。复用同一套已编译 C 依赖后两版都构建成功。

整理出站配置后，在构建另一份隔离测试程序期间，NATS 双 Worker 的 Raw → WSS 群聊 P50 达到 11.645 ms。客户端逐条核对通过，SQLite 中 3 条功能消息和 100 条计时消息的 ID 连续。该轮在延迟检查处退出，未运行后续场景。编译与测量重叠可能影响结果，尚不能确定原因。

最终代码按原脚本和原门槛复验，NATS 在临时构建结束后单独重跑。每格为 100 条消息的 P50。双 Worker 组的三名用户都落在 Worker 1。

| 后端 | 单 Worker Raw → WSS | 单 Worker WSS → Raw | 双 Worker Raw → WSS | 双 Worker WSS → Raw |
| --- | ---: | ---: | ---: | ---: |
| Direct | 1.901 ms | 1.136 ms | 5.923 ms | 4.427 ms |
| NATS | 3.293 ms | 2.283 ms | 1.615 ms | 0.939 ms |

### 指定 Worker 的跨线程验证

普通 Mac 回环测试可能把 Raw 和 WSS 连接都分给同一个 Worker。为了确认实际跨线程交接，在临时源码副本中只调整 [监听器预绑定](../src/app/listeners.zig)。将测试 UDP 端口交给 Worker 1，测试 TCP 端口交给 Worker 0，另两个套接字使用回环临时端口。每轮根据 `[CONN]` 日志检查实际归属。此分配只用于本轮验证，仓库保留原有监听逻辑。

- 通过临时 Go overlay 将 [SDK 房间互通测试](../validation/client-agent/game/sdk_interop_test.go) 的 Worker 数设为 2，并断言上述归属。Go 和 Node 原生客户端各通过 5 轮，覆盖双向数据报和 99,000 字节多帧组播。Go 用例还验证了两端收到踢下线通知。
- 用 [混合群聊脚本](../validation/wss-mixed-im.mjs) 打开 `--latency`，每组两名 WSS 用户和一名 Raw 用户。每个方向 100 条计时消息，逐条核对回执与三人推送。两种后端分别建了 3 个群，各入库 609 条不同消息，其中功能消息 9 条。所有组都通过原来的 8 ms 中位数门槛。

| 后端 | Raw → WSS 的 3 组 P50 范围 | WSS → Raw 的 3 组 P50 范围 |
| --- | ---: | ---: |
| Direct | 4.350–5.761 ms | 4.038–5.220 ms |
| NATS | 3.991–6.205 ms | 3.388–4.038 ms |

这些是含落库、回执与三人推送的群聊端到端耗时。测试确认了跨 Worker 消息到达，不能用它单独计算队列耗时或推断系统默认的端口分配策略。

### 并发和游戏数据报

- 用临时程序对 [MessageRouter](../src/io/handoff.zig) 并发写入。4 个生产线程各发 20,000 条，1 个消费线程核对序号、realm 与全部有效载荷。分别使用轮询和真实 libxev 唤醒，两种方式都测试容量 1 和 16，队满时重试。两种方式各核对 160,000 条，保持每个生产者自身的顺序，结束时配额归零。libxev 在生产者开始写入后才注册通知，覆盖了启动前已有消息的情况。
- `./validation/run-game-regression.sh` 通过单 Worker 和四 Worker 并发入场、频道收发和后端唤醒检查。维护周期设为 250 ms 时，24 次回显的 P95 在配置整理前为 0.555 ms，最终复验为 0.311 ms。
- 20 人房间以 60 Hz 发送。同帧与错开各投递 228,000 份，缺失、重复、乱序均为 0。配置整理前迟于一帧的分别为 171 份和 1,216 份。最终复验为 133 份和 164 份，超期率为 0.058% 和 0.072%，均在 1% 门槛内。

### 内存布局

用 Zig `@sizeOf` 对比重构前后的相同原生目标。下表单位为字节，只度量类型布局与指定容量的数组，不计分配器开销、队列之外的配额数组或进程 RSS。

| 对象 | 重构前 | 重构后 |
| --- | ---: | ---: |
| 一个 QUIC 端点配置 | 168 | 128 |
| 一条路由目录记录 | 160 | 160 |
| 一个已安装的 `DirectTransport` | 240 | 288 |
| 一组共享的出站 QUIC 客户端 | 71,360 | 71,152 |
| 每个连接槽 | 464 | 464 |
| 每个 `InboundExchange` | 48 | 40 |
| 一次投递的选址与受理集合 | 2,576 | 320 |
| 每个 `push_session.Session` | 1,456 | 1,264 |
| 每 Worker 的 64 个流式会话槽 | 93,184 | 80,896 |
| 每 Worker 默认两条交接队列及全部槽位 | 3,195,464 | 3,279,728 |

该轮重构让 `DirectTransport` 直接保存完整的出站参数，每条已安装的 Direct 路由在每个 Worker 多用 48 字节。回归用例检查了相同的参数在不同内存中仍能复用客户端，去掉客户端证书或改变流额度会分别创建新客户端。

旧的 `RouteSet` 同时保存待发与已受理的位置。该轮拆分后的两份位图各占 160 字节。队列按默认容量 1,024 个原始包、16 条应用消息计算。新队列各多一个出队槽，保留切片指向的数据直到消费者下一次出队。队列结构与槽位合计多 84,264 字节，流式会话槽合计少 12,288 字节。两类队列都只复制载荷的实际字节，接收侧无需按值复制整块缓冲。

## 路由和传输契约复验

2026-12-30 在 macOS arm64 上使用 Zig 0.16.0、Go 1.27.4、Node.js 24.22.3、Electron 41.0.4 和 nats-server 2.15.4。全部服务运行在本机回环地址，IM 使用临时 SQLite。本节不覆盖远程 Linux。

### 可重复运行的检查

| 入口 | 结果 |
| --- | --- |
| `zig build test` | 默认入口通过 396 项，跳过依赖外部 Reactor 和节点证书的 2 项。 |
| `./validation/run-core-tests.sh Debug` 与 `./validation/run-core-tests.sh ReleaseSafe` | 脚本启动真实 Go Reactor 并生成节点 mTLS 证书。两种构建均通过 398/398 项。架构边界检查、C 宿主测试、Go vet 与竞态检查通过。动态库导出与 C 头文件声明的 18 个函数一致。 |
| `./validation/run-nats-regression.sh` | 普通连接和凭据认证均通过。覆盖混合路由、队列组亲和、半关闭、取消、重载和断线清理。 |
| `SDK_GO_IM_RUNS=3 ./validation/run-client-sdk-im.sh`，默认模式与 `--nats` 各运行一次 | 每种后端各通过 3 轮 Go 混合群聊。Node 与 Electron 在两种后端均验证双向推送、认证失败、回退至 WSS 和拒绝无效证书。Direct 另测 Go 与原生客户端互通、三个 realm 的认证隔离、追加新域和错误重载保留原策略。 |
| `./validation/run-im-regression.sh --full`，默认模式与 `--nats` 各运行一次 | 两次各通过 38 项 Node 测试。WSS 接纳 64 条连接并拒绝第 65 条，慢消费时各落库 1,200 条。活跃流持续 120 秒并收到 5 帧，同连接的静默流约 60 秒时单独取消。 |
| 同一脚本的双 Worker 和恢复场景 | 每种后端均用两个 Chromium 窗口操作 React 客户端，覆盖注册、加入群聊、双向推送、刷新、登录失败、历史补齐和恢复推送。8 人混合群聊中每人收到 32 条消息和 64 次输入状态推送。每种后端通过 3 轮 Reactor 重启和 2 轮网关重启，NATS 另通过 2 轮 broker 重启。 |
| `./validation/run-game-regression.sh -test.run='^Test(Concurrent\|MultiWorker)Admission$' -test.count=250 -test.failfast` | 单 Worker 和四 Worker 各通过 250 轮。每轮并发 20 人，合计 10,000 人次的建连、认证、频道绑定和后端离线回执全部通过。 |

在 Mac 本地额外交叉构建 `x86_64-linux-musl`、`aarch64-linux-musl` 和 `x86_64-macos.13.0` 的 ReleaseSafe 网关与客户端。两个 Linux 网关均为静态 ELF。三个目标的 SDK 头文件与本机相同，18 个导出均匹配，C11 宿主交叉链接通过。交叉构建的产物仅检查文件、符号和链接，未运行。

### DATAGRAM 延迟复核

20 人房间按 60 Hz 发送，每种模式各投递 228,000 份。沿用[游戏回归门槛](game_regression.md#负载与通过条件)，单组超过一帧或缺失的比例不得超过 1%，实际发送频率至少 57 Hz。所有轮次都计入记录。

| 检查 | 超期率 | 结论 |
| --- | --- | --- |
| 首轮 `./validation/run-game-regression.sh` | 同帧 0.167%，错开 5.406% | 错开组未通过。维护周期 250 ms 的后端回显 P95 为 0.274 ms。 |
| 当前工作区，错开加 `-observe-clock` | 0.008%、0.311%、0.273% | 三轮均通过。在采样间隔小于 3 ms 的窗口内，655,405 份投递均未超期。 |
| `3f2d410` 对照，错开加采样 | 0.954%、1.496%、5.834% | 两轮未通过。 |
| 当前工作区对照，错开加采样 | 0.069%、2.537%、1.444% | 两轮未通过，最后一轮发包频率也只有 56.64 Hz。 |
| 最后用未插桩的工作区网关运行 `./validation/run-game-regression.sh -test.count=3` | 同帧 0.386%、0.333%、0.167%。错开 0.264%、0.179%、0.008% | 六组均通过。共 1,368,000 份，3,047 份超期，缺失、重复、乱序均为 0。实际发送 58.93–59.90 Hz。 |

对照使用同一个 Go 发包程序和 `GOMAXPROCS=2`，两份网关都在本机独立构建为 ReleaseSafe。运行顺序为提交版、工作区版、工作区版、提交版、提交版、工作区版。提交版早于本轮和上一轮重构。两版都出现过超期，单靠这组结果无法把差异归因到某一次修改。工作区版第二轮的 5,784 次超期中，5,404 次出现在独立采样间隔小于 3 ms 的窗口，不能只用整机暂停解释。

为进一步定位，在临时副本的 128 字节测试负载中记录时间，区分客户端发送、网关处理与下发、客户端接收。端到端判定仍用原测试的单调时钟。分段用本机墙钟关联，只用于归因参考。临时计时代码未进入网关或 SDK。

8 轮错开发包共 1,824,000 份，缺失、重复和乱序均为 0。超期 10,785 份，其中一轮超期率 2.425%，未达标。按每份超期投递中最长的一段统计如下。

| 区间 | 最长耗时落在该段的超期投递数 |
| --- | ---: |
| 客户端开始发送到 quic-go 写入 DATAGRAM 帧 | 381 |
| 客户端组帧到网关的 picoquic DATAGRAM 回调 | 8,619 |
| 网关回调到提交出站 DATAGRAM | 0 |
| 网关排队到 picoquic 组帧 | 1,223 |
| 网关组帧到接收方 quic-go 入队 | 479 |
| 接收队列到客户端取出 | 83 |

网关回调到提交出站 DATAGRAM 的单轮 P99 最高为 27 微秒。占比最高的一段同时覆盖客户端发送、内核和调度等待、网关收包和解码。现有观测无法进一步区分这些因素。最后三轮未插桩复验均通过，但此前错开组未达标的样本仍然有效，目前不能保证每次都达到 1% 的延迟门槛。

### 边界复验

[AUDIT-019 至 AUDIT-022](code_audit.md#2026-12-30-节点投递与后端就绪) 对应仓库里的回归测试。同一进程内的节点 mTLS 测试检查高编号节点实际收到的数据与 realm。NATS 单元测试分别覆盖先重连和先清理两种顺序，每种顺序都要结束 512 条请求和 512 条推送，再确认就绪通知之后可以发送新流。

本轮还做了两项临时验证，均未纳入常驻脚本。

- 在本机启动两个网关进程，各用 2 个 Worker，节点编号为 1 和 1500，`max_nodes=2048`。双方的 SWIM 活跃对端数均为 1，解码和认证失败为 0。SIGHUP 先新增域名，再尝试删除域名，最后恢复原文件，三次分别得到新增 1 个域名、`RealmRemoved` 和无增量。两个进程均正常退出。
- 用 4 个生产者、2 个消费者和并发统计采样验证队列。容量 1 和 16 各投递 96,000 条，逐条核对来源顺序、realm 和载荷。重试数与目标队列拒绝数相符，结束时占用归零。

### 内存变化

以下为同一 macOS arm64 目标上本轮前后的字节数。结构体用 `@sizeOf` 测量。队列合计包含全部槽位，不含独立的 realm 配额表和分配器开销。各行统计范围不同，不能直接相加作为进程占用。

| 对象 | 本轮前 | 本轮后 |
| --- | ---: | ---: |
| 每个已安装的 `DirectTransport` | 288 | 272 |
| 选址或受理的单个 `RouteSet` 值 | 160 | 48 |
| 每 Worker 的 `Egress` 结构 | 176 | 200 |
| 每个流式推送 `Session` | 1,264 | 1,264 |
| 每进程的两个交接路由器结构合计 | 128 | 96 |
| 每 Worker 默认两条交接队列及全部槽位 | 3,279,728 | 3,279,760 |

`RouteSet` 现在借用 Worker 的节点位图。表中 48 字节只包含 Worker 位图和借用描述。两个节点位图在 Worker 初始化时分配，分别保存待发送和已受理的节点，后续投递复用。用 `FixedBufferAllocator` 测量两份存储合计，`max_nodes` 为 1,024、2,048、65,535 时分别需要 272、528、16,400 字节。队列的 32 字节增量来自按目标队列保存的成功和拒绝计数。

## 交换与推送回归

2026-12-30 在 Apple Silicon Mac 上验证相对 `3f2d410` 的改动。使用 Zig 0.16.0、Go 1.27.4、Node 24.22.3 和 Electron 41.0.4。网关协议仍为 `lyune/2` 和 `lyune.v2`，原生客户端为 C ABI v1。改动及对应测试见[源码审计](code_audit.md#2026-12-30-交换推送与资源回收)。

### 在途表的对照测量

独立入口为 [bench_inflight.zig](../src/bench_inflight.zig)。在仓库根目录运行 `zig run src/bench_inflight.zig -OReleaseSafe` 复测当前实现。每个场景预热 4 轮，采样 51 轮，输出中位数和 p95。计时只包含表操作，不包含传输回调、重新计算最早截止时间或网络收发。

对照组保留旧散列表和每批 64 条的清理方式，实验组使用紧凑数组和逆序交换删除。两组使用相同的 96 位内部句柄和发送前容量预留。下表取两轮交替执行中的第二轮中位数，旧实现只用于临时对照。

| 场景 | 旧表 | 新表 |
| --- | ---: | ---: |
| 16,384 条同时过期 | 3.320 ms | 0.411 ms |
| 16,384 条中隔条过期 | 4.743 ms | 0.338 ms |
| 满表中关闭只关联一条请求的会话 | 119.9 µs | 20.8 µs |
| 16,384 条依次登记、查找、完成 | 1.070 ms | 1.295 ms |

登记、查找、完成合计每条多约 14 ns。新表查找多一次索引访问，删除需要移动末项并更新索引。交换批量过期时不再反复从头搜索。另一次在运行 IM 时复测，全部过期中位数为 0.448 ms，p95 为 1.736 ms。并行负载会增加波动，以上结果不能用作端到端延迟承诺。

临时分配计数器记录了每 Worker 两张表分别逐条增长至 16,384 项、认证响应缓冲为空时的存活堆请求量。含 0.5 MiB 的两份配额计数，旧 64 位句柄版约 5.06 MiB，旧表换 96 位句柄后约 6.06 MiB，新表约 4.45 MiB。该值不含分配器页取整、扩容瞬时峰值、I/O 和业务数据，不能直接与 RSS 比较。

### 本机回归结果

| 入口 | 结果 |
| --- | --- |
| `./validation/run-core-tests.sh Debug` 与 `./validation/run-core-tests.sh ReleaseSafe` | 两种模式分别通过 428/428 项。覆盖临时 Go Reactor、节点 mTLS、架构检查、Go vet、竞态和 C11 宿主。动态库导出的 18 个函数与头文件一致。 |
| `./validation/run-nats-regression.sh` | 使用本地 nats-server 2.15.4 和 ReleaseSafe 网关，普通回归与凭据回归均通过。覆盖半关闭、取消、独立推送、混合路由、热加载、断连与恢复。 |
| `./validation/run-client-sdk-im.sh` 以及加 `--nats` 的运行 | 两种后端均通过 Go、Node 与 Electron 客户端验收。Raw 和 WSS 各传输 294,912 字节并验证取消。Direct 另测 99,000 字节组播及多 realm 认证。 |
| `zig build test --summary all` | 默认运行 426 项，跳过依赖 Go Reactor 与 Peer 证书的 2 项。完整脚本运行全部 428 项。 |
| [Go 重试测试](../validation/sdk/client/retry_test.go) | 竞态检测连续 10 轮 通过。覆盖并发回退、候选连接释放、取消和握手错误。 |
| `./validation/run-im-regression.sh --full` | Direct 通过。单 Worker 验证 64 条连接接纳与第 65 条拒绝、14 种网络负例、1,200 条慢消费者场景和 120 秒长流。双 Worker 验证两个真实 Chromium 窗口、双向推送、历史、presence 与混合负载。故障恢复通过 3 轮 Reactor 和 2 轮网关重启。 |
| Linux 交叉构建 | 为 `x86_64-linux-musl`、`aarch64-linux-musl` 各执行 `zig build install client-sdk -Dtarget=<目标> -Doptimize=ReleaseSafe --prefix <独立目录>`，随后执行 `./validation/check-client-abi.sh <独立目录>`。两个网关均为静态链接的 ELF，两份 SDK 均导出 18 个函数。尚未在 Linux 实机运行。 |
| `./validation/run-im-regression.sh --nats --full` | NATS 通过同样的单、双 Worker 和 Chromium 验收，含 120 秒长流。故障恢复通过 3 轮 Reactor、2 轮 NATS 代理和 2 轮网关重启。两种后端各观察到 3 个不同的连接令牌。 |
| `./validation/run-game-regression.sh` | 单独运行通过。单、四 Worker 并发接入、SDK 数据报与后端唤醒均通过。20 人同帧和错开发送各应投递 228,000 份，均无丢失、重复、乱序。同帧 380 份超过一帧期限（0.167%），错开无超期。 |

单独复测 Go 客户端重试与取消时，在仓库根目录运行以下命令。

```bash
go -C validation/sdk test -race -count=10 -run '^Test(Retry.*|CancelConcurrentHandshakes|AbandonedSuccessfulHandshakeReleasesSocket)$' ./client
```

两套完整 IM 脚本在不同时间运行，均设置了 `ELECTRON_BIN`，使用独立 SQLite 文件和两个 Chromium 渲染进程。每个方向串行发送 100 条，脚本要求中位数小于 8 ms。下面是首次完整回归记录，耗时单位为毫秒。

| 后端 | Worker 数 | Raw → WSS 中位数 / p99 | WSS → Raw 中位数 / p99 |
| --- | ---: | ---: | ---: |
| Direct | 1 | 4.234 / 9.709 | 3.865 / 12.229 |
| Direct | 2 | 5.209 / 28.247 | 3.783 / 29.222 |
| NATS | 1 | 6.226 / 115.452 | 7.877 / 57.984 |
| NATS | 2 | 2.195 / 4.662 | 1.351 / 2.933 |

NATS 单 Worker 首轮的 WSS → Raw 中位数接近门槛，Raw → WSS 的 p99 也偏高。其他回归结束后，单独使用临时数据库运行 `./run-im-demo.sh --workers 1 --no-open --nats`，在该实例上连续执行三次 `node validation/wss-mixed-im.mjs --latency`。三轮全部通过。Raw → WSS 中位数为 1.377–1.635 ms，p99 为 3.544–4.601 ms。WSS → Raw 中位数为 0.897–1.069 ms，p99 为 2.139–8.110 ms。首次波动未在复测中重现，现有数据不能确定原因，也不能用来推断跨主机表现。

## 资源与运维回归

2026-12-30，Apple Silicon Mac，基线 `c58165d`。本轮保持 `lyune/2`、`lyune.v2` 和 C ABI v1。以下测试使用本机临时服务和数据库。改动及用例索引见[审计记录](code_audit.md#2026-12-30-资源边界与运行维护)。

- `./validation/run-core-tests.sh Debug` 和 `./validation/run-core-tests.sh ReleaseSafe` 均通过 442/442 项。覆盖临时 Go Reactor、Peer 双向 TLS、同连接过载隔离与发送队列硬上限、流式控制拒绝、排空提示、C ABI、Go vet 和竞态检测。架构检查覆盖 152 个 Zig 文件与 8 个 Go 包边界。仅执行 `zig build test` 时仍会跳过两项需要外部夹具的测试。
- 一次开发中的并行构建出现 NATS 测试进程异常退出（非法指令），原因未定位。完成合并后除两种核心回归外，另连续执行 5 轮 `zig build test --summary all`，每轮 440 项通过、2 项依赖外部环境而跳过，未再出现该异常。
- `./validation/run-game-regression.sh` 单独运行通过。20 人房间同帧与错开发送各投递 228,000 份，无丢失、重复或乱序。同帧无超期，错开有 1,631 份超期（0.715%），低于 1% 的验收线。
- [资源验证](resource_validation.md)列出最大帧、慢读背压、成员表读写竞争、真实 UDP 加入和故障收敛的负载参数与结果。所有慢读测试都检查同一连接上的其他流能否继续服务。
- `./validation/run-nats-regression.sh` 通过普通与凭据回归。混合拓扑中的 Direct 服务明确要求并验证网关客户端证书。NATS 使用本机双向 TLS 代理。
- `./validation/run-client-sdk-im.sh` 与 `./validation/run-client-sdk-im.sh --nats` 均通过。Direct 额外在真实 SIGHUP 测试中先追加缺少客户端证书的后端，验证整批失败且原会话可用，再提交完整配置并验证新域的认证和数据隔离。
- `node --test tools/gateway-health.test.mjs` 通过 6 组检查。另启动一个双 Worker、无后端路由的网关，验证即时快照、JSON、Prometheus 输出和停机后的非就绪状态。脚本要求的时间范围和采样边界见[运维说明](operations.md)。
- `./validation/run-im-regression.sh --full` 与 `./validation/run-im-regression.sh --nats --full` 分别通过。两次均设置 `ELECTRON_BIN`。单 Worker 覆盖容量、14 类网络负例、重连补偿、1,200 条慢消费者消息和 120 秒长流，双 Worker 覆盖两窗口、在线状态、混合负载和进程故障恢复。每个方向各发送 100 条消息，以下耗时单位为毫秒。

| 后端 | Worker 数 | Raw → WSS 中位数 / p99 | WSS → Raw 中位数 / p99 |
| --- | ---: | ---: | ---: |
| Direct | 1 | 1.706 / 7.157 | 1.289 / 3.571 |
| Direct | 2 | 1.616 / 5.292 | 1.110 / 3.697 |
| NATS | 1 | 3.034 / 15.419 | 0.974 / 1.706 |
| NATS | 2 | 1.189 / 4.449 | 0.968 / 1.384 |

### 双窗口验收清单

[Electron 验收脚本](../validation/web-client-im.cjs)在两个真实 Chromium 渲染进程中操作 React 页面。下表记录本轮自动化结果。上轮人工确认的范围仍为共享历史和双向实时消息。

| 操作 | 判定 | Direct | NATS |
| --- | --- | --- | --- |
| 用不同账号分别在 WSS 和 Raw QUIC 窗口注册 | 两端进入已登录状态 | 通过 | 通过 |
| WSS 建群，Raw 以邀请码入群 | 两端显示相同邀请码 | 通过 | 通过 |
| 两个窗口各发送一条消息 | 对侧在线收到对应消息 | 通过 | 通过 |
| 刷新 Raw 窗口并重新进入群聊 | 恢复身份和对侧历史消息 | 通过 | 通过 |
| WSS 登出并使用错误密码登录 | 明确提示认证失败 | 通过 | 通过 |
| 使用正确密码登录，重新进入群聊 | 能读到离线前的历史 | 通过 | 通过 |
| Raw 再次发送消息，随后两端退出 | WSS 恢复实时推送，两个窗口回到登录页 | 通过 | 通过 |
