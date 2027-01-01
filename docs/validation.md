# 两阶段真实环境验证

> 建立日期：2026-08-27
>
> 当前状态：Raw QUIC 与 WSS 的 Mac 自动化 M0–M18 均已通过。已在真实浏览器确认共享历史，以及 Raw→WSS、WSS→Raw 两个方向的同时在线实时消息。完整 UI 操作与负例仍单独跟踪。[Linux 实机](#linux-实机验证)已覆盖公网接入、内核分流和同机多节点故障恢复。[五万在线测试](#linux-单机五万在线)已连续运行四小时并核对云盘数据。跨主机集群、跨消息保留周期的持续负载仍待验证。

2027-01-01 的[生产故障模拟](#生产故障模拟)记录了停读、重启、请求中断和配置重载的触发条件、观察值与测试边界。

2027-01-01 的[流终止与授权过期回归](#流终止与授权过期回归)覆盖提前结束、乱序流、旧身份投递及资源复测。

2026-12-31 的[表操作与回归](#表操作与回归)记录在途请求过期、L4 回程表换址与端到端验证。[推送与交换收尾复验](#推送与交换收尾复验)覆盖身份切换、流结束、后端故障隔离和逐流恢复。

2026-12-30 的[资源与运维回归](#资源与运维回归)覆盖双向背压、接收过载、多域配置、排空与诊断。详细负载和测量数据见[资源验证记录](resource_validation.md)。

2026-12-30 的[交换与推送回归](#交换与推送回归)记录了在途表、连接代次、节点控制和原生客户端的验证范围。

2026-12-21 增补 [Core NATS 后端回归](#core-nats-后端回归)，覆盖混合路由、双向 TLS、两副本流亲和、断线恢复与真实 IM。

2026-12-20 增补 [QUIC 调度与群聊延迟回归](game_regression.md)，覆盖并发建连、游戏 DATAGRAM、后端回程及 OpenSSL 构建。

此前的 [组件化重构回归](#组件化重构回归) 包含独立 Reactor、双 Worker 的真实 React 操作、原生绑定和四个下游项目的接口复核。

本文既是验证计划，也是持续更新的验证记录。它回答三个问题：当前真实链路怎样搭建、每一项怎样判定通过、实际执行时观察到了什么。设计能力是否存在仍以源码和 `status.md` 为准；本文件只记录真实进程与真实网络中的证据。多传输的代码边界与门禁以 [多传输客户端会话设计](transport_session_design.md) 为准。

## 1. 验证目标与边界

两阶段验证复用客户端与后端，分别记录单机、跨网和多节点证据。

1. 在 MacBook 上启动带 SQLite 和群成员授权的 Go 后端、Zig 网关与轻量客户端，验证浏览器 WSS 与 Raw QUIC 的登录、鉴权、群消息持久化和双用户推送。
2. 在远程 Linux 上运行这些组件，验证跨平台构建、网络 I/O 与 Linux 专属路径。
3. 按次记录环境、命令、配置、日志、预期结果、实际结果和问题编号。
4. 公网业务场景使用独立测试库和临时账号。恢复业务服务后只做连接、路由就绪和心跳检查。

记录功能正确性、故障恢复和给定负载下的运行结果。吞吐上限、跨保留周期的稳定性、跨主机集群和生产安全配置仍需独立证据。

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
- [wss-smoke.mjs](../validation/wss-smoke.mjs) 用于登录并列出群组。各探针共享 [WSS 编解码](../validation/support/wss-codec.mjs)、[连接与逻辑流](../validation/support/wss-client.mjs) 和 [IM 认证会话](../validation/support/im-fixture.mjs)。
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
| M18 | 干净环境总复跑 | 新数据库、新进程、固定命令完整复跑 M0–M17；源码、文档与配置一致，无阻断项后形成候选 Mac 基线 |

M0–M4 构成“传输最小闭环”，M9 构成有业务意义的应用闭环，M10–M14 固化协议基础能力，M15–M18 才证明这些能力能在混合负载、故障和时间维度下共同工作。阶段一必须 M0–M18 全部通过；echo 成功不能代替身份、授权、持久化、主动推送或资源稳定性。

### 3.4 阶段一退出条件

- M0–M18 有可复现记录，已知失败有稳定复现步骤和问题编号；
- 至少完成一次全新进程启动后的 M0–M5，而不是复用未知状态的长驻进程；
- Web UI 展示的结果与三份原生日志能按时间和 stream 对上；
- Reactor 和 client-agent 的 codec 均有当前线格式单元测试；
- 文档中的启动命令在新的 shell 会话可直接执行；
- 阶段一发现的阻断性协议错误先修复并重新验证。各平台的测试结果分开记录。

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

双向实时互通已经通过。剩余 UI 操作清单与 [源码逐行审计](code_audit.md) 另行跟踪。

## 4. 阶段二：远程 Linux 真实验证

> 已完成 [x86_64 单机与公网链路验证](#linux-实机验证)。本节保留完整的阶段退出条件。

阶段二复用阶段一的 Gateway、Reactor、client-agent 和场景数据，另行记录目标架构、网络边界和 Linux 专属配置。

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

本节是 2026-12-30 的历史对照。每个场景预热 4 轮，采样 51 轮。计时不含传输回调、重新计算最早截止时间或网络收发。当前 [bench_inflight.zig](../src/bench_inflight.zig) 已把下一次截止时间的计算纳入过期场景，复测结果见[表操作与回归](#表操作与回归)。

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

## 模块职责与执行流回归

2026-12-30 在 Apple Silicon Mac 上以 `3327204` 为基线复验。工具链为 Zig 0.16.0、Go 1.27.4、Node 24.22.3 和 Electron 41.0.4。本轮仅运行 macOS 原生测试。协议仍为 `lyune/2`、`lyune.v2` 和 C ABI v1。处理过的边界条件及对应源码见 [AUDIT-042 至 AUDIT-051](code_audit.md#2026-12-30-模块职责与执行流)。

### 在途表和后端反查

将当时的 `bench_inflight.zig` 分别放入基线源码和当次工作区源码，使用 `zig build-exe src/bench_inflight.zig -OReleaseSafe` 编译。两版交错运行，各启动 5 次进程。每个进程的各场景预热 4 轮，采样 51 轮。下表取 5 次进程中位数的中位数，单位为微秒。计时不含网络 I/O、上层回调或截止时间重算。

| 场景 | `3327204` | 本轮 |
| --- | ---: | ---: |
| 16,384 条同时过期 | 386.13 | 363.29 |
| 16,384 条隔条过期 | 313.54 | 296.75 |
| 满表中移除只关联一条路由的会话 | 19.42 | 10.54 |
| 从满表缩至一条后移除最后一个会话 | 0.041 | 0.041 |
| 按客户端身份查找的 STOP 命中末项 | 15.50 | 12.54 |
| 按客户端身份查找的 STOP 未命中 | 15.46 | 12.58 |
| 16,384 条依次登记、查找、完成 | 1,220.79 | 1,225.08 |

正常上传中的 STOP 直接使用后端句柄。上表的 STOP 两项只衡量已提交但没有句柄时的回退扫描。迟到的 RESET 由连接内的记录处理，无需查找整个 Worker 的待回复项。

另用临时驱动测试 [TransportRegistry.findById](../src/backend/registry.zig)。每个绑定使用独立的模拟传输，单轮按 `(i * 13 + round) % bindings` 顺序执行 16,384 次反查。用 `std.mem.doNotOptimizeAway` 保留返回值，排除注册与销毁时间。采样和汇总方法同上。

| 绑定数 | 线性反查（微秒/轮） | 按实例 ID 反查（微秒/轮） |
| ---: | ---: | ---: |
| 4 | 28.17 | 45.29 |
| 32 | 103.92 | 51.17 |
| 256 | 805.58 | 52.29 |
| 2,048 | 5,418.92 | 52.83 |

4 个绑定时每次反查多约 1.0 纳秒。反向索引按传输实例分配，避免大量路由下的线性扫描。该测量覆盖反查本身，无法推断端到端吞吐量。

### 本轮功能验证

- `./validation/run-core-tests.sh Debug` 和 `./validation/run-core-tests.sh ReleaseSafe` 各通过 467/467。两轮均通过本机真实 Reactor、Peer mTLS、Go 竞态与静态检查、C 宿主和动态库 18 个导出符号核对、6 组健康检查工具测试。架构检查覆盖 158 个 Zig 文件和 8 个 Go 包边界。
- `./validation/run-nats-regression.sh` 使用真实 NATS 服务，mTLS 与凭据两套场景均通过。每套都验证连续拒绝 32 个非终帧推送后还能接收有效流式推送、完整使用共享额度、处理断线，并在热加载失败后继续使用原路由。
- [资源复验](resource_validation.md#接收队列与最大帧复验)记录了最大认证响应的分片压力、实际队列占用、复测方法和租约采样边界。完整测试通过 32,768 个最大帧业务请求、两个方向各 5 轮慢读与恢复，以及 42 轮五节点回环收敛。
- `./validation/run-client-sdk-im.sh` 和带 `--nats` 的版本均通过。两次各通过 8 个 Node 绑定测试。Go、Node、Electron 均验证 Raw QUIC 与 WSS 的双向流、取消、拒绝与回退。Direct 还验证了 Go 和原生客户端房间互通，以及真实 SIGHUP 拒绝非法配置、保留旧域、再追加新域。
- 真实 WSS 连接复现了 [AUDIT-050](code_audit.md#2026-12-30-模块职责与执行流) 的空记录边界。依次在流 0 和 4,096 上发 STOP，让流 0 移出回复历史窗口。在流 0 发一条无 FIN 的空 STREAM，再在流 0 和流 4 分别发送带 FIN 的网关 PING。修复前流 0 在 RESET 后又收到 PONG。修复后两条已发 STOP 的流各收到一次 RESET，只有流 4 收到 PONG。对应的[自动化测试](../src/worker/tests/control.zig)还验证了认证成功时仍会准入。
- `./validation/run-game-regression.sh` 在 `GOMAXPROCS=2` 下通过。20 人、60 Hz 的同步和错开发送各 228,000 次投递，缺失、超期、乱序和重复均为 0，p99 分别为 2.772 和 0.462 毫秒。维护间隔为 250 毫秒时，独立后端唤醒测试的回显 p95 为 0.304 毫秒。

### 早到的 STOP 与发送容量

[演示配置](../config/validation-im-macos.json)将每条 WSS 会话的 `max_queued_records` 设为 64。每条早到的 STOP 需要保存一条输入记录并返回一次 RESET。[输入缓冲](../src/worker/frame_buffers.zig)的 128 个位置与[可靠发送队列](../src/wss/output_queue.zig)的 64 个位置分别计数。

在单 Worker 本机测试中，将多条合法的 WebSocket 消息合并到一次 TLS 写入。每次用一条新连接，另保留独立连接测试 PING。在 NATS 场景下，64 条 STOP 收到 64 条 RESET。65 条和 128 条这两次测试都触发了当前连接关闭，另一条连接每次都收到 PONG。Direct 场景下 128 条连发也出现了相同的关闭行为。这是本次收发分批方式下的观测值，实际队列占用还取决于发送进度。

在 Direct 和 NATS 上各重复 3 轮。每轮先发 64 条 STOP，收齐 RESET 后再发 64 条，直到 128 条流都在等待首字节。每条流发送一次无 FIN 的空记录，再分别用 RESET 和空 FIN 各结束一半。每轮的 128 条流都只收到一次 RESET，后续 PING 均成功。NATS 最后一轮后重新请求快照，`frame_spills` 和 `inflight_auth` 都为 0。

### Direct 和 NATS 的完整 IM 回归

分别运行 `./validation/run-im-regression.sh --full` 和 `./validation/run-im-regression.sh --full --nats`，两次均设置 `ELECTRON_BIN`，使用独立的数据库和临时账号。两种后端各通过 41 项前端与取消测试。

- 单 Worker 接纳 64 条 WSS 连接，拒绝第 65 条。14 类网络负例通过。慢消费者场景落库 1,200 条消息，其他会话仍能请求和接收推送。长流在 120 秒内收到 5 帧，静默的兄弟流在约 60 秒后超时。迟到数据被隔离，后续 PING 正常。
- 双 Worker 下用两个 Chromium 窗口运行 React 客户端，验证注册、入群、双向推送、刷新、错误密码、历史补齐和恢复推送。8 人混合群聊中每人收到 32 条消息和 64 次输入状态推送。
- 每种后端均通过 3 轮 Reactor 重启和 2 轮网关重启，NATS 还通过 2 轮 broker 重启与消息持久化检查。
- 另用临时账号建群，通过 [WSS 命令行探针](../validation/wss-smoke.mjs)重新登录，两次均列出 1 个群。用 `SIGUSR1` 请求新快照并核对 [JSON 与 Prometheus 输出](../tools/gateway-health.mjs)。单 Worker 和双 Worker 下，每个 Worker 都有 4/4 条就绪路由。

[混合 IM 测量](../validation/wss-mixed-im.mjs)每方向取 100 条消息，包含本机 HTTP 代理、SQLite 落库、发送者回复和三个群成员的推送。下表单位为毫秒。脚本检查每组中位数低于 8 毫秒，p99 用于观察尾部延迟。

| 后端 | Worker 数 | Raw → WSS 中位数 / p99 | WSS → Raw 中位数 / p99 |
| --- | ---: | ---: | ---: |
| Direct | 1 | 0.923 / 2.050 | 0.634 / 1.041 |
| Direct | 2 | 1.924 / 5.253 | 1.012 / 2.619 |
| NATS | 1 | 1.122 / 3.644 | 0.936 / 1.833 |
| NATS | 2 | 4.563 / 47.979 | 3.683 / 11.980 |

### 双 Worker 延迟复核

上表 NATS 双 Worker 的 Raw → WSS p99 达到 47.979 毫秒。单独重启同配置的演示环境并运行 `node validation/wss-mixed-im.mjs --latency` 时，第一次 Raw → WSS 中位数为 10.327 毫秒，p99 为 31.274 毫秒。脚本按 8 毫秒门槛报错并退出，未采到反向数据。随后读取的 8 核主机一分钟平均负载为 10.98。该次失败单独记录。

为检查变化是否稳定，使用同一份配置模板、权限、客户端、Go Reactor 和测试脚本，替换网关的 ReleaseSafe 可执行文件。基线网关的 167 个构建和源码文件逐一核对过 `3327204`。Direct 和 NATS 分别按当前版、基线、基线、当前版启动双 Worker，每次使用新的临时数据库并连续执行 3 轮延迟探针。24 轮均通过，没有修改判定门槛。

| 后端 | 版本 | Raw → WSS 各轮中位数范围（毫秒） | WSS → Raw 各轮中位数范围（毫秒） | Raw → WSS 最高一轮 p99（毫秒） |
| --- | --- | ---: | ---: | ---: |
| Direct | `3327204` | 1.392–2.055 | 0.774–1.117 | 48.695 |
| Direct | 当前版 | 1.222–1.681 | 0.766–0.984 | 44.959 |
| NATS | `3327204` | 1.103–1.518 | 0.746–0.839 | 19.685 |
| NATS | 当前版 | 1.142–1.574 | 0.774–0.969 | 10.801 |

临时驱动的独立线程每隔 2 毫秒读取一次单调时钟。Direct 两版出现最高 p99 的对应轮次中，采样的最长间隔分别为 49.658 和 34.761 毫秒。统计只关联到轮次，没有对齐到每一条消息。两版都观察到了较高的尾延迟，现有数据无法确定首次 NATS 超限的原因。

另外仅用本轮 NATS 网关，在临时配置中按 10、250、250、10 毫秒的顺序设置 `runtime.backend_poll_interval_ms`。双 Worker 每次启动后运行 3 轮相同的探针，共 12 轮全部通过。间隔为 10 毫秒时，Raw → WSS 各轮中位数为 1.512–2.024 毫秒，WSS → Raw 为 0.928–1.410 毫秒。间隔为 250 毫秒时，分别为 1.505–1.924 和 0.922–1.492 毫秒，未观察到回复等待下一次维护的现象。

最后按原流程启动 `./run-im-demo.sh --no-open --workers 2 --nats`，用临时运行目录和新数据库连续复跑 5 轮，均通过。Raw → WSS 各轮中位数为 3.858–4.459 毫秒，WSS → Raw 为 0.988–4.074 毫秒。各轮 p99 分别为 10.310–13.415 和 6.503–27.905 毫秒。保留测试原有的 8 毫秒中位数门槛。

## 推送与交换收尾复验

2026-12-31 在 Apple Silicon Mac 上复跑。对应问题和测试入口见 [AUDIT-052 至 AUDIT-059](code_audit.md#2026-12-31-推送与交换收尾复核)。使用 Zig 0.16.0 和 Go 1.27.4，协议版本及 C ABI 保持不变。

- `./validation/run-core-tests.sh Debug` 和 `./validation/run-core-tests.sh ReleaseSafe` 的 Zig 用例各通过 477/477，包含独立 Go Reactor 和使用临时证书的 Peer 联调。
- 新增的 Direct 回环用例在没有下一次网关时钟推进的条件下解除背压。网关读完首个 4,096 字节窗口并恢复额度后，只运行后端事件循环。后端累计发送量从 4,096 增至 8,192 字节。另一组测试分别检查主动推送的空 FIN、一次回报、OPEN 前后 RESET，以及连接关闭后只上报一次故障。
- 两种构建均通过 Go vet、集成竞态检查和 C 宿主测试，动态库导出的 18 个函数与头文件一致。另跑 `go -C validation/sdk test -race -count=3 ./...`，三轮均通过。
- `./validation/run-nats-regression.sh` 在本机真实 NATS 上通过，包含证书与凭据、超额推送后的配额恢复、半关闭、路由热加载和断线。

## 表操作与回归

2026-12-31 在 macOS arm64 上测量。对照组为本轮开始时的源码快照，包含 `3327204` 之后已存在的未提交修改。两组采用同一份场景，仅适配接口差异。用 Zig 0.16.0 的 ReleaseSafe 预编译，在本机交替运行，每组启动 5 个进程，取各次进程中位数的中位数。测试仅测内存中的表操作，不含网络和传输回调。改动与单测入口见 [AUDIT-060 至 AUDIT-065](code_audit.md#2026-12-31-冗余代码复核)。

### 在途请求

运行 `zig run src/bench_inflight.zig -OReleaseSafe`。每个场景预热 4 轮，采样 51 轮。每轮使用 16,384 条路由，两组的过期场景都计入下一次截止时间计算，并验证摘除数量和新截止时间。

| 场景 | 改动前 | 改动后 |
| --- | ---: | ---: |
| 全部过期 | 376.958 µs | 379.375 µs |
| 隔条过期 | 310.000 µs | 308.500 µs |
| 仅一条过期 | 18.791 µs | 11.916 µs |
| 活动刷新后旧提示到期，无条目过期 | 18.792 µs | 11.875 µs |
| 依次登记、查找并完成全部路由 | 1,268.416 µs | 1,270.166 µs |

仅一条过期和旧提示提前到达时，绝大部分条目仍存活。把下一次截止时间计算放入摘除遍历后，两组耗时分别减少约 36.6% 和 36.8%。全部过期时没有存活项可供第二次扫描，前后差异在 1% 内。到期扫描仍与当前条目数成正比。

### L4 回程表

运行 `zig run src/bench_return_path.zig -OReleaseSafe`。每个场景预热 2 轮，采样 13 轮。每张表容量 4,096 项，使用回环 IPv4 地址和不同端口。初始化、场景准备和事后检查在计时区间之外。表中时间均为整批耗时。

| 场景 | 改动前 | 改动后 |
| --- | ---: | ---: |
| 插入 4,096 个新地址 | 39.383 ms | 0.094 ms |
| 满表且全有效，替换 256 个地址 | 11.377 ms | 3.360 ms |
| 满表且全过期，重新填入 4,096 个地址 | 40.942 ms | 1.048 ms |
| 刷新 4,096 个现有地址 | 137.458 µs | 118.875 µs |
| 分散查询 4,096 个现有地址 | 118.500 µs | 97.125 µs |
| 分散查询 4,096 个不存在的地址 | 114.416 µs | 104.333 µs |
| 轮换 67,584 个地址后再次查询 4,096 个不存在的地址 | 32.906 ms | 0.151 ms |

试过采用紧凑数组保存回程记录，满表替换更快，但分散查询开销升高。最终保留 `AutoHashMap`。有空位时直接写入，满表插入新地址时一次遍历最多回收 64 条过期记录，无过期记录时淘汰最旧项。查询始终检查超时。本次配置下每累计删除 4,096 项原地整理一次，控制删除标记的积累。满表持续替换有效地址时仍需逐次寻找最旧项。

最后一行只计换址后的查询。为核对写入成本，另用临时计时程序复用相同的 12 组地址和换址顺序，预先填满 4,096 项，再计时 67,584 对删除和写入。两版交替运行各 5 次，整批中位数从 2,275.732 ms 降至 5.870 ms。原地整理的代价集中在达到阈值的那一对操作。单独计时每轮的 16 个阈值位置，进程内取中位数后再取 5 次中位数，从 37.667 µs 增至 90.875 µs。新版 80 个阈值样本中的最大值为 214.417 µs。

### 验证范围

使用 Go 1.27.4、Node.js 24.22.3、Electron 41.0.4 和 Core NATS 2.15.4。本轮只验证 macOS 原生环境，保持 `lyune/2`、`lyune.v2` 和 C ABI v1。

- `./validation/run-core-tests.sh Debug` 和 `./validation/run-core-tests.sh ReleaseSafe` 各通过 487/487 项 Zig 测试，包含本机 Go Reactor 和临时证书的 Peer 联调。架构检查覆盖 159 个 Zig 文件和 8 个 Go 包边界。两次各通过 6 项健康检查、Go vet、集成竞态检测及 C 宿主测试。动态库与头文件的 18 个导出函数一致。
- `./validation/run-nats-regression.sh` 使用本机真实 NATS，证书与凭据两套场景均通过。
- `./validation/run-client-sdk-im.sh` 及其 `--nats` 模式分别通过 8 项 Node 测试和 Go、Node、Electron 的真实 IM 验收。Direct 还通过 Go 和原生客户端的房间互通，以及热加载拒绝异常配置后保留旧路由、追加新域的测试。
- [成员基准](../src/bench_membership.zig) 使用本机 UDP 和 5 个节点，主动离开与静默失联分别运行 21 轮。加入时间中位数分别为 54.1 ms 和 53.6 ms，离开与失联检测中位数分别为 3.0 ms 和 448.6 ms。

### 混合群聊与故障恢复

使用 `./validation/run-im-regression.sh --full` 和 `./validation/run-im-regression.sh --full --nats`，各自设置 `ELECTRON_BIN` 并使用新建的 SQLite 文件。两套完整流程均已通过。Direct 另有一次在延迟检查时退出，下节保留失败数据。两套都验证了 64 个 WSS 会话达到上限后拒绝下一条连接、慢读期间写入 1,200 条消息、活跃流持续 120 秒而同连接静默流超时，以及两个 Chromium 窗口中的双向推送和重新登录。

表中每个方向串行发送 100 条消息，计时覆盖发送回执和三个接收端的推送。数据取自 Direct 的整套复跑和 NATS 的整套验证。

| 后端 | Worker 数 | Raw → WSS 中位数 / p99（ms） | WSS → Raw 中位数 / p99（ms） |
| --- | ---: | ---: | ---: |
| Direct | 1 | 3.248 / 8.931 | 2.118 / 6.274 |
| Direct | 2 | 1.201 / 3.473 | 0.785 / 2.318 |
| NATS | 1 | 1.269 / 3.205 | 0.822 / 6.684 |
| NATS | 2 | 1.496 / 3.381 | 1.027 / 2.919 |

两套混合负载分别包含 8 个用户、32 条持久化消息、64 次输入提示和 32 次查询。每套重启 Reactor 3 次、网关 2 次，NATS 另重启代理 2 次，均恢复。新增推送匹配测试后单独复跑 `node --test validation/wss-cancellation.test.mjs validation/web-client/im.test.mjs`，42/42 通过。

### Direct 双 Worker 延迟复核

本轮较早的一次整套 Direct 验收中，双 Worker 的 Raw → WSS 与 WSS → Raw 中位数为 7.696 和 5.859 ms。随后一次整套验证在双 Worker 下遇到 Raw → WSS 中位数 8.901 ms（p95 15.580 ms、p99 19.745 ms），触发 8 ms 门槛并退出，没有反向样本。该轮三名客户端均在 Worker 1。发送回执和三人推送的消息 ID 一致。核对保留的临时数据库，群内 3 条功能消息和 100 条计时消息各自只出现一次，ID 从 4 至 106 连续。

为区分网关、探针和维护时钟的影响，固定本机 Go Reactor 与本轮客户端代理，使用临时数据库和两个 Worker。新旧网关和探针分别取自本轮工作区和本轮开始时的快照。各组交替顺序和每方向每轮 100 条消息的中位数范围如下。

| 条件 | 网关 | 轮次 | Raw → WSS（ms） | WSS → Raw（ms） |
| --- | --- | ---: | ---: | ---: |
| 仅混合群聊 | 改动前 | 8 | 4.675–6.981 | 3.351–7.367 |
| 仅混合群聊 | 改动后 | 8 | 2.211–7.030 | 1.414–6.030 |
| 先运行 React 双窗口 | 改动前 | 6 | 1.603–3.865 | 0.880–1.949 |
| 先运行 React 双窗口 | 改动后 | 6 | 1.182–3.369 | 0.825–1.661 |
| 维护周期 10 ms | 改动后 | 6 | 2.220–4.689 | 1.455–3.496 |
| 维护周期 250 ms | 改动后 | 6 | 1.588–3.189 | 1.148–2.967 |

仅混合群聊时按新、旧、旧、新启动网关，每次按新、旧、旧、新运行探针。带 React 时反转网关启动顺序，每次运行新、旧和临时分段计时探针。最后一组按 10、250、250、10 ms 配置维护周期，每次运行新版、分段计时、新版探针。分段计时分别记录回执和三端推送完成的时间，沿用相同的整条消息门槛。

40 轮均通过。逐库核对 8,000 条计时消息，各群每个方向均有 100 条，内容无重复。调长维护周期后未观察到回复等待下一次维护的现象。各轮也包含本机调度、HTTP 桥、SQLite 写入和三端收取的时间。这些结果没有确定首次超限的原因，也无法保证每次运行都低于门槛。

### 游戏房间与时钟对照

`./validation/run-game-regression.sh` 通过并发准入、四 Worker 准入、SDK 数据报和后端唤醒测试。在维护周期 250 ms 时，24 次回显的中位数为 250.333 µs，p95 为 491.375 µs。

20 人房间使用一个网关 Worker，Go 压测程序和后端共用 `GOMAXPROCS=2`，目标频率 60 Hz。每种模式各投递 228,000 次。缺失、乱序和重复均为 0。时限为一帧，超期与缺失之和的上限为 1%。

| 发包方式 | 实际频率 | 超期数 | 超期率 | p99 |
| --- | ---: | ---: | ---: | ---: |
| 同帧 | 59.77 Hz | 2,265 | 0.993% | 16.454 ms |
| 错开 | 59.70 Hz | 102 | 0.045% | 2.834 ms |

同帧结果接近上限。使用同一份 Go 测试程序和 `-test.run='^TestRoom$/^burst$' -observe-clock`，按新、旧、旧、新交替启动网关。四组超期率依次为 0.474%、0%、0.192%、0%，均无缺失、重复或乱序。两组出现超期的消息分别为 1,080 和 437 条。它们从发送起算的一帧时间窗口都与[独立时钟](../validation/client-agent/game/clock_test.go)至少 8 ms 的采样间隔重叠。首次同帧测量未启用该探针。重叠本身不能判定停顿发生在哪个进程。

### 最大帧与背压复核

按[资源测试命令](resource_validation.md#复测命令)运行 ReleaseSafe 网关。首次最大帧测试完成了 30 轮，在第 31 轮开流时达到测试内部的 120 秒截止时间。已完成的 30 轮均通过残帧、回复和 FIN 校验。没有调整超时时间。使用同一个 Go 测试程序，按旧、新、新、旧切换网关，每组运行 4 轮，分别用时 9.24、9.12、7.98、8.28 秒。

原参数完整复跑用时 110.08 秒。64 个认证响应均等待 FIN 后准入。32 轮共完成 32,768 个最大帧业务请求，每轮同时保留 1,024 个残帧，补齐后残帧、待认证和在途路由都归零。68 份阶段快照均通过检查。网关就绪时 RSS 为 31.59 MiB，第 8、16、24、32 轮完成后依次为 138.61、143.42、147.70、147.92 MiB，最高采样值为 164.03 MiB。采样值不包含采样点之间的瞬时峰值。

另做了一组 32 轮对照，仅对同一进程中的 Go 压测端和后端设置 `GOMAXPROCS=2`，网关仍使用一个 Worker。两个版本均未能在 120 秒内完成。改动前完成 21 轮，在第 22 轮读回复时超时。改动后完成 24 轮，在第 25 轮写入时超时。两版都正常发出 64 条离线事件。

临时程序用单调时钟记录相邻资源快照日志的输出间隔。已完成轮次从持有残帧到补齐全部请求并收到回复和 FIN 的间隔中位数，改动前为 4.774 秒，改动后为 4.239 秒，包含采样时的 250 ms 等待。此阶段串行等待 1,024 次请求的完成，涉及客户端、网关和后端。只凭这组数据无法确定首次超时的原因，也不能保证高负载时每次都能在时限内完成。

5 轮 `TestServiceBackpressure` 均在 Go 竞态检测下通过。暂停时请求方向已发送 999,985–1,278,930 字节，响应方向已发送 1,262,239–1,283,180 字节。每次都在慢流恢复前完成同一连接上的另一条交换，恢复后逐字节核对 6,292,992 字节的 DATA。

## 流终止与授权过期回归

2027-01-01 在本机 macOS arm64 上复测。基线使用本轮动手前的工作区，包含上一轮未提交的重构。修复项见 [AUDIT-066 至 AUDIT-070](code_audit.md#2027-01-01-流终止与准入时效)。

### 流与绑定

- 修复前，已有 Debug 测试全部通过。补充测试后，空流和仅 DATA 的流在 Raw QUIC、WSS 上都等不到返回方向结束。另有 5 个 Worker 用例复现准入过期后仍投递、继续写尾帧或使用通道的问题。
- [回环用例](../validation/client-agent/backend_halfclose_loopback_test.go)在 Raw QUIC 保留两条低编号流，先完成 256 次心跳，再分别发送 FIN 和 RESET。两条流都收到复位，同连接下一次心跳成功。WSS 空流同样复位。[WSS 负例](../validation/wss-negative.mjs)在流号 0 和 4096 分别提前结束输入，再尝试复用 0，验证截断帧和 RESET 两种情况都得到关闭码 1002。
- [Go WSS 顺序测试](../validation/sdk/internal/wss/stream_test.go)所在包在 `-race -shuffle=on` 下运行 30 轮，客户端包运行 3 轮。全部通过。[HTTP 代理](../validation/client-agent/internal/agent/server_test.go)拒绝 `null`、第二个对象、尾随垃圾和超出 1 MiB 的请求，恰好等于上限的合法请求进入业务处理。
- 另用临时 Go 测试连接本机真实网关。每种传输各完成 20 批，每批 48 条提前结束的流，批间心跳均成功。先取消读取再上传两段数据，后端收到的字节与原请求一致。WSS 另测暂缓业务回复，完成 260 次心跳后发送迟到 RESET 或重复 FIN，3 轮均保留原回复。
- 临时授权对照使用 1 秒和永不过期两种授权。旧版在 1.1 秒后仍向两名用户投递。修复后轮换 Raw QUIC 和 WSS 作为过期目标，分别运行 3 轮。有效期内、过期后、重新认证后三次实际接收人数依次为 2、1、2。过期时只有该目标出现在不可达回报中。
- 可选认证域使用真实后端建立两人组。Raw QUIC 和 WSS 分别作为过期方运行一轮。到期前两人均收到数据报，到期后仅有效目标收到。旧通道无法上行，重新绑定返回 `authentication required`。重新认证后，个人推送恢复，绑定旧组返回 `not a member`。

### 最大帧复测

使用 [资源验证命令](resource_validation.md#复测命令)和原有 120 秒时限。每次执行 32 轮，每轮 1,024 条最大帧请求，核对完整响应和 FIN。每次均通过 68 次状态采样，每轮结束时在途业务、认证等待、残帧计数均为 0。

| ReleaseSafe 网关 | Go 压测端和后端 | 完成时间 | 网关最高采样 RSS |
| --- | --- | ---: | ---: |
| 本轮改动前 | `GOMAXPROCS=2` | 53.83 秒 | 131.22 MiB |
| 首次修复流与绑定后 | 默认 | 57.87 秒 | 127.31 MiB |
| 统一终止流程后 | `GOMAXPROCS=2` | 53.66 秒 | 131.27 MiB |
| 最终复跑 | 默认 | 57.08 秒 | 127.22 MiB |

两次限制 Go 并发度的复测均未重现上轮超时。单次对照不足以判断性能变化，超时原因仍未确定。

[双向背压测试](../validation/client-agent/service_backpressure_test.go)开启竞态检查执行 5 轮。6,292,992 字节的上传和回复分别在发送 1,262,454–1,262,460 字节、999,985–1,267,283 字节后暂停。每轮都验证慢流暂停期间同一连接上的其他请求能够完成，恢复读取后完整收尾。

### 核心与双后端复测

使用 Zig 0.16.0、Go 1.27.4、Node 24.22.3、Electron 41.0.4 与 nats-server 2.15.4。所有数据库和凭据均为本地测试用。未在 Linux 或公网验证。

- [核心脚本](../validation/run-core-tests.sh) 的 Debug、ReleaseSafe 各通过 487/487。包括真实 Reactor、Peer、Go vet、竞态检查、18 个 C ABI 导出和 C 程序调用。另对 Go 工作区的普通测试启用 `-race -shuffle=on -cpu=1,4 -count=2`，均通过。
- [真实 NATS](../validation/run-nats-regression.sh) 通过，覆盖 mTLS、凭据变更、混合后端、最大帧、半关流、背压和独立推送。[SDK 互通](../validation/run-client-sdk-im.sh)分别通过 Direct 与 NATS 模式，覆盖 Go、Node、Electron。Direct 另测 Go 与原生客户端的频道数据报及流式组播。
- [完整 IM 脚本](../validation/run-im-regression.sh) 分别传入 `--full` 和 `--full --nats`。两轮均通过 42 项前端测试、64/65 连接容量、16 类 WSS 负例、1,200 条大消息慢消费者隔离、两个 Chromium 窗口交互、断线补偿与在线状态检查。每轮 8 个用户发出 32 条消息、64 条输入状态和 32 次查询，持久化消息 32 条。3 次 Reactor 和 2 次网关重启后均恢复。
- 下表的群聊延迟为 Raw QUIC 到 WSS、WSS 到 Raw QUIC 的两个中位数，每方向各 100 个样本。原有门槛为每个方向均小于 8 毫秒。

| 后端 | 单 Worker 双向中位数（毫秒） | 双 Worker 双向中位数（毫秒） | 活跃长流 / 静默流结束（秒） |
| --- | ---: | ---: | ---: |
| Direct | 1.187 / 0.729 | 1.637 / 0.932 | 120.008 / 60.007 |
| NATS | 1.305 / 0.833 | 1.523 / 1.005 | 120.003 / 60.013 |

### 频道数据报

[游戏房间脚本](../validation/run-game-regression.sh)按默认设置运行，单 Worker、20 人、每人 600 次更新，Go 端 `GOMAXPROCS=2`。集中发送和错峰发送各预期 228,000 份投递，两种模式的丢失、超期、乱序和重复均为 0。两种模式的 p99 分别为 4.756 和 1.041 毫秒。单 Worker 和四 Worker 并发入场均通过。结果限于本机回环。

### 表操作和成员收敛复测

使用 ReleaseSafe 运行仓库已有的三个基准。结果仅用于复核，测试范围见[表操作与回归](#表操作与回归)和[资源验证](resource_validation.md)。

- [在途表](../src/bench_inflight.zig)每轮 16,384 条路由，三次独立运行各采样 51 轮。全部过期时的中位数依次为 629.625、383.417、388.584 微秒，仅测表内摘除和下一次截止时间计算。表实现与本轮开始时相同。
- [L4 回程表](../src/bench_return_path.zig)完成填表、替换、过期回收、刷新、命中和未命中检查。
- [成员表](../src/bench_membership.zig)完成并发读写的一致性检查。五个本机节点各进行 21 轮主动离开和静默离线测试。离开收敛时间中位数分别为 3.022 毫秒和 403.828 毫秒。

## 生产故障模拟

2027-01-01 在 macOS arm64 上用本轮修改前的工作区快照作对照。使用 Zig 0.16.0、Go 1.27.4、Core NATS 2.15.4、Node.js 24.22.3 和 Electron 41.0.4。故障用临时 Go 测试和 Zig UDP 接收端注入。测试证书、用户、配置和数据库相互隔离。代码修复和仓库内的固定回归见 [AUDIT-071 至 AUDIT-078](code_audit.md#2027-01-01-生产故障模拟)。

### 单机与后端

| 场景 | 复现条件和观察 |
| --- | --- |
| 静默链路 | Direct 超时设为 1 秒。客户端保持心跳，后端不发送业务消息，修复前约 4 秒内额外重连了 2 次。修复后未发生额外重连，两个路由都就绪，后端推送可达。Peer 在 1 秒超时下连续跨过三个空闲周期，首条推送可达。 |
| WSS 停读 | 限 1 个 WSS 槽位，队列 2 MiB，推送 30 条各 60,000 字节。分别触发踢出、客户端 Close 和非法文本帧。此前 3.2 秒后仍无法回收。设置 600 毫秒时限后，约 0.7 秒观察到槽位释放。另一条 Raw 连接仍能心跳，新连接可登录，旧令牌不能踢掉新连接。 |
| 集中取消 | 8 个混合客户端每轮 96 条服务流，共 10 轮。交替取消未完成上传和放弃响应，后一种情况下允许后端完成。在途路由、交换、残帧与接收槽归零，原连接继续请求。 |
| Direct 中断 | 每轮读完 64 个响应首段后，显式关闭后端或停止 UDP 收发，各 6 轮。768 条半截回复均以错误结束，未误判成功。路由恢复后，原客户端收到新请求的完整回复。 |
| NATS 重启 | 双租户、双副本，分别用双向 TLS 和双向 TLS 加用户凭据各重启 5 次。每轮中断 24 个已返回首段的请求。240 个旧请求未重放，旧推送路径失效，队列回到零，两个租户的 Direct 请求仍正常。 |
| 带载重载 | 双 Worker，48 个客户端混合发起请求和心跳，穿插 112 次六人多帧推送与 39 次重载。其中新增路由 1 次、幂等 19 次、拒绝删除 10 次、拒绝无效配置 9 次。约 99 秒后最后一次采样记录 58,436 次回显校验，错误 0 次。另用默认 256 KiB 的 WSS 队列和 128 个客户端执行 32 次六人推送，约 28 秒后最后一次采样记录 44,249 次回显，错误 0 次。 |
| 进程排空 | 16 个响应已开始时发送 SIGTERM。就绪标记变为 false，新 Raw QUIC 和 WSS 连接均被拒绝，原响应可以完成。主动断开后进程正常退出，保持连接时约 3.5 秒按配置强制结束。 |

### 集群与滚动替换

- **成员管理**使用原始 ReleaseSafe 构建，关闭 Peer 数据面，三个独立进程通过真实 UDP 通信。暂停一端，其余两端将其移出有效成员。恢复后一次采样约 67 毫秒重回全员可用。另用 3 和 6 个进程分别完成 8 和 5 次正常退出与重新加入。直接监听 1、6、24、32、80 个 UDP 接收端，逐个验证退出事件。32 目标的固定用例从 24 个直接通知含 `left` 变为 32 个。
- 在**原始 Peer 监听端口**上，用单个 Worker 同时接入 64 条 mTLS 链路，客户端限额设为 1。缺少证书、非集群证书和第 65 条连接均被拒绝。逐条确认之前的连接仍能推送，释放其中一条后新连接成功补位。5 轮共核对 645 次投递，每轮结束时入站数归零，原客户端可用。
- 在相同 IP 上配置另一个成员端口，统一的 Peer 端口导致网关**误连本机**。此前常驻节点把自己的连接当作远端，3 次测试中每次都重复投递。修复后 5 轮 ReleaseSafe 测试均只收到一份广播，错误目标没有进入就绪状态。
- **多进程 Peer 数据面**使用同机两个或三个进程、独立集群证书和真实 QUIC。各节点共用一个回环 IP，仅临时构建副本将远端 Peer 端口映射到该成员 gossip 端口加一。仓库中仍使用统一的 `peer_port`。测试不覆盖跨主机转发隧道、内核分流和实际生产网络。
- 在 286,000 字节的跨节点群发中途**暂停接收进程**约 10 秒，直至另一端将其移出有效成员。恢复进程后再发送剩余部分。连续 3 轮两端都收到完整内容，原有 Peer 链路未重新握手。
- **同版本重启**覆盖两个节点，分别强制终止和正常退出各 6 次。最终复测首条实际消息恢复用时约 55–693 毫秒和 318–1,361 毫秒。延迟启动后在相同地址连续启动对端 20 次，双向收发最慢 1.08 秒恢复，常驻端会话保持可用。三节点链式引导下，在 303,020 字节群发中途重启一个节点，其余两端收到完整内容，新连接没有收到旧流的尾帧。
- **小容量重启**测试把客户端上限设为 2，空闲超时设为 30 秒。修复前，对端第三次启动后，正向推送在约 297 毫秒恢复，反向链路 10 秒未就绪。仅把空闲超时改成 3 秒，反向恢复会周期性等待约 3.2 秒。修复后保留 30 秒超时。单 Worker 上限 2、双 Worker 上限 1，各连续启动 16 次，逐次核对双向消息和常驻会话。最终复测最慢分别为 1.093 和 1.114 秒。
- **握手分流**测试在两端各运行四个 Worker，空闲超时为 30 秒。修复前常驻节点前 64 次入站握手都落在 Worker 3，第 17 次启动对端后，反向建连等待超过 10 秒。修复后连续启动 28 次，四个 Worker 各接收 28 条连接，最终复测双向实际收包最慢 1.114 秒。另用 1 和 4 个 Worker 交换常驻端与重启端，各 10 次均完成双向收发。
- **双租户测试**在两个节点的域 7 和域 65534 中都使用用户 42 和群 9，Raw QUIC 和 WSS 交叉接入。单 Worker 三轮、四 Worker 八轮，共核对 704 次多帧收件。用户和群的消息没有串域或重复。异节点的踢出令牌按未受理回报。入群、退群仅在正确域的本节点回程上生效。
- **滚动替换**计时从停止旧节点开始，到接收端读到第一条新消息为止，每 200 毫秒尝试一次。旧版先启动时曾观测到认证 41 毫秒、消息恢复 30.17 秒。从源码副本构建本轮前后的两个版本。常规替换前，两版各运行一次无参数入口，再分别启动服务。旧版先启动的 8 次恢复用时约 36–44 毫秒。新版先启动再优雅替换旧节点的 6 次恢复用时约 320–328 毫秒。另有两次旧版进程在替换前未通过 10 秒预热门槛。为区分启动和替换，两次独立观察都让旧版先运行 1.3 秒。对端启动后，旧版分别等待约 28.38 和 28.86 秒才预热完成。随后替换旧节点，首条新消息分别用时约 40 和 36 毫秒。未升级的进程仍使用旧版拨号逻辑。常规预热限时维持 10 秒，替换后恢复限时维持 5 秒。
- 业务恢复以收件端实际收到正确内容为准。连接未就绪时可能拒绝投递，断开时的在途消息不会由网关自动补投。这些样本不代表生产恢复时限或恰好一次投递保证。

### 传输与会话隔离

- 回环 UDP 转发器为四个 Raw 客户端模拟**网络扰动**。每 37 个包丢弃一个，保留包延迟 4–9 毫秒，每九个包额外延迟 19 毫秒以制造乱序机会，每 59 个包复制一次。每轮在一条回复的首段后阻断该链路约 600 毫秒。普通 ReleaseSafe 构建复测三轮共处理 19,720 个包，丢弃 526 个、额外延迟 2,134 个、复制 328 个。短时阻断另丢弃 37 个包。三轮共 96 次大请求在后端各执行一次。每轮五个接收者都收齐 189,200 字节，独立的 WSS 客户端仍可心跳。
- **端口变化**测试使用两个 Worker，全程保留同一条客户端双向服务流。每轮把网关看到的 UDP 源端口切换 10 次，三轮共 30 次。每个新端口都收到实际回包，应用数据和推送一致，每轮后端只收到一个 OPEN。
- 为模拟**认证回复晚到**，让 16 个混合客户端在授权回复前退出。确认待认证条目归零，原有 8 个 WSS 名额全部复用后再放行旧回复。旧身份不可达，旧令牌全部被拒，16 个新身份均能收到自己的推送。连续 10 轮均通过，共验证 160 个旧令牌。
- **集中超时**测试让 16 个客户端保留 256 条已收到回复首段的双向流。等待约 60 秒后，256 条流在约 16 毫秒内集中超时。客户端和后端都收到中断，Raw 和 WSS 各有一条持续读写的流与静默流共用连接，均正常完成。所有客户端均能发起后续请求，在途、残帧和接收槽均归零。

### 回归命令与观测值

[核心脚本](../validation/run-core-tests.sh) 的 Debug 和 ReleaseSafe 构建各通过 489/489，包含需要真实 Go Reactor 的测试。Go 竞态检查和 C ABI 的 18 个导出检查通过。[NATS 回归](../validation/run-nats-regression.sh)、[客户端 SDK](../validation/run-client-sdk-im.sh) 及 [完整 IM](../validation/run-im-regression.sh) 的适用后端均通过。上述故障模拟使用额外的临时测试程序，不计入 489 项。

最后一次顺序执行完整 IM 回归时，每个方向采集 100 条，八组中位数都通过原有的 8 毫秒门槛。下表以毫秒为单位。Direct 单 Worker 的 WSS→Raw 样本仍出现 23.834 毫秒的 P99。

| 后端 | Worker 数 | Raw→WSS 中位数 | Raw→WSS P99 | WSS→Raw 中位数 | WSS→Raw P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct | 1 | 1.502 | 3.569 | 1.053 | 23.834 |
| Direct | 2 | 1.415 | 3.143 | 0.926 | 2.287 |
| NATS | 1 | 1.503 | 3.370 | 1.043 | 2.847 |
| NATS | 2 | 1.033 | 2.613 | 0.674 | 1.020 |

两种后端均通过双窗口 React IM、120 秒 WSS 长流和故障恢复。活跃流收齐 5 帧，同一连接上的静默流约 60 秒后独立取消，迟到数据被隔离，后续心跳成功。NATS 代理两次重启后，恢复并核对推送和持久化历史分别用时 1,027 和 1,029 毫秒。

- 并行编译期间，NATS 单 Worker 的 Raw→WSS 中位延迟曾为 9.263 毫秒，超过脚本原有的 8 毫秒门槛。独立运行同一完整回归时，单 Worker 两个方向分别为 1.624 和 0.952 毫秒，双 Worker 为 1.784 和 1.188 毫秒，各 100 条。单 Worker 另做五组独立测量，每个方向共 500 条。Raw→WSS 各组中位数为 1.446–1.675 毫秒，WSS→Raw 为 0.879–0.942 毫秒。未调整门槛。一次超限不足以确定根因。
- 完整 Direct IM 的单 Worker 样本中，Raw→WSS 中位数为 4.428 毫秒，P99 达到 63.864 毫秒。随后单独执行五组，每方向共 500 条。Raw→WSS 的每组中位数为 1.646–1.774 毫秒，WSS→Raw 为 1.059–1.220 毫秒。两方向的各组 P99 最高分别为 5.658 和 6.857 毫秒，未重现上一次的长尾。
- [游戏房间](../validation/run-game-regression.sh) 在 20 人、60 Hz 下分别执行突发与错峰两种发送方式。每组预期 228,000 次，缺失、重复和乱序均为零。首轮突发组 260 次超过一个 tick，占 0.114%，错峰组为零。最终复测两组都没有超过一个 tick 的投递，均通过默认 1% 门槛。
- [双向背压](../validation/client-agent/service_backpressure_test.go) 在竞态检查下连续通过 5 轮，两个方向均能恢复传输。标准[最大帧](../validation/client-agent/game/resource_test.go) 32 轮通过，用时 67.53 秒。第 21 轮后出现一次 RSS 上升，第 32 轮结束时为 153.27 MiB。最终构建再跑 32 轮，用时 51.11 秒，结束时 RSS 为 121.14 MiB，待认证和残帧计数均为零。双向背压在竞态检查下又通过 5 轮。
- 另起一个进程，用 Go 测试覆盖文件将测试程序的总时限从 120 秒延至 600 秒，每轮仍保持 1,024 个最大帧 OPEN 各缺最后一个字节。128 轮耗时 251.74 秒，131,072 条请求全部补齐并逐条核对回复及 FIN。每轮结束时残帧和待认证计数均为零。第 32、64、96、128 轮结束时 RSS 分别为 121.38、121.02、121.08、121.13 MiB。未观察到持续增长。两个进程的驻留内存有差异，采样不代表瞬时峰值。

## Linux 实机验证

2027-01-01，基线 `3327204` 加当时的工作树，对应网关源码 [`6c0a99e`](https://github.com/vkviyu/lyune-gateway/commit/6c0a99e5cdd4ded0483fc39f25dd045b8efb6676)。Mac 使用 Zig 0.16.0 交叉构建，远端在 Ubuntu 24.04 x86_64、Linux 6.8.0-49、4 vCPU 上运行。网关使用静态链接的 `x86_64-linux-musl` ReleaseSafe，二进制 SHA-256 为 `0e02582695e7a7c8c67cb3a2b3fc57e4998dc6d933f526b69d47007ee0b337b4`。正式配置、证书和业务后端沿用原版本。临时实例使用独立 SNI、临时账号和独立 SQLite 文件。测试期间业务数据库没有用于压测。

### 复现与回归

| 场景 | 观察与复测结果 |
| --- | --- |
| 回复背压 | 将 `runtime.backend_receive_slots_per_worker` 调至 32，暂停客户端读取，再恢复 6,292,992 字节回复。原实现可触发 `rejected_streams`。单槽时还曾在 6,291,441 字节处中断。最终版十档槽数各通过 5 轮，单槽另通过 60 轮。[双向背压](../validation/client-agent/service_backpressure_test.go)原用例连续 15 轮通过。 |
| 后端主动推送 | 仅修复服务回复时，32 槽推送 512,000 字节连续失败 12 次。限制主动流窗口后，拒收回执仍可打断两个分片的合并。见 [AUDIT-079 至 AUDIT-082](code_audit.md#2027-01-01-linux-实机故障复核)。 |
| 连续推送 | 槽数为 1、2、4、8、16、32、64、128、256、1,024。每档分别执行 SDK 正常推送与正文中途 `CancelRead(0)`，每种 500 次。共 10,000 次，两端 Raw QUIC 与 WSS 逐条比对正文，20 组结束时拒流、终止事件溢出、残留会话和占用槽数全部为零。另跑 168 轮独立进程推送，含 8 轮 1 MiB。 |
| 独占出站端口 | 两次失败分别表现为对端握手 4 条、本端就绪 3 条，以及一个节点的多域后端 16 条仅就绪 12 条。各自的同进程日志均有重复的临时端口。切换独占绑定后，197 个集群测试进程的 1,390 个出站套接字没有发现同进程端口重复。四 Worker 两组各 48 次启动和重建，接收端每组的握手分布均为 `[48, 48, 48, 48]`。 |
| Linux 内核 | 跟踪测试进程的 `setsockopt` 和 `io_uring_setup`，四 Worker 共享入口，进程持有 4 个 io_uring 描述符。`SO_ATTACH_REUSEPORT_CBPF` 成功。另在 4 个回环 UDP socket 上将内核分流与 [C 实现](../src/io/reuseport.c)逐包对照，每个 Worker 命中 256 个长短头样本，3,584 个回退样本全部一致。 |
| 中断与恢复 | 同机不同回环地址运行独立网关进程，覆盖五节点暂停与重入、三节点群发中断与重启、多域同 ID、换端口、受控丢包和重排、Direct 静默与关闭、请求到期及排空。真实 Core NATS 两种凭据配置共重启 10 次，每次 24 个未完成请求各收尾一次。 |
| 混合负载 | 48 个客户端进行 32 轮混合收发，期间触发 13 次 SIGHUP，覆盖新增路由、无变更、移除路由和无效配置。末轮采样累计 16,955 次调用，无调用错误。最大帧连续 32 轮，每轮 1,024 条请求均归还残帧和认证状态。两组 20 人游戏房间共核对 456,000 次投递，无缺失、重复或乱序。 |

[核心回归脚本](../validation/run-core-tests.sh)在 Mac 的 Debug 和 ReleaseSafe 各通过 489 项，含真实 Reactor，另通过 Go vet、竞态检查和 C ABI。在 Linux 原生执行两个模式的 Zig 测试程序，每种模式 488 项通过，跳过 1 项仅适用于 kqueue 的[通知测试](../src/foundation/readiness.zig)。Linux glibc 主机实际加载新构建的客户端动态库并通过 [C ABI 检查](../validation/client-sdk-abi.c)。

Mac 另通过 [Direct 和 NATS 的完整 IM 回归](../validation/run-im-regression.sh)（`--full` 和 `--full --nats`）、[两种后端的 Go 与 Node 客户端验收](../validation/run-client-sdk-im.sh)和[真实 NATS 回归](../validation/run-nats-regression.sh)。本轮未启动可选的 Electron UI 测试。

### 公网链路

Mac 发起连接，Linux 网关和后端部署在同一台机器。QUIC 和 WSS 共用 8443，验证证书链、主机名、ALPN 和 WebSocket 子协议。四 Worker 测试结束后切回原有单 Worker 配置，核对运行文件、发布清单、两个后端路由和两种传输各 16 次心跳。

- 现役业务后端的独立副本在服务器回环跑 10 轮，公网跑 5 轮。每轮涉及两个临时账号，验证注册、双向私聊、发送端回推、3,999 字节 UTF-8 消息、断线期间的消息和恢复后的同步。
- [SQLite IM](../validation/reactor/examples/im-sqlite) 通过混合群聊、重连、在线状态与 8 人并发。32 条消息全部持久化，每位用户收到 32 条消息和 64 次输入提示，另完成 32 次查询。
- [WSS 长流](../validation/wss-long-stream.mjs)的静默流在 60,046 ms 被取消，活动流在 120,025 ms 内收到 5 段响应。迟到数据被隔离，同连接心跳正常。
- [混合群聊](../validation/wss-mixed-im.mjs)按两个方向各计时 100 条，含代理、数据库、发送回复和三端推送。Node 测试客户端默认合并小包时，Raw → WSS 与 WSS → Raw 的中位耗时为 18.1 和 67.1 ms。只切换 WSS 发送端的 `TCP_NODELAY`，三组各 50 条中位耗时依次为 70.5、29.6、70.0 ms。[测试客户端](../validation/support/wss-client.mjs)关闭小包合并后，再测两个方向为 17.5 和 28.8 ms。公网只记录观测值，本机 8 ms 门槛保持不变。

### 验证边界

Linux 实机部分使用一台主机运行网关、Peer 和后端。公网测量包含客户端到服务端的真实网络，集群和压力数据来自回环。未在生产网络上注入故障或修改全局 UDP 缓冲上限。高并发回环测试期间主机 UDP 接收缓冲丢包计数有增长，应用层完整性按每个场景逐条核验。数据不足以估计公网吞吐上限。跨主机后端、跨主机 Peer、`tc netem`、多机长测与 ARM64 Linux 原生执行仍待验证。

仓库保留确定性回归用例。槽位矩阵、进程重启与内核分流额外使用临时测试夹具。复查时沿用上述参数，在隔离环境运行，避免测试账号和消息写入业务数据库。

## Linux 单机五万在线

2027-01-01，腾讯云 4 vCPU、8 GB 单机。**50,000 个背景账号连续在线四小时，平均每秒发送 1,700 条私聊，全部收到提交确认、本人回推和对方收件。** 叠加 100 个 SDK 账号的私聊和群聊后，服务端在云盘上逐行核对了 24,650,800 条消息。十分钟附加轮单独建库，单独计时。

| 观察项 | 四小时主测 `main` | 十分钟附加轮 `disk` |
| --- | ---: | ---: |
| 背景在线账号数 | 50,000 | 50,000 |
| 背景平均发送速率 | 1,700 条/秒 | 2,000 条/秒 |
| 背景发送、确认、本人回推、对方收件各自计数 | 24,480,000 | 1,200,000 |
| SDK 额外发送 | 170,800 | 7,200 |
| 服务端云盘逐行核对 | 24,650,800 | 1,207,200 |
| 缺失 / 重复 / 字段不符 | 0 / 0 / 0 | 0 / 0 / 0 |
| SDK 收件库介质 | tmpfs | 同一块 ext4 云盘 |
| SDK 核对份数 / 应收份数，含本人回推 | 597,800 / 597,800 | 25,200 / 25,200 |
| 截止时背景在途 / 排空用时 | 13 条 / 10.650 ms | 29 条 / 15.613 ms |
| 计入排空的背景完成速率 | 1,699.9987 条/秒 | 1,999.9480 条/秒 |

[汇总及二进制摘要](../validation/results/linux-2027-01-01/summary.json) · [四小时分段](../validation/results/linux-2027-01-01/hours.csv) · [两轮分钟记录](../validation/results/linux-2027-01-01/minutes.csv) · [同机版本对照](#同机版本对照) · [容量与限制](#单机资源与容量)

### 负载与落库核验

- **部署。** Ubuntu 24.04、Linux 6.8、x86-64。网关源码对应 [`173a407`](https://github.com/vkviyu/lyune-gateway/commit/173a40787604f8f6cbaffa091ad4abe527858636)，使用 Zig 0.16.0 交叉构建 `x86_64-linux-musl` ReleaseSafe。两轮网关和后端二进制的 SHA-256 分别一致。网关与 Go 1.27.4 业务后端共用逻辑核 1、2，压测端使用逻辑核 3。所有连接走独立网络命名空间内的回环。每轮从已注册账号、消息为空的独立库开始，未切换线上服务。
- **配置。** `runtime.workers=2`，每个 Worker 设置 `listeners.quic.max_connections=27000`、`listeners.wss.max_connections_per_worker=256` 和 `cluster.message_queue_capacity=256`。QUIC 监听和 Direct 后端的空闲超时均为 120 秒。[生产示例](../config/production.example.json)只采用了双 Worker 和 256 槽交接配置，连接上限和超时见[配置说明](configuration.md)。
- **业务路径。** 经 Direct QUIC 访问独立的 `lyune-backend`，执行鉴权、成员检查、nonce 去重，SQLite 事务提交成功后才确认并推送。服务端两轮都使用 ext4 云盘、WAL、`synchronous=FULL` 和外键检查。写入有竞争时合并等待 8 ms，每批最多 64 条。数据库缓存 64 MiB，WAL 自动检查点为 1,536 页。该业务程序独立于本仓库的 [SQLite IM 示例](../validation/reactor/examples/im-sqlite)。
- **背景账号。** 每个账号独立使用 Linux UDP 套接字、QUIC/TLS 和应用认证。每秒最多建连 400 个，全部就绪后开始计时。25,000 对固定私聊搭档，伪随机选择发送人，每条正文 128 字节。每 90 秒心跳，每 2,400 秒重新认证。应用层不自动重连或重发。背景客户端逐条校验收发，不另设 5 万份收件库。
- **SDK 抽样。** 另有 50 个 Raw QUIC 和 50 个 WSS 账号，80 人立即登录，20 人延迟约 10 秒并同步。每人有一个私聊对象和四个五人群。私聊、群聊各占发送量的一半，合计峰值每秒 54 条。每人独立使用一个 SQLite 收件库，逐份提交。主测位于 `/dev/shm`，附加轮移到服务端所在云盘。
- **停服后对账。** 独立进程只读重开服务端库，检查 WAL、`quick_check` 和 `foreign_key_check`。按连续消息 ID 与确认记录逐条核对房间、发件人、nonce、正文和时间，独立重算背景消息。SDK 关闭并重新打开全部 100 份收件库核验。附加轮另由独立进程按 130 个房间的成员关系与服务端逐份比对。

主测在北京时间 18:13:32.935 至 22:13:32.935 连续执行，另计建连认证 128.081 秒。240 个分钟窗口的背景在线数均为 50,000，每小时各发出 6,120,000 条。每个账号至少发送和接收各 401 条。7,999,723 次定期心跳、299,994 次重新认证和 50,000 次收尾心跳均成功。

每分钟发出 101,999 至 102,001 条，四个小时末的背景在途数依次为 46、13、22、13。两轮截止后均未追加发送。以服务端事务内的 `sent_at` 分桶，主测单秒背景消息为 1,629 至 1,766 条，滚动 60 秒为 1,698.80 至 1,701.18 条/秒。该时间戳早于提交。**1,700 条/秒表示全程平均输入，不能据此保证每个自然秒的提交下限。**

### 收件时延

从客户端发起请求计时，单位为毫秒。背景用全程直方图计算分位数，SDK 按实际收件份数统计到单条提交返回。收件时延排除发件人回推。补收包含等待登录的时间。

| 轮次和计时终点 | 样本数 | 平均 | P99 | 最大 |
| --- | ---: | ---: | ---: | ---: |
| 主测，发送人收到服务端提交确认 | 24,480,000 | 17.25 | 51.90 | 204.70 |
| 主测，背景对方核验正文 | 24,480,000 | 17.63 | 53.10 | 214.68 |
| 主测，SDK 在线对方收件库提交 | 426,663 | 19.09 | 54.93 | 182.14 |
| 主测，SDK 延迟登录后补收 | 337 | 5,467.23 | 10,366.89 | 10,422.73 |
| 附加轮，背景对方核验正文 | 1,200,000 | 19.00 | 51.00 | 122.40 |
| 附加轮，SDK 在线对方云盘提交 | 17,663 | 23.10 | 55.47 | 73.33 |

主测 85,400 条私聊和 85,400 条群聊对应 427,000 份对方收件，再加 170,800 份本人回推，共 597,800 份。含延迟登录的对方收件平均耗时 23.39 ms，最大 10.423 秒。附加轮 18,000 份对方收件中同样有 337 份补收，平均耗时 129.11 ms，最大 10.689 秒。两轮的补收占比不同。

### 同机版本对照

单 Worker、200 人在线、128 字节正文。服务端写云盘，客户端在内存中核对收件。原版和优化版都使用相同的空消息库种子，按原版、优化版、优化版、原版的顺序测量。混合私聊每档 12 秒，其余每档 10 秒。表中斜线两侧为两次独立结果，详见[逐轮记录](../validation/results/linux-2027-01-01/control.csv)，已排除预热。

| 场景 | 指标 | 原版 | 优化版 |
| --- | --- | ---: | ---: |
| QUIC 与 WSS 混合私聊 600 条/秒 | 确认条数/秒，含排空 | 406.39 / 425.60 | 599.78 / 599.72 |
| 同上 | 对方收件 P99，ms | 1,030.44 / 986.79 | 16.06 / 17.15 |
| 64 人群聊 100 条/秒 | 其他 63 人全部收齐 P99，ms | 46.96 / 47.49 | 17.79 / 16.28 |
| WSS 私聊 200 条/秒 | 发送人回推 P50，ms | 43.30 / 42.95 | 8.86 / 7.07 |
| 同上 | 对方收件 P99，ms | 7.60 / 9.57 | 14.88 / 14.41 |

600 条/秒档每版共计划 14,400 条。原版因在途限制及排队有 4,225 条未发出，实际落库 10,175 条。优化版发完并核对了全部 14,400 条。**低负载 WSS 的本人回推加快，对方收件 P99 却上升。** 这组对照同时更换网关和业务后端，尚需单独改变合并等待时间才能判断其影响。

### 中断轮与复测

以下中断轮均独立计数。正式四小时从头连续运行。网关修改及回归入口见 [AUDIT-083 至 AUDIT-086](code_audit.md#2027-01-01-单机负载复核)。

| 观察到的问题 | 调整及复查 |
| --- | --- |
| SDK 抽样端 100 份内存盘收件库的 WAL 合计约 330 MiB，触及内存高水位后超时。 | 每库改用 32 页自动检查点、256 KiB 缓存，保留 FULL 同步。等量写入并重开自检后再长测。 |
| 约 28 分钟时写等待升高并出现积压。 | 调整业务批量提交和分段索引。启动后第 1,500 至 1,665 秒，整机写 IOPS 从 4,588.7 降至 2,611.9，减少 43.1%。随后第 1,668 至 1,688 秒平均写等待从 12.44 ms 降至 1.94 ms。Worker 数也有变化，见[分段对照](../validation/results/linux-2027-01-01/storage.csv)。 |
| 单 Worker 长测 145 个完整分钟后 UDP 接收缓冲错误骤增，SDK 超时。 | 同时段在枚举全部套接字，之前已有错误，原因尚未完全隔离。Linux QUIC 监听器在接收缓冲不足时请求 4 MiB，实际值受内核上限约束。正式轮使用双 Worker，改采网络汇总计数。 |
| 双 Worker 使用默认 16 槽应用消息队列时出现 46 次交接溢出，实际发生漏投。 | 生产示例及实测显式设置 256 槽。另一次 150 秒短测中依次暂停隔离网关 12、25、50 ms，核对 256,800 条入库消息和 6,300 份 SDK 收件，未观察到交接丢弃。 |

### 单机资源与容量

CPU 以一个逻辑核为 100%。服务端合计包括网关和业务后端。整机磁盘统计还包括其他进程，累计写入和数据库净增长分开核算。

| 指标 | 主测 | 附加轮 |
| --- | ---: | ---: |
| 服务端平均 CPU | 116.16% | 125.71% |
| 服务端合计 RSS 峰值 | 1,467.05 MiB | 1,460.36 MiB |
| 整机可用内存最低值 | 3,718.16 MiB | 4,044.57 MiB |
| 整机平均写 IOPS | 2,639.59 | 2,786.44 |
| 整机平均写速率 | 26.71 MiB/s | 30.09 MiB/s |
| 整机平均写等待 | 2.019 ms | 1.679 ms |

- 主测 480 组、附加轮 20 组双 Worker 快照均就绪，没有记录交接丢弃、拒绝推送或拒流。主测两个 Worker 客户端数峰值分别为 25,197 和 24,903。两轮收尾时在途路由均归零。
- 两轮均未观察到 UDP 收发缓冲错误。跨越计时终点的 5 秒采样区间内，`Udp:NoPorts` 分别增加 7 和 41，无法从汇总计数区分结束前后。完整性由收发和数据库对账独立判定。
- 主测服务端 cgroup 包含文件缓存，计费峰值约 3,300 MiB，`memory.events` 中 `high` 增加 2,004 次，未发生 OOM。配额评估需同时看进程 RSS 与文件缓存，见[排障顺序](operations.md#高负载时的排查顺序)。
- 四小时整机累计写入 375.42 GiB，最终业务库 6.433 GiB。按本轮每小时净增长约 1,642 MiB 线性推算，持续七天约需 **269 GiB**，超过测试机约 59 GiB 的系统盘。规划独立数据卷时还要预留 WAL、迁移与备份空间。七天数字仅为估算。

### 单机结果的适用范围

本轮只实测 Lyune。[OpenIM 官方《性能与可靠性报告》测试二](https://docs.openim.io/zh/docs/guides/operations/benchmark-results)公布了约四小时、五万在线、每秒约 1,700 条背景消息和 170,800 条抽样发送，抽样完整率为 100%。Lyune 达到了这些负载和完整性指标。官方抽样平均时延为 202 ms，最大 3,641 ms。Lyune 含补收的平均值较低，最大值较高。

OpenIM 使用 16 核 64 GB 服务器兼压力机及独立的 4 核 8 GB 抽样机，每人加入 0 至 20 个五人群。Lyune 在单机回环上使用单副本存储，每人固定加入四个五人群。两者均计时到对方持久化，主测抽样端均使用内存文件系统。官方未单列延迟登录补收的计时规则。组件、网络和群关系也有差异，不能据此推算整体性能倍数。

每秒 2,000 条仅验证了十分钟。公网容量、跨机复制、满载大库冷启动、完整保留周期的清理与宿主机断电均未覆盖。

### 从分钟记录复算

在仓库根目录用 Python 3 执行。分钟表统计各窗口内发生的事件，末尾在途另计。以下检查只依赖脱敏统计。独立压测程序、业务后端和原始数据库未随网关发布，仓库内的统计无法重放逐条查库。

```sh
python3 - <<'PY'
import csv
import json
from pathlib import Path

base = Path("validation/results/linux-2027-01-01")
runs = json.loads((base / "summary.json").read_text())
with (base / "minutes.csv").open(newline="") as stream:
    windows = list(csv.DictReader(stream))
for name, run in runs.items():
    rows = [w for w in windows if w["run"] == name]
    plan, sdk, db = run["plan"], run["sdk"], run["database"]
    assert len(rows) * 60 == plan["seconds"]
    assert all(int(w["minute"]) == i and int(w["online"]) == plan["users"]
               for i, w in enumerate(rows, 1))
    assert run["during_drain"]["sent"] == run["timing"]["post_window_dispatch"] == 0
    for key in ("sent", "ack", "receiver", "echo", "complete"):
        n = sum(int(w[key]) for w in rows)
        assert n == run["before_drain"][key]
        assert n + run["during_drain"][key] == run["background"][key] == plan["rate"] * plan["seconds"]
    assert sdk["direct"] + sdk["groups"] == sdk["sends"]
    assert sdk["direct"] * 2 + sdk["groups"] * 5 == sdk["expected"] == sdk["verified"]
    assert db["verified_rows"] == run["background"]["complete"] + sdk["sends"]
    assert db["missing"] == db["duplicates"] == db["mismatches"] == 0
    print(name, len(rows), db["verified_rows"], sdk["verified"])
PY
```

预期输出为 `main 240 24650800 597800` 和 `disk 10 1207200 25200`。

2027-01-02 在 macOS 使用同一份网关源码复跑 [Debug 和 ReleaseSafe](../validation/run-core-tests.sh)，各 489/489 通过。C ABI、Go vet、竞态检查、[真实 NATS](../validation/run-nats-regression.sh)和 [Direct 与 NATS 完整 IM 回归](../validation/run-im-regression.sh)通过，两个 IM 模式的 Node 测试各 42/42。未启动可选的 Electron UI。
