# 当前实现状态

> 2027-01-02 更新。项目处于开发与源码审计阶段，尚未发版。工具链固定为 Zig 0.16.0，详见 [评估记录](zig_0_17_migration.md)。

原始 Mac Raw QUIC 验证基线为 `425f2a6`，其后完成了 `TransportSession`、WSS 接入、逐流背压和接收过载隔离。本轮调整了 Linux QUIC 监听缓冲、WSS 小包发送、成功日志级别和双 Worker 生产模板。继续使用 `lyune/2`、`lyune.v2` 和 C ABI v1。实测范围见 [Linux 实机验证](validation.md#linux-实机验证)及[单机五万在线](validation.md#linux-单机五万在线)。实现入口见[模块地图](directory_design.md)，行为变化及复现用例见[审计记录](code_audit.md)。

## 1. 已形成闭环的能力

### 客户端与后端数据面

- [Core NATS](nats_transport.md) 和直连 QUIC 可按具名后端组合。NATS 的队列组选择请求副本，绑定后的 DATA、取消、独立下行与投递报告有各自的回程。丢失连接后网关终止旧交换，恢复订阅后只接收新请求。
- 需要应答的请求若尚未收到响应，后端不可用会返回明确错误。部分响应之后失败或超时会重置流，避免追加第二个 OPEN。

- Raw QUIC、Direct 后端和节点间链路复用同一套发包调度。套接字阻塞时暂停取包，每个套接字最多保留 1,024 个数据报，客户端队列记录深度、峰值和拒绝数。见[调度审计](game_regression.md)。
- Direct 在写入前推进已到期的 QUIC 连接。过期副本退出就绪状态。新请求可选其他就绪副本，进行中的流不会跨连接重放。

- `GatewayWorker` 管 libxev 和具体驱动，`DataPlane` 管会话、交换、路由及投递。`responses.zig` 负责回程分派，`exchange/submit.zig` 集中处理首次提交，`exchange/completion.zig` 处理取消、超时和故障。
- 认证服务最多返回一个 65,543 字节的完整帧，等待 FIN 后才准入。每连接最多保存 128 条残帧或早到的 STOP、接纳 64 个上行交换和加入 8 个网关组播组。三类额度独立计算。
- 客户端业务 I/O 已收口到类型擦除 `TransportSession`，同时提供保持既有线格式的 Raw QUIC adapter 和浏览器直连的 WSS adapter；
- WSS listener 使用 libxev TCP + OpenSSL 3.5.10、严格 HTTP Upgrade/Origin/Host-SNI、RFC 6455 framing、20 字节逻辑流 envelope 和单会话有界发送队列；
- OPEN/DATA 增量分帧、控制交换、QUIC DATAGRAM；
- OPEN 上显式 `response_mode=required|none`；无响应交换在接纳后只回空 FIN，后端响应被明确丢弃；
- `.service` buffered/streaming 请求与后端响应回程；
- 认证委托、`AuthContext`/`AuthGrant`、`dest_id` 绑定和准入 TTL；
- 后端主动 `.peer`/`.multicast` 推送、流式推送、投递回报。授权到期后立即停止使用旧绑定投递，维护扫描负责解绑。同一身份有效期内的续期保留接收资格。Direct、Peer 和本机交接按来源分别回收流和会话。见[推送与交换收尾复验](validation.md#推送与交换收尾复验)。
- client-initiated 与 Gateway-initiated 双向流的方向约束；应用单向流额度默认是 0；
- RESET_STREAM/STOP_SENDING 在客户端、Gateway、DirectTransport 之间按方向传播并精确清理 Exchange；
- 128 位带进程 incarnation 的 `conn_token`，连接级 online/offline、严格 sequence 与租约刷新；
- 后端的 `kick_off`、`join_group`、`leave_group` 支持同一节点内跨 Worker 交接。后端需通过各目标节点的回程分别下发。
- 业务、认证和生命周期请求发送前预留在途表空间。过期、会话关闭和副本故障共用逆序清理。到期扫描同时计算下一次截止时间。
- DirectTransport 副本连接、异步 DNS、退避重连；
- 每 Worker 按 TLS、ALPN、超时与拥塞配置分组复用 AsyncClient，各组共享后端接收槽位池，同时保持 ScopedRoute/realm 连接语义隔离。
- Worker 在本轮 I/O 回调结束后消费后端响应，写入客户端 `TransportSession` 后立即检查并发送已就绪的数据。后端连接失败会清理该连接上的普通请求、认证、推送残帧、等待 FIN 的记录和流式会话。
- Direct 内部流句柄增加到 96 位，保留完整的 QUIC 流号及副本代次。真实连接故障按副本逐项上报，应用 deadline 则只向对应 QUIC 流发送 RESET_STREAM/STOP_SENDING，不关闭承载其他交换的共享连接。

### SDK 和验证应用

- [原生 SDK](client_sdk.md) 的 Zig 会话独立管理上传和回复。C ABI v1 提供 18 个函数。Node/Electron 可以按整条消息、异步迭代器或底层事件使用，支持双工、增量推送、频道绑定和 DATAGRAM。
- [Go SDK](go_sdk.md) 支持 Raw QUIC、直连 WSS 和 QUIC 建连不可达时回退 WSS。两条链路共用认证、完整请求、双工流、推送和频道 API。断线后由应用重新认证、补历史，SDK 不重放业务消息。Reactor 支持单帧、限长聚合与流式处理。Direct 和 NATS 共用 `Peer` 的定向推送、组播、投递报告与连接控制。SQLite、账号和群聊逻辑留在 IM 示例。
- React 界面共用会话接口和房间状态逻辑。WSS 直连网关，Raw QUIC 通过 Go 代理。历史记录、发送回执和实时推送按消息编号去重。

### 多 Worker 与集群

- SWIM 的事件合并、探测、传播队列和分页同步可以单独检查。成员表通过原子载荷和版本号发布每槽一致副本，怀疑证据不跨 incarnation 复用。

- 12 字节 CID v1，包含 node_id、worker_id 与随机熵；
- Linux `SO_REUSEPORT` cBPF 分类和用户态本地交接兜底；
- SWIM、anti-entropy、Lifeguard、HMAC 双密钥、真实 UDP runner；
- direct、anycast、l4_lb 三种入口模型；
- HMAC、目标绑定、session/sequence 防重放的双向 forward tunnel；
- 应用消息跨 Worker 转投；
- `.peer` 跨节点按 HRW 选择 home 节点，节点内对全部 Worker 去重交接，兼容 WSS/TCP 与 macOS Raw QUIC 无法按 `dest_id` 迁移连接的事实；
- QUIC+mTLS peer listener 和出站 peer link；
- HRW affinity/broadcast、成员变更双查、宽限期后 rehome；
- 排空时各 Worker 共用一次 `left` 广播。首轮发送完成、失败或等待满 2 秒后停止新连接准入，再等待存量连接关闭或排空超时。

### 多 realm 与运行时配置

- TLS SNI → realm，未登记 SNI 在多 realm 模式下失败关闭；
- `(realm, dest_id)`、`ScopedRoute(realm, group, route_key)`、`(realm, group_id)` 隔离；
- 会话、组播成员边、inflight、后端接收槽位、应用消息队列的 realm 公平准入；
- 配额计数完整覆盖 `RealmId` 的 0–65535，稀疏高编号与热加载新增 realm 同样参与统计；每份计数表 256 KiB，当前六份配额合计每 Worker 1.5 MiB；
- 后端和 peer link 客户端证书能力；
- SIGHUP 重读配置，支持追加具名 backend、realm、SNI 别名和路由，已有绑定或策略变更需要重启；
- 各 Worker 分批预装新路由，也允许请求提前触发安装。NATS 按具名后端复用连接，注册表按作用域分别保存传输实例。

## 2. 已验证范围

2027-01-01 完成 [Linux 单机五万在线](validation.md#linux-单机五万在线)。同机双 Worker 网关经 Direct QUIC 连接独立的 SQLite 业务后端。四小时主测达到每秒 1,700 条的平均背景输入目标。附加轮将每秒输入提高到 2,000 条，并把 100 份 SDK 收件库也放上云盘，持续 10 分钟。两轮均逐条核对服务端库，收发、补收和入库记录一致。网关协议与 C ABI 保持不变。

[Linux 实机验证](validation.md#linux-实机验证)覆盖公网 Raw QUIC 和 WSS、原业务后端的隔离副本、单机多个独立网关进程。集群使用不同回环地址和同一 Peer 端口。此前 Mac 的[生产故障模拟](validation.md#生产故障模拟)通过测试副本映射 Peer 端口，另测了后端失联、停读、集中取消和配置重载。

在途表与 L4 测量、核心回归和端到端验证见[表操作与回归](validation.md#表操作与回归)。上一轮记录见[模块职责与执行流回归](validation.md#模块职责与执行流回归)和[接收队列与最大帧复验](resource_validation.md#接收队列与最大帧复验)。此前的[资源与运维回归](validation.md#资源与运维回归)保留了资源占用和运行诊断的基线。

此前的[交换与推送回归](validation.md#交换与推送回归)记录了在途表的耗时和内存对照、两种构建模式的核心测试、Direct 与 NATS 完整 IM 回归、客户端 SDK 互通和游戏数据报验收。该轮 Linux 结果仅涵盖交叉构建和导出检查。修复与复现入口见 [AUDIT-023 至 AUDIT-033](code_audit.md#2026-12-30-交换推送与资源回收)。

此前的[路由和传输契约复验](validation.md#路由和传输契约复验)记录了路由与传输的功能回归和内存变化。[DATAGRAM 延迟复核](validation.md#datagram-延迟复核) 的最后三轮全部通过。提交版和工作区版早先均出现错开发包超期率高于 1% 的样本。高编号节点投递、Direct 与 NATS 的就绪通知、断线恢复和流号校验见 [AUDIT-019 至 AUDIT-022](code_audit.md#2026-12-30-节点投递与后端就绪)。

[网关结构与推送回归](validation.md#网关结构与推送回归) 保留此前的测量。流式推送中途写入或转交失败时，网关会隔离漏帧的接收者，防止后续 EOF 把残缺内容标记为完整。相关回归见 [AUDIT-016 至 AUDIT-018](code_audit.md#2026-12-30-交换收尾与流式推送)。

[SDK 分层与端到端复验](validation.md#sdk-分层与端到端复验) 覆盖 Go、原生客户端、Node/Electron、两类后端及混合传输群聊，记录了 20 人房间首次未达标的样本与复测结果。

[Core NATS 后端回归](validation.md#core-nats-后端回归) 在 Mac 上覆盖双向 TLS、JWT 用户凭据与主题权限、两副本流亲和、跨域隔离、热加载、连接失效和 SQLite IM。Linux 实机另测了代理重启、积压请求收尾及 Direct 路由隔离。

[2026-12-20 调度回归](game_regression.md) 覆盖单 Worker 和四 Worker 共 10,000 次入场、真实房间广播、三人群聊、250 ms 维护周期、节点间 mTLS 和空闲边界。网关使用的 OpenSSL 版本、SDK 导出检查及交叉构建范围见[验证记录](validation.md)。

此前的组件化重构回归覆盖 Debug 与 ReleaseSafe、真实 Go Reactor、SDK、流半关闭、分片与失败隔离、浏览器双用户 IM 和多 realm。具体命令和证据见 [组件化重构回归](validation.md#组件化重构回归)。更早的记录保留在 [按 realm 认证与 IM 回归](validation.md#按-realm-认证与-im-回归) 与 [高编号配额修复](code_audit.md#8-已处理发现项)。

下列 Mac M0–M18 结果包含此前多轮实测。各轮运行范围分别记录，避免把一次重构回归算作重新执行过全部历史压力测试。

真实环境验证状态与仍未完成项：

- Mac 上真实浏览器 + 原生 QUIC client-agent → Gateway → Go Reactor/SQLite 的原始基线和 `TransportSession` Raw-only 回归 M0–M18 均通过；最新复跑覆盖 120 秒活跃长流与同连接静默流隔离、真实双用户群聊、混合 required/none/typing/推送/取消、Gateway/Reactor/agent 重启，以及持续负载后的 RSS/FD/SQLite 趋势；
- WSS 真实 Mac 自动化 M0–M18 已通过：网关 ping、三段流式 echo、请求结束前响应、32 并发、none、RESET/STOP、16 类实际网络负例、64/65 容量、断线历史补偿、同账号 presence、120 秒长流和 1200 条大消息慢消费者隔离均通过；双 Worker 修复了 HRW 首选 Worker 与 reuseport 实际所有者不一致造成的漏投；3 次 Reactor 与 2 次 Gateway 故障循环全部恢复且进程 incarnation 不复用；独立 30 批混合 soak 的 RSS 在第 10 批后平台化，三进程 FD 保持 `15/15/9`；
- [Linux 实机验证](validation.md#linux-实机验证)已覆盖 x86_64 上的 `io_uring`、四 Worker 共享监听与 cBPF 分流、独占出站端口、Direct 背压和同机多节点恢复。其他架构和跨主机集群仍待验证。
- 跨主机验证独立后端、forward tunnel 和 Peer 链路。客户端经公网接入已通过。
- 3–5 节点 `tc netem` 丢包、延迟、重排、分区和长时间 soak；
- 仍需独立验证 socket `EAGAIN`、持续内存压力、跨过消息保留周期的老化负载和大库冷启动。四小时单机结果的范围见[测量边界](validation.md#单机结果的适用范围)。
- 多域 Direct 与 NATS 已在本机验证双向 TLS，生产环境的信任根、证书轮换和代理权限尚待部署验收；
- 跨主机滚动扩缩容、集群排空和大规模同时重连。

## 3. 已知缺口

四小时单机结果来自空消息库起步的隔离回环，无法推断公网、跨机或多副本容量。按本轮持续峰值估算，七天净增长会超过测试机系统盘容量。低负载 WSS 的发送人回推加快，但对方收件 P99 上升。见[资源与容量](validation.md#单机资源与容量)及[同机版本对照](validation.md#同机版本对照)。

本机混合群聊和 32 轮最大帧测试在标准配置下各有一次超时或延迟超限。两项按原参数复跑通过，首次超限的原因尚未确定。2026-12-31 额外设置 `GOMAXPROCS=2` 的两组最大帧测试超时。2027-01-01 [按相同设置复测](validation.md#流终止与授权过期回归)，本轮修复前后均通过。见[Direct 双 Worker 延迟复核](validation.md#direct-双-worker-延迟复核)和[最大帧与背压复核](validation.md#最大帧与背压复核)。

### 当前演进门禁：源码逐行审计

1. [ ] 按 [源码逐行审计](code_audit.md) 确认模块职责、状态所有权、执行流和失败语义；
2. [ ] 对发现项区分文档偏差、可读性债务、确定缺陷、安全风险和待测量的性能假设；
3. [ ] 在证据和风险排序完成前，只进行有复现依据的修复和验证。
4. [ ] 审计结束后由项目所有者明确下一阶段，再更新 roadmap。

### 客户端传输抽象（已完成）与 UI 记录（待补）

1. [x] Worker 的客户端写流、主动推送、临时消息、取消和关闭已收口为类型擦除 `TransportSession`；具体 binding 通过 `session.Handler`/`Acceptor` 由 app 装配，Worker 不导入 WSS；
2. [x] Raw QUIC 适配器已重新通过 Mac M0–M18；
3. [x] slot/generation-backed `SessionHandle` 与 WSS/TLS/TCP binding 已实现，真实 QUIC↔WSS 双用户群聊第一轮通过；
4. [x] WSS/混合 binding 的反复进程故障、受控 soak、资源趋势和 M18 干净自动化总复跑均已完成；
5. [x] 用户已手工信任开发证书，并用真实 Raw/WSS 用户验证共享历史及两个方向的同时在线实时推送；
6. [x] 双 Chromium 渲染进程已自动化验证注册、建群、邀请码入群、两种传输实时消息、刷新、错误密码、历史与重新上线。
7. [ ] 双窗口操作已按[验收清单](validation.md#双窗口验收清单)记录自动化结果。尚待项目所有者逐项人工复核。完整决策见 [多传输客户端会话设计](transport_session_design.md)，当前 WSS 线格式与边界见 [WSS 传输 binding](wss_transport.md)。

### A. 正确性与资源上界

| 问题 | 已验证行为和边界 |
| --- | --- |
| 最大帧与认证缓冲 | [最大帧实测](resource_validation.md#最大帧与认证缓冲)分阶段检查进程 RSS、认证等待、半帧和请求回收。结论限于测试负载。 |
| 快发慢收 | Raw QUIC 与 Direct 在请求、响应两个方向都能按流暂停和恢复。同连接的兄弟流可继续。WSS、NATS 仍有共享队列，能力差异见[跨连接流控与过载](architecture.md#63-跨连接流控与过载)。 |
| Direct 接收池耗尽 | 优先清除并取消该流。每 Worker 的控制槽及普通数据槽均无法记录故障时才关闭对应连接，计入 `terminal_overflows`。 |
| 成员读取与收敛 | [成员压力验证](resource_validation.md)覆盖同槽争用、分散更新、五个本地 UDP 节点加入、主动离开和静默退出。实际跨主机环境仍需独立验收。 |

### B. 配置与集群隔离

- 网关配置了两个或更多 realm 时，所有路由引用的后端均强制开启 TLS、验证证书并配置 CA、客户端证书和私钥。单域开发配置保留显式例外。详见[部署模板和轮换说明](configuration.md#两个-realm-的例子)。生产证书、密钥托管和对端校验策略仍由部署环境提供。
- Peer 监听使用独立入站槽位，不占客户端容量和默认 realm 会话配额。各 Worker 在维护阶段按预算预热部分出站链路，未就绪时拒绝当前消息。见 [Peer 容量与预热](cluster_design.md#peer-容量与预热)。
- SWIM 按逻辑发送节点分别记录最近 128 个已认证报文标签。接收端重启后清空记录，此前的报文格式没有持久会话序列字段。本轮保持协议兼容。

### C. 运行与维护

- SIGHUP 一次发布 SNI 和路由目录。Worker 预装并重试失败项。建连仍是异步的，调用方可用 `ready_routes` 检查就绪程度。
- 排空时分批向已绑定用户发送其他存活节点的 `redirect` 提示，允许现有交换继续。客户端仍应能处理未收到提示、目标暂时不可用和超时断开。
- [健康检查和指标](operations.md)提供按需快照、状态码、JSON 诊断和 Prometheus 文本输出。快照有时效，需配合进程存活检查。
- `.gateway` 只受理单帧控制交换。流式 OPEN 明确失败，测试验证不会执行首帧或影响下一条交换。没有新增控制消息类型或消费方。

## 4. 当前不包含的能力

- JetStream 持久消费、RabbitMQ 等其他中继和业务操作自动重放。
- etcd/Consul 后端服务发现 transport；
- 通用 CLI 客户端、移动端语言绑定以及独立发布的 SDK 安装包；
- 网关核心内的消息持久化、业务幂等和好友或房间权威状态。IM 示例在服务端维护账号、群与消息历史。
- QUIC 连接状态跨节点复制或透明迁移；
- 正式安装包、容器镜像、版本 tag 或 release artifact；
- 项目级 CI 流水线。

这些能力并非都必须实现。是否进入 roadmap 应由实际部署和业务需求决定。
