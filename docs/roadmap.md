# Roadmap

本文只表达迭代顺序，不承诺发布日期。当前优先保证现有架构的正确性、资源上界和可验证性。

## 阶段 0：冻结开发基线

- [x] 对齐 README 与当前代码事实；
- [x] 建立文档导航、当前状态和 roadmap；
- [x] 修正文档中 `.peer`、`.multicast`、跨节点投递等过时描述；
- [x] 运行 fmt、默认测试和 ReleaseSafe 构建；
- [x] 形成当前源码与文档的可推送基线；
- [x] 本阶段不创建 tag，不生成 release，不承诺协议稳定性。

## 阶段 1：客户端多传输接入与真实环境验证（自动化与双向实时人工验收已完成）

阶段一在真实 MacBook 上使用 Go Reactor、原生 QUIC client-agent 和轻量 React UI，先完成单机最小闭环，再覆盖并发流、生命周期、慢端与超过 60 秒的长流。阶段二把同一套资产迁移到远程 Linux，验证跨平台构建、真实网络、io_uring、reuseport/cBPF 和多 Worker。

Mac 阶段 M0–M18 已通过并冻结：除真实 SQLite IM 闭环外，`lyune/2` 的 required/none、连接级 lifecycle/presence、流方向约束、reset/stop、128 位跨进程连接身份、混合负载、故障恢复和资源趋势都有真实进程证据。

进入 Linux 实机测试前已在 Mac 验证以下两项。

1. （已完成）客户端 I/O 已收口为传输无关的 `TransportSession`；该步骤当时只启用映射到现有 picoquic 的 `RawQuicSession`。ALPN、OPEN/DATA 线格式、QUIC stream、datagram 和全部业务行为不变；Raw-only M0–M18 已重新通过；
2. （自动化门禁与双向实时人工验收已完成）TLS/TCP 上的 WSS binding 已让浏览器可直接连接 Gateway；真实 WSS↔Raw QUIC SQLite 群聊、协议/负例、慢消费者、断线补偿、presence、120 秒长流、双 Worker、反复进程故障、混合 soak 与 M18 干净总复跑均已通过。用户已手工信任开发证书，并验证共享历史以及 Raw→WSS、WSS→Raw 两个方向的同时在线实时消息；完整 UI 操作/负例清单仍单独跟踪。

详细边界和“无损、无差异”的验收定义见 [多传输客户端会话设计](transport_session_design.md)，命令与逐次证据继续统一记录在 [两阶段真实环境验证](validation.md)。本阶段仍不创建 tag 或 release。

## 阶段 1.5：源码逐行审计（当前）

2026-12-30 补充了[资源与运维回归](validation.md#资源与运维回归)，覆盖跨连接流控、过载、热加载、Peer 与排空。保留[原有部署边界](status.md)。

2026-12-30 完成[交换、推送与资源回收](code_audit.md#2026-12-30-交换推送与资源回收)的修复和 [Mac 回归](validation.md#交换与推送回归)。项目所有者的逐行审计仍在进行，后续范围见[当前状态](status.md)。

2026-12-21 在 `3675af6` 的调度与 OpenSSL 基线上接入了 [Core NATS 中继](nats_transport.md)。本次范围包括按路由选择传输、Go 后端适配器、IM 示例和 Mac 回归。审计时补看连接代次、续写绑定、接收借用与权限边界。该轮以 Mac 回归为主。

2026-10-08 决定：固定 Zig 0.16.0，撤回 0.17 迁移，保留已有审计修复并先提交基线。执行顺序为：逐行审计 → 处理确认的缺陷并完成 Mac 回归 → 项目所有者确认后开展远程 Linux 测试；不自动升级工具链或发布版本。

2026-12-19 按项目所有者要求完成组件化整理，复查入口见 [模块地图](directory_design.md)。后续的远程 Linux 验证单独记录。项目所有者先按 [源码逐行审计](code_audit.md) 审核 composition root、协议、`TransportSession`、Raw/WSS binding、Worker、后端、集群与关闭路径，逐项确认状态所有权、资源上界、错误传播和信任边界。

2027-01-01 已完成 [Linux 实机验证](validation.md#linux-实机验证)中的同机多进程与公网接入测试，并建立[单机五万在线基线](validation.md#linux-单机五万在线)。审计发现必须带代码或运行证据，并区分确定缺陷与性能假设。下列阶段仍按验证结果和风险排序。

## 阶段 2：正确性和有界资源

按以下顺序处理：

1. （已完成）回程映射由绝对超时改为空闲超时；Mac 120 秒活跃流通过，125 秒静默负对照在 60 秒明确返回 `backend response timeout`；deadline 使用 QUIC 单流 discard，不再关闭同连接的正常兄弟流；
2. （已完成）后端响应写回后主动驱动客户端 QUIC；Direct 数据池超限优先取消单流。终止通知空间也耗尽或连接实际失败时，按连接代次回收在途交换。
3. （已完成）认证响应只接纳一个合法的 OPEN，超限时取消单流，归还等待项、缓冲与配额。
4. （已完成）UDP 套接字使用有界 FIFO，忙时暂停从 picoquic 取包，客户端队列已有深度、峰值及满载拒绝计数。
5. （已完成本机回归）Raw QUIC 与 Direct 双向按流暂停和恢复。共享 WSS 与 NATS 队列参与额度判断，协议边界见[架构](architecture.md#63-跨连接流控与过载)。
6. （已完成本机回归）成员表已改为原子载荷与版本号发布，单槽一致性和序列号回绕有测试覆盖。
7. （已完成）热加载先在未发布的槽位准备配置，分配和容量检查全部成功后一次发布路由和 SNI。各 Worker 分批预装并重试。详见[热加载执行流](execution_flow.md)。

## 阶段 3：最小 CI 与可重复集成测试

本地入口已有 `node validation/check-architecture.mjs`、`./validation/run-core-tests.sh` 和 `./validation/run-im-regression.sh`。两阶段验证形成稳定命令后再决定是否添加 GitHub Actions。首版范围如下。

- 固定 Zig 0.16.0；
- checkout submodules；
- `zig fmt --check build.zig src`；
- `zig build test --summary all`。

CI 暂不负责 release、镜像、部署或多平台矩阵。OpenSSL 已固定正式源码与 Zig 内容哈希，构建环境需提供 Perl、Make 和目标平台的链接工具。

随后把成本可控的冒烟场景接入独立集成任务，而不是把高成本场景全部塞进每次提交：

- reuseport/cBPF 内核分流；
- 双网关进程 + 客户端/后端 mock；
- anycast/l4_lb forward request/response；
- peer QUIC+mTLS；
- netem 与长时间 soak。

## 阶段 4：安全和可运维性

- [x] 多域启动和热加载强制检查后端 CA、验证开关、客户端证书和私钥。
- [x] 提供[部署模板和轮换说明](configuration.md#两个-realm-的例子)。
- [x] 隔离 Peer 与客户端容量，预热部分 Peer 链路。
- [x] 提供[本地只读快照、健康检查和指标导出](operations.md)，覆盖会话、在途、队列、Peer、SWIM 和拒绝计数。
- [x] 排空期间提供备用节点地址，保留现有交换到自然结束或超时。
- [ ] 在实际部署中验证证书轮换、跨主机扩缩容与客户端重连。继续统一跨模块事件的 realm、route、node 和 worker 归因。

## 阶段 5：性能验证与优化

- [x] 建立[单机私聊、群聊扇出和内存基线](validation.md#linux-单机五万在线)，区分持续输入、提交确认、实际收件与收件端持久化。
- [ ] 在独立数据卷上复查存量库启动、批量过期清理与重连补收叠加时的排队，覆盖完整保留周期。
- [ ] 单独改变后端合并等待，复测低负载 WSS 的对方收件 P99 与高负载持续写入量。保持相同的持久化级别。
- [ ] 在跨主机条件下复测流式延迟、群聊扇出、吞吐和弱网恢复。
- （已完成）后端回程改为每轮 I/O 完成后立即消费，已增加长维护间隔对照和[游戏 DATAGRAM 回归](game_regression.md)。
- 评估 exchange/spill/inflight HashMap 的预分配或定容替代；
- 评估 peer link 主动预热；
- 在 Linux 实机复验同一套 QUIC 调度、批量发送和背压，比较 io_uring 与 macOS kqueue 的行为。

## 按需求再决定的能力

以下能力不作为当前主线前置条件：

- JetStream 持久化消费和其他消息中间件。
- etcd/Consul 服务发现；
- `.gateway` streaming；
- CLI 客户端和公开 SDK；
- 更复杂的动态路由修改/删除。

## 明确不做

- 内嵌 Raft 或全局强一致连接目录；
- 每连接访问 Redis/etcd；
- 在网关中保存业务成员关系或离线消息；
- 跨节点复制 TLS 密钥、包号、拥塞状态和 QUIC stream 状态；
- 用 UDP 应用层分片替代节点间 peer QUIC 链路。
