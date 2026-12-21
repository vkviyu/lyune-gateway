# 源码逐行审计

> 基线日期：2026-09-01
>
> 状态：进行中。功能演进、远程 Linux 验证和版本发布暂停。

本文记录 Lyune Gateway 的审计顺序、证据和结论。2026-12-19 按项目所有者要求进行了组件化重构。当前阅读入口见 [目录设计](directory_design.md) 和 [执行流](execution_flow.md)。重构和自动化回归完成后，项目所有者仍需逐项确认状态所有权、失败语义和后续演进方向。

## 1. 当前冻结规则

- 工具链固定 Zig 0.16.0；0.17 迁移已撤回，继续逐行审计。决定见 [工具链评估记录](zig_0_17_migration.md)；
- 不新增协议能力、传输 binding、业务功能或部署模式；
- 重构围绕依赖方向、资源所有权和失败收尾展开，行为修复记录证据与测试；
- 暂不开始远程 Linux 阶段，也不把 Mac 结果外推为跨平台或生产结论；
- 不创建 tag、release、镜像或兼容性承诺；
- 审计中发现确定的正确性或安全缺陷时先记录。只有缺陷阻断审计、破坏当前验证基线，或得到明确决定时才修改代码；
- 文档、注释、配置与源码事实不一致时可以直接修正，但不得借文档整理改变协议语义。

## 2. 审计目标

逐个模块回答以下问题：

1. 模块只负责什么，又明确不负责什么；
2. 每份状态由谁创建、拥有、修改和释放；
3. 一条请求、响应、推送、取消和关闭怎样穿过调用链；
4. Raw QUIC 与 WSS 在哪里分流、在哪里汇合，是否共享完全相同的业务语义；
5. 容量、超时、背压、错误和重试分别在哪一层生效；
6. realm、连接身份、路由和授权在何处建立信任边界；
7. 多 Worker、后端连接池和集群路径的并发假设是否能由代码证明；
8. 文档、配置、测试和真实运行证据是否与实现一致。

## 3. 建议审计顺序

| 顺序 | 范围 | 重点 | 状态 |
| --- | --- | --- | --- |
| 1 | `src/main.zig`、`src/app/`、`src/foundation/config.zig` | composition root、配置校验、资源创建与关闭顺序 | 待审计 |
| 2 | `src/protocol/` | 线格式、不变量、错误码、响应模式和控制消息 | 待审计 |
| 3 | `src/session/` | `TransportSession` 契约、handle 生命周期、vtable 边界 | 待审计 |
| 4 | `src/quic/`、`src/wss/` | 两种 binding 的适配、逻辑流映射、队列和取消语义 | 待审计 |
| 5 | `worker.zig`、`data_plane.zig`、`bindings.zig`、`connection.zig`、`ingress/`、`auth.zig` | 连接上下文、realm、认证和客户端输入 | 待审计 |
| 6 | `inflight.zig`、`responses.zig`、`egress.zig`、`delivery/`、`lifecycle.zig` | Exchange、响应回程、push、presence 和回收 | 待审计 |
| 7 | `src/backend/` | `ScopedRoute`、DirectTransport、连接池、接收槽位，以及 [NATS](nats_transport.md) 的回程地址、队列、过期代次和故障隔离 | 待审计 |
| 8 | `src/io/`、`src/control/`、集群相关 Worker 模块 | CID、handoff、SWIM、forward tunnel、peer link | 待审计 |
| 9 | reload、drain、shutdown 与故障路径 | 部分初始化、重复关闭、超时和进程退出不变量 | 待审计 |
| 10 | `src/client/`、`bindings/node/`、`validation/sdk/`、`validation/reactor/` | C ABI、事件寿命、流读写状态、取消及库与示例的边界 | 待审计 |
| 11 | `config/`、`validation/`、`docs/` | 测试资产是否真正覆盖文档中的结论 | 文档/配置初审完成 |

顺序可以按实际阅读过程调整，但每项结论都应能追溯到具体代码、测试或真实运行记录。

## 4. 发现项分类

审计发现统一按以下类别记录，避免把猜测直接升级成改造任务：

- `DOC`：文档、注释或配置示例与代码不一致；
- `READABILITY`：命名、模块边界或控制流妨碍理解，但尚未证明影响正确性；
- `ARCH-DEBT`：职责或依赖方向存在结构性问题；
- `CORRECTNESS`：能给出输入、执行路径和错误结果的确定缺陷；
- `SECURITY`：信任边界、身份、证书、输入校验或资源耗尽风险；
- `PERF-HYPOTHESIS`：性能假设，必须先用基准或 profile 量化；
- `DECISION`：需要项目所有者在多种语义之间作选择。

`TransportSession` 的 vtable 调用成本目前属于 `PERF-HYPOTHESIS`：它位于事件和 I/O 操作边界，尚无数据证明是热点。在保持 Raw QUIC/WSS 统一业务路径的收益面前，不应仅凭存在间接调用就改回分叉实现；应在性能阶段用调用频率、CPU profile 和端到端延迟数据决定是否需要静态特化或批处理。

## 5. 单项记录模板

```text
编号：AUDIT-XXX
范围：文件、类型或调用链
类别：DOC / READABILITY / ARCH-DEBT / CORRECTNESS / SECURITY / PERF-HYPOTHESIS / DECISION
事实：代码现在实际做什么
不变量：必须始终成立的条件
证据：行号、测试、日志或最小复现
影响：错误结果、维护成本或资源风险
结论：接受 / 补文档 / 待测量 / 待决定 / 允许修复
验证：修改后需要重跑的最小集合
```

## 6. 当前已确认事项

- Raw QUIC 与 WSS 都通过 `TransportSession` 汇入相同 Worker 业务路径；WSS 不是另一套 IM 协议；
- 已有真实用户验证表明 WSS 会话能读取 Raw 用户持久化的群消息，并且双方同时在线时 Raw→WSS、WSS→Raw 两个方向的新消息都能实时到达；这证明共享认证、路由、SQLite 历史和双向在线推送链路；
- 双向实时互通的人工证据已经关闭，但不能替代错误密码、注册、建群/入群等完整 UI 操作清单；
- 默认本地配置的 Gateway 前端端口与 Reactor 后端端口必须分离；文档和配置统一使用 UDP 8443 / TCP 8444 接入 Gateway、UDP 9443 接入 Reactor；
- 远程 Linux 验证仍然必要，但是否以及何时开始，要在本轮源码审计结束后重新决定。

## 7. 审计完成条件

- 上述模块均有明确的状态所有权、调用链和失败语义结论；
- 所有发现项已分类并有证据，没有把性能猜测当成事实；
- README、`status.md`、协议/架构文档与当前实现能够互相印证；
- 对“接受现状、局部重构、协议调整、继续 Mac 验证或进入 Linux”形成一份按风险排序的决策清单；
- 项目所有者明确确认下一阶段后，才更新 `roadmap.md` 并解除相应冻结项。

## 8. 已处理发现项

### AUDIT-001：高编号 realm 绕过公平配额并漏记总占用

- 日期：2026-09-06；类别：`CORRECTNESS`；结论：项目所有者明确同意修复，已完成代码回归。
- 范围：`src/foundation/quota.zig` 及连接、组播成员边、普通/认证 inflight、后端接收槽位、应用消息交接队列。
- 修复前事实：配置接受完整 `u16` realm ID，配额数组却只有 1024 项；ID ≥ 1024 时 `allows` 放行，`acquire/release` 跳过计数。高编号自身不限额，同时造成总水位和活跃 realm 数失真。资源池物理容量上限仍然有效。
- 不变量：每个合法 realm 的资源获取与归还都必须进入计数，编号大小不能改变准入规则。
- 实现：数组长度从 `RealmId` 类型推导，堆分配固定 65536 个 `u32`；删除调用方设置计数范围的参数和越界放行/漏计分支。保留现有水位线与平均份额策略。
- 取舍：每份表 256 KiB，当前六份配额合计每 Worker 1.5 MiB；不增加编号映射、运行期扩容或新的同步状态。详见 [协议设计 §12.4](protocol_design.md#124-配额必须按-realm)。
- 证据：`quota` 的稀疏编号与水位线回归，六份资源配额的高编号准入/回收断言，配置中的稀疏编号校验，以及 `app/reload.zig` 中实际重读 JSON、追加编号 65535 后在既有配额表中计数的回归。
- 验证：本地 Debug 整套测试 287 pass、1 skip，共 288 个测试；ReleaseSafe 构建 9/9，格式与 diff 检查通过。该修复不代表完成多 realm 的网络端到端安全验收。

### 2026-12-19 组件化重构中的回归记录

下列行为有独立回归用例。复验命令和运行范围见 [Mac 组件回归](validation.md#组件化重构回归)。

| 范围 | 发现和处理 | 复查入口 |
| --- | --- | --- |
| 监听器交接 | 端口冲突、启动取消和成功交接分别验证。主线程只回收尚未交给 Worker 的套接字，两个 Worker 共享端口且描述符互相独立 | [监听器组](../src/app/listeners.zig)、[套接字](../src/io/socket.zig) |
| 会话身份 | 连接回调键为零或重复时拒绝登记。准入到期或身份替换时解除旧群关系与通道绑定，同一身份续期保留成员关系 | [连接测试](../src/worker/tests/connection.zig)、[生命周期](../src/worker/lifecycle.zig) |
| 控制帧 | 高层控制请求编码与接入校验曾使用不同的响应模式。现在共享 `clientRequestMode`，回执明确使用 `none`。最大合法 Ping 由整帧缓冲回写 | [协议编码](../src/protocol/codec.zig)、[控制测试](../src/worker/tests/control.zig) |
| 认证响应 | 旧实现只在 FIN 时检查长度。现在分片累积最多一个 OPEN，超出声明长度或 65,543 字节时终止对应后端流，归还等待项和配额。完整帧仍须等待 FIN | [认证处理](../src/worker/auth.zig)、[控制测试](../src/worker/tests/control.zig) |
| 流残片 | 未形成 OPEN 的输入尚未占用交换额度。新增每连接最多 128 条残帧的独立限制，拒绝时保留其他流及已提交的回程 | [残帧容器](../src/worker/ingress/buffers.zig)、[服务测试](../src/worker/tests/service.zig) |
| 令牌与组播 | 混合 Worker 的 kick 交接曾再次转发整批令牌。现在接收方只处理本地项。共享边池尚有空位时同一连接也最多加入 8 个网关组播组 | [投递控制](../src/worker/delivery/control.zig)、[推送测试](../src/worker/tests/push.zig)、[组索引](../src/worker/groups.zig) |
| 后端副本 | 96 个副本同时失败曾超过故障数组容量。现在每副本独立记账，先排空已接收的数据再按代次处理故障。就绪回调按路由等待首个成功或最后一个失败 | [直连测试](../src/backend/direct.zig)、[就绪测试](../src/backend/readiness.zig) |
| 成员视图 | 原轮换缓冲依赖读线程及时恢复。现在槽位中的序列号及所有载荷字都用原子操作，前后版本一致且为偶数才在本地构造地址。单槽一致性不保证整张表同一时刻的快照 | [成员表](../src/control/membership/table.zig) |
| SWIM 合并 | 怀疑证据按 incarnation 隔离。更高版本的同类终态可覆盖旧值，同版本主动退出优先于超时判死。分页同步不重复请求已处理的区间 | [合并规则](../src/control/membership/events.zig)、[多页同步测试](../src/control/membership/swim_test.zig) |

### 2026-12-20 发送与事件循环

| 编号 | 触发条件 | 修复及验证 |
| --- | --- | --- |
| AUDIT-002 | 一次短 GSO 批次提前终止整轮发包 | 统一 [Packet Pump](../src/reactor/packet_pump.zig)，按分段预算推进，保留完整尾批次。增加短包、空唤醒、队列所有权和回环突发测试。 |
| AUDIT-003 | kqueue 在提交期间返回就绪事件 | 统一[重复注册](../src/foundation/readiness.zig)，先通知再进入事件循环的确定性用例可复现原路径的状态错误。 |
| AUDIT-004 | 并发拨号时双栈端口与 IPv4 占用冲突 | Go SDK 按目的地址族创建套接字，校验 IPv4、IPv6 及远端断开后的端口释放。 |
| AUDIT-005 | Direct 回程受维护计时器约束 | I/O 回调结束后统一消费，延后同轮的过期处理。以 250 ms 维护周期和真实 SQLite 群聊分别验证。 |

复现命令、旧版对照、计时口径及噪声记录见[游戏与群聊回归](game_regression.md)。本次同时统一原生 TLS 依赖，验证平台和 ABI 见[客户端 SDK](client_sdk.md)。

### 2026-12-20 连接寿命和节点间投递

| 编号 | 触发条件 | 修复及验证 |
| --- | --- | --- |
| AUDIT-006 | 独立节点间客户端在应用写入后没有主动发包，重连时沿用旧流号 | [PeerLinks](../src/worker/peer_link.zig) 在写入、RESET 和关闭时推进发送，握手成功重置流号。双向 TLS 测试在握手后只运行接收端，单帧、分段、重置和关闭全部收到。旧代次的续写与取消均被隔离。 |
| AUDIT-007 | 验证开启但根证书未加载，或拆分的建连流程在启动握手时失败 | [QUIC 客户端策略](../src/quic/c.zig) 统一启用纯客户端模式与严格验证策略，启动失败立即释放连接。单连接容量下连续三次缺少可信根均被拒绝，连接计数每次归零。 |
| AUDIT-008 | 系统停顿后客户端请求可能先于后端的超时回调 | [Direct 回环回归](../src/backend/integration_test.zig) 将空闲超时设为 150 ms，暂停 500 ms。旧路径错误地返回流句柄。修复后先处理到期连接，流号未消耗，只有一次故障通知。恢复后新请求取得新代次的流 0。 |
| AUDIT-009 | 网关多个 Worker 可同时首次初始化 picoquic 的全局 TLS provider 表 | 将原生客户端已有的 `pthread_once` 保护移到 [QUIC 公共入口](../src/quic/tls_init.c)。网关和客户端的两个 `picoquic_create` 调用点先完成初始化。另用计数替身验证 32 个线程共 32,000 次调用只执行一次初始化，配合四 Worker 冷启动验证真实握手。没有把旧超时归因于此风险。 |
| AUDIT-010 | 内置 [QUIC 客户端](../src/quic/client.zig) 在创建 TLS 上下文失败后没有释放回调存储 | 对分配成功后的失败路径使用 `errdefer`。以不存在的证书和密钥验证明确失败和测试分配器无泄漏。 |

### 2026-12-21 NATS 凭据

| 编号 | 触发条件 | 修复及验证 |
| --- | --- | --- |
| AUDIT-011 | 仅启用 mTLS 时连接成功，配置用户 .creds 后首次握手会在 nats.c 3.15.0 的 `crypto.c` 触发负数左移检查，Debug 与 ReleaseSafe 进程均退出 | [构建配置](../build/nats.zig) 保留 nats.c 的凭据解析，使用[已有 OpenSSL](../src/backend/nats/credentials.c) 签署代理质询，保留运行时安全检查。两种构建模式下分别验证 mTLS、JWT 权限及重连，见[回归记录](validation.md#core-nats-后端回归)。 |

### 2026-12-21 NATS 请求准入与回收

| 编号 | 触发条件 | 修复及验证 |
| --- | --- | --- |
| AUDIT-012 | 单向 OPEN 已进入发布队列，随后分配本地 FIN 所需空间失败。故障注入复现了调用方收到内存错误但队列仍有 1 条消息的情况，调用方重试可能重复执行业务。 | [Transport.open](../src/backend/nats/transport.zig) 在发布前预留完成通知容量。取消请求时同步删掉待处理的 FIN。[分配失败与批量取消测试](../src/backend/nats/transport_test.zig) 逐次注入内存不足，检查所有拒绝路径都没有遗留发布、在途额度或待处理路由。 |
| AUDIT-013 | Go 服务端超时回调已经排队后，上传或响应刷新了空闲期限。旧回调仍可能误取消活跃流。 | [stream.go](../validation/sdk/backend/nats/stream.go) 在锁内核对当前期限和取消状态，过早触发时重新设置剩余时间，退出锁后才发送 RESET。[回归用例](../validation/sdk/backend/nats/adapter_test.go) 在刷新期限及回收流之后主动调用过期回调，另验证退出期间的准入和迟到回报。 |

### 2026-12-22 原生客户端与增量推送

| 编号 | 触发条件 | 修复及验证 |
| --- | --- | --- |
| AUDIT-014 | Direct 后端发起多帧推送，提交尾帧后放弃读取可选的投递报告。STOP_SENDING 先于剩余 DATA 到达时，网关中止了整条推送，WSS 在群消息中途收到了 RESET。 | [回程处理](../src/worker/responses.zig) 分别处理 STOP 和 RESET。[推送回归](../src/worker/tests/push.zig) 检查 STOP 后续帧仍可达、RESET 仍终止会话。[真实房间联调](../validation/client-agent/game/sdk_interop_test.go) 验证两端均收到 99,000 字节。 |
| AUDIT-015 | 原生客户端读取组播时按固定 8 字节剥离目标信息，实际 OPEN 携带计数和一组 64 位目标。 | [增量解码](../src/client/incoming.zig) 对定向和组播共同使用 `TargetList`。同时验证了多个组 ID、跨回调分帧、独立 FIN、慢读取和取消。 |
