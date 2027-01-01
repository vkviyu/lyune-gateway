# Lyune Gateway 架构设计文档

## 1. 系统概述

Lyune Gateway 是面向实时通信场景的分布式传输网关。客户端可以通过 Raw QUIC 或
WSS/TCP 接入。网关到业务后端可选 QUIC 直连或 Core NATS 中继，节点间数据面仍使用 QUIC。两种客户端 binding 共享
同一份认证、Exchange、路由、推送和生命周期状态，不形成两套业务实现。

### 1.1 核心定位

- **在线传输网关**：只关心“数据怎么传、传给谁”，不拥有业务消息、好友或房间权威状态
- **协议解耦**：网关层帧协议与业务层应用协议分离
- **双向传输抽象**：客户端侧使用 `TransportSession`，后端侧使用 `BackendTransport`
- **后端路由**依据服务端声明选择 Direct 或 NATS。客户端只需要业务目的地。

### 1.2 核心能力

| 能力 | 说明 |
| --- | --- |
| 多传输接入 | 原生客户端走 Raw QUIC；浏览器与 UDP 不可用环境走 WSS/TCP |
| Exchange | 一次性与多帧流式交换、required/none 回应、双向取消 |
| 灵活路由 | `ScopedRoute(realm, RouteId)` 命中唯一后端 Transport 实例 |
| 在线投递 | 按连接投递、同一身份的多会话索引、组播、临时消息、连接级 lifecycle/presence；业务聚合由后端负责 |
| 分布式数据面 | Thread-per-Core、CID 归属、跨 Worker 交接、跨节点 forward/peer link |
| 异步 I/O | Zig + libxev，macOS kqueue / Linux io_uring；QUIC 使用 picoquic |

## 2. 整体架构

```text
Native client -- lyune/2 Raw QUIC ---------+
                                             +-> session contract
Browser/fallback -- lyune.v2 WSS/TCP -------+        |
                                                     v
                                     GatewayWorker → bindings
                                     DataPlane → ingress / responses / egress
                                                     |
                                  ScopedRoute -> Router -> Registry
                                                     |
                                              BackendTransport
                                                     |
                                      ┌─ Direct → QUIC → Reactor
                                      └─ Relay  → Core NATS → Reactor

cluster control: SWIM/HMAC membership
packet ownership: CID -> local handoff / forward UDP tunnel
application delivery: local MessageRouter / peer QUIC+mTLS
```

完整的逐事件调用链见 [运行时执行流](execution_flow.md)。

## 3. 运行时架构

### 3.1 Thread-per-Core 模型

网关采用 Thread-per-Core 架构。每个 Worker 独占事件循环、客户端会话、QUIC 上下文、
WSS listener 和后端 transport 状态。正常数据面不共享可变业务状态；跨 Worker 的原始包
与应用消息分别通过两条进程级有界队列交接：

```
UDP SO_REUSEPORT + CID/BPF             TCP SO_REUSEPORT
              |                               |
   +----------+----------+          +---------+---------+
   |          |          |          |         |         |
Worker 0   Worker 1  ... Worker N  Worker 0 Worker 1 ... Worker N
   |          |          |             |       |
   + xev.Loop + ServerDriver            + WSS Listener
   + ConnectionManager                  + session contract
   + DataPlane / bindings / maintenance
   + TransportRegistry/DirectFactory/BackendPool/NatsFactory
```

- 多 Worker 模式下，主线程按 Worker ID 顺序创建 `SO_REUSEPORT` socket 组，socket index 与 Worker ID 固定对应。独立拨号端和单 Worker 自建 UDP 套接字独占端口。
- Linux classic reuseport BPF 按 CID 格式和 Worker 编号选择 socket，携带位置提示的 Initial 也能命中。不匹配的包回退到内核默认哈希。
- TCP accept 后连接终身留在接住它的 Worker；认证后的 dest_id 不能用来迁移 TLS 状态
- 每个 Worker 的 `ConnectionManager`、picoquic 上下文、WSS 队列和后端池完全本地化
- 线程数由 `config/gateway.json` 的 `runtime.workers` 显式指定，范围为 1-256

### 3.2 客户端接入与 QUIC 驱动结构

[GatewayWorker](../src/worker/worker.zig) 负责启动驱动、通知和定时器。它在固定地址上安装回调，借给回调的是 [DataPlane](../src/worker/data_plane.zig)。这个对象拥有本线程的业务状态，可以在测试中注入时钟和内存传输，独立验证请求、响应、推送和关闭。

```text
Raw QUIC
  IoLoop → ServerDriver.handleUdpRecv → routeInbound
    → Endpoint.handleIncomingPacket → picoquic → Endpoint.callbacks
    → bindings.handleNewConnection / handleStreamData / handleConnectionClose
    → DataPlane / ingress

WSS
  Listener → Connection → TLS → HTTP Upgrade
    → WebSocket binary → envelope → session.Handler
    → bindings → DataPlane / ingress
```

[Endpoint.create](../src/quic/endpoint.zig) 一次分配 QUIC 端点，picoquic 借用其中的回调表和 CID 归属字段。`ServerDriver.start` 和 `AsyncClient.start` 在注册 I/O 前写入这张表。销毁时先清空回调，再释放 picoquic，防止关闭事件进入已销毁的驱动。

两种传输共用 `DataPlane.acceptClientSession`、认证、路由、回程和生命周期。业务层使用带代次的 `SessionHandle` 找到会话，调用 `TransportSession` 回写。具体的 QUIC 回调键和 WSS 连接对象只在适配层解释。

本机交接保留来源监听器，目标 Worker 按原入口选择客户端或 Peer 驱动。只有短包头的 CID 可以决定跨节点转发。Peer 握手包中的 CID 只用于[选择本机 Worker](cluster_design.md#peer-容量与预热)。客户端长包头仍由收到它的 Worker 处理。

[IoLoop](../src/io/loop.zig) 每次最多读取 32 个已到达的数据报，单包到达时立即处理。客户端和 Direct 的 QUIC 链路共用 [Packet Pump](../src/reactor/packet_pump.zig)，只要其他连接仍就绪，短批次或空唤醒都不会截断这一轮发送。每次驱动预算为 64 个分段，空唤醒也计一次，已取出的最后一批完整发出。L4 回程隧道按单个 UDP 数据报转发。

套接字阻塞时由 [发送队列](../src/io/send_queue.zig) 持有尚未发出的字节。每个套接字最多排队 1,024 个数据报，保持 FIFO 和一个在途写操作。队列非空时停止向 picoquic 取新批次，排空后立即恢复。独立转发请求超出剩余容量时整批返回错误。客户端 UDP 队列的当前深度、峰值与超额拒绝数进入每分钟的 Worker 指标。

Worker 在每轮 I/O 回调结束后处理已就绪的后端事件，再检查到期交换与客户端待发包。维护定时器的频率与正常应答延迟解耦。详见[后端回程](execution_flow.md#6-后端回程)。

### 3.3 Connection ID 线程路由

picoquic 的 Connection ID 回调生成固定 12 字节 CID v1：

```
magic(2) | version=1(1) | node_id(2) | worker_id(1) | entropy(6)
```

Linux reuseport BPF 校验 magic/version 后直接返回 `worker_id` 对应的 socket index。Worker 收包时
解析同一 CID：node_id 为本机但 Worker 不同则进入有界 `LocalPacketRouter`；node_id 属于其他
alive/suspect 成员则通过独立 UDP 隧道转发到归属节点；无法识别的 Initial/外部 CID 回退本地
picoquic 处理。连接状态始终只存在于签发 CID 的 Endpoint。

### 3.4 进程级协调与控制面

`Coordinator` 是进程级生命周期边界，负责节点状态、Worker 状态和集群运行器：

- 节点状态：`configured -> running -> draining -> stopped`
- Worker 状态：`starting -> running -> stopped`
- 集群启用时持有独立 membership v1 UDP runner 和双向 forward tunnel v1；单机模式不创建额外 socket/线程
- `direct` 模式不创建 forward 隧道；`anycast` 模式由 CID owner 直接回包；`l4_lb` 模式使用 Worker 本地有界回程表，把响应封装回原入口 Worker
- membership v1 使用 SWIM、anti-entropy、Lifeguard 和 HMAC 双密钥维护零锁成员视图
- Worker 共享一次 `left` 广播和 2 秒等待期限。广播完成、失败或超时后进入 `draining`，拒绝新连接，已有连接仍由原 Worker 持有
- 相同 node_id 出现不同地址时 runner fail-fast，避免 CID 路由身份不唯一
- `LocalPacketRouter` 是固定容量、预分配的 MPSC 队列，只搬运原始 UDP 包，不迁移 picoquic/TLS/拥塞控制状态
- 控制面不参与后端寻址；`DirectTransport` 仍从自身副本列表选择后端并通过异步 DNS 建连
- etcd、Consul 等后端寻址方式将来以新的 Transport 实现类型接入，不进入控制面

## 4. 协议分层模型

### 4.1 分层架构

```
┌─────────────────────────────────────────────────────────────────┐
│                        协议分层                                  │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              业务协议层 (Application Protocol)           │   │
│  │  • 类 HTTP 语义 (请求行/状态行 + 头部 + 数据)            │   │
│  │  • 由后端服务和客户端 SDK 处理                           │   │
│  └─────────────────────────────────────────────────────────┘   │
│                            ▲                                    │
│                            │ Body                               │
│                            │                                    │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              帧协议层 (Frame Protocol)                   │   │
│  │  • 变长帧头（OPEN 8B / DATA 4B）+ 变长 Body               │   │
│  │  • 由网关和客户端 SDK 处理                               │   │
│  └─────────────────────────────────────────────────────────┘   │
│                            ▲                                    │
│                            │                                    │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              客户端 binding                             │   │
│  │  • Raw QUIC：原生 stream / datagram                     │   │
│  │  • WSS/TCP：envelope logical stream / ephemeral record  │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### 4.2 各端职责划分

| 角色         | 解析协议层        | 核心职责                                 |
| ------------ | ----------------- | ---------------------------------------- |
| **客户端**   | 帧协议 + 业务协议 | 封装/解析完整帧，构造/处理业务负载       |
| **网关**     | 仅帧协议          | 解析帧头做路由决策，默认透传完整帧       |
| **后端服务** | 帧协议 + 业务协议 | 使用帧元数据关联请求，处理 Body 业务负载 |

### 4.3 设计优势

1. **职责清晰**：网关专注传输路由，后端专注业务逻辑
2. **路由一致**：RouteId（Group + RouteKey）、Flags 和 Exchange 信息在全链路保留
3. **协议稳定**：后端只依赖固定帧头，不需要理解网关内部实现
4. **扩展灵活**：新增服务只需配置 RouteId 映射

## 5. 路由模型：RouteId 与 Transport 实例

这是网关路由最核心的语义拆分，所有路由相关的设计与实现都必须遵守，避免跑题。

### 5.1 从配置声明到路由实例

客户端的服务帧携带 `RouteId = (group, route_key)`。网关用连接建立时确定的 realm 补齐 `ScopedRoute = (realm, group, route_key)`。认证和生命周期事件使用对应 realm 配置的控制路由。

[RoutingPlan](../src/app/routing_plan.zig) 比较经校验的新旧配置，按输入顺序收集新增声明。计划只借用后端配置表，调用者保持配置存活到本批写入结束。[appendRouting](../src/app/config.zig) 是启动和 SIGHUP 共用的写入入口。每批新增路由按 backend 名称复用已解析的 `BackendConfig`。Direct 连接按路由内的唯一副本累加，启动与热加载均校验每个 Worker 的 512 条上限。路由和 SNI 条目准备完毕后，由 [RoutingPublication](../src/foundation/realm.zig) 一次原子写入两个长度。[RouteCatalog](../src/backend/catalog.zig) 与 SNI 表都从这个值获取各自的可见范围。失败批次的条目对读者不可见。

[Router](../src/backend/router.zig) 在安装路由时根据 `quic` 或 `nats` 选择工厂。两种工厂都负责创建和销毁自己的实例，若注册失败则立即回收尚未发布的实例。

### 5.2 每个 Worker 的路由索引

[TransportRegistry](../src/backend/registry.zig) 在每个 Worker 上维护 `ScopedRoute → BackendTransport` 和 `transport.id() → 绑定下标`。安装时同时登记两项，分配失败会回滚刚追加的绑定。相同的 `group` 和 `route_key` 可以出现在不同 realm，各自指向不同的逻辑实例。

- 启动时安装已有声明。热加载后各 Worker 每轮维护最多检查 8 条新增声明并预装。先到的请求可触发安装，失败项在后台重试。`Router.getOrInstall` 区分目录中无声明和工厂安装失败。调用方分别回报路由不存在与后端不可用。
- 已注册的映射保持稳定。回程轮询按注册顺序遍历，只处理本轮开始时已存在的条目。轮询中新增的路由留给下一轮。
- [BackendTransport](../src/backend/transport.zig) 是借用引用，提供连接就绪、双向发送、接收与归还、故障范围和流取消接口。`sendStream(null, data, fin)` 开流，后续写入沿用返回的句柄。流的身份由 `(transport.id(), stream_id)` 共同确定。`receive` 在空闲时返回 `null`，事件用完后归还一次。故障直接携带选择器，确定受影响的连接代次。

`resolve(callback)` 只报告本路由的就绪状态。已就绪时同步完成，等待期间每个实例只保留一个回调。重复登记会向新回调返回 `ResolvePending`，保留原回调。触发前会先腾空回调槽，允许回调再次登记。销毁时取消未触发的通知。网关不会替等待就绪的后端缓存或重放客户端请求。

[Router.maintain](../src/backend/router.zig) 每秒分别驱动两种工厂。Direct 只遍历已分配的槽位，用本轮 Worker 时钟推进副本建连和重试。单条路由初始化失败时继续处理后续槽位。NATS 按共享链路读取时钟并检查路由的推送期限。维护保留启动时登记的就绪回调。独立注册表没有工厂，仍可用 `resolve(null)` 推进连接。新增路由的安装预算按维护轮次计算，独立于一秒的重试间隔。

### 5.3 连接共享与副本选择

配置编译时按主机和端口去重。[DirectTransport](../src/backend/direct.zig) 首次解析时一次分配固定的 `Replica` 数组，并从池中取得连续的连接编号。句柄通过编号偏移找到对应副本，使用前校验编号范围和代次。同一个 Worker 的直连实例共享 `BackendPool` 中的 QUIC 设施，分别管理副本状态与接收队列。[路由就绪状态](../src/backend/readiness.zig) 在首个副本成功时报告成功，全部副本都失败时才报告失败。新流在就绪副本间轮询，后续写入和取消都沿原句柄回到同一连接代际。

[NATS 实现](nats_transport.md) 将每条路由编译成一个固定的请求主题。一个 Worker 内引用同名 backend 的路由共享一条 NATS 连接。每条路由仍有独立的随机回程标识、流表、推送状态和 `BackendTransport.id()`。服务端通过队列组选中初始副本。后续 DATA 和取消只能送往该副本返回的地址。

### 5.4 与集群服务发现的边界

控制面 `Coordinator` 管理网关集群的节点成员和生命周期。寻址后端副本由相应的传输实现负责。

### 5.5 演化规则

- 新业务场景只需在目标 realm 下配置 RouteId 和具名 backend 引用。
- 新传输需要增加配置校验、装配、工厂和接口实现。Worker 继续使用同一份路由索引和流接口。
- 热加载允许新增 backend、realm、SNI 别名和 route。修改已有绑定、参数或 endpoint 会使整次重载失败。

## 6. 连接管理策略

### 6.1 Gateway-initiated 模式

网关主动连接 Direct 服务或 NATS 代理。NATS 服务副本也主动连接代理，按路由订阅。

```
┌────────────────────────────────────────────────────────────────┐
│                     连接管理流程                                │
├────────────────────────────────────────────────────────────────┤
│                                                                │
│   网关启动                                                      │
│      │                                                         │
│      ▼                                                         │
│   读取配置，按 ScopedRoute 装配并注册 Transport 实例              │
│   ┌─────────────────────────────────────────────┐              │
│   │ TransportRegistry（ScopedRoute → 实例）      │              │
│   │ ┌─────────────────────────────────────────┐ │              │
│   │ │ 1+0 → DirectTransport 实例 A（聊天）    │ │              │
│   │ │ 2+0 → DirectTransport 实例 B（支付）    │ │              │
│   │ │ 3+0 → NATS Transport  实例 C（协作）   │ │              │
│   │ └─────────────────────────────────────────┘ │              │
│   └─────────────────────────────────────────────┘              │
│      │                                                         │
│      ▼                                                         │
│   收到客户端帧                                                  │
│      │                                                         │
│      ├─── 解析帧头，取 RouteId（Group + RouteKey）              │
│      │                                                         │
│      ▼                                                         │
│   注册表按 ScopedRoute(realm, RouteId) 命中唯一 Transport 实例    │
│      │                                                         │
│      ▼                                                         │
│   实例内部完成寻址/建连/连接复用（对上层黑盒），                  │
│   向后端透传完整帧；中继实例则发布到对应 topic                    │
│                                                                │
└────────────────────────────────────────────────────────────────┘
```

### 6.2 路由状态与共享传输设施

`Router` 负责查表、安装和维护。每个 `DirectTransport` 拥有一组副本。每个 `Replica` 管理一个目标的 DNS、握手、连接代次、退避和接收队列。`Readiness` 对一次解析只通知一次，任一副本可用即成功，所有参与副本失败才报告失败。业务请求只选择已经就绪的副本，未就绪时明确失败。

```text
Worker
  ├── Router → TransportRegistry → DirectTransport A → Replica 1, 2
  │                            ├→ DirectTransport B → Replica 3
  │                            └→ NATS Transport C → Link → NATS
  └── BackendPool
        ├── quic.Config → AsyncClient / UDP / picoquic
        ├── cnx → callback owner
        └── shared receive slots → individual FIFO queues
```

[BackendPool.acquireClient](../src/backend/pool.zig) 按实际传给 `AsyncClient` 的整份 [quic.Config](../src/quic/config.zig) 分组。ALPN、证书路径、校验策略、拥塞控制、超时、流额度和绑定参数都按值比较。不同目标地址可以复用同一组的 UDP socket 和 QUIC 上下文。组间共享 Worker 的接收槽位和配额。`receive.zig` 保证整段接收或整段拒绝，分片时只在末片设置 FIN。

[内部流句柄](../src/backend/transport.zig) 为 96 位。Direct 保留完整 QUIC 流号，高 32 位记录连接编号和代次。NATS 使用低 64 位，线上字段不变。Direct 和 Peer 共享[重连间隔](../src/foundation/backoff.zig)，从 100 毫秒按倍数增长至 25.6 秒，连接就绪后各自清零失败计数。

Direct 和出站 Peer 在连接就绪后使用 picoquic 的保活机制，间隔由双方协商的空闲超时决定。业务静默时后端仍可主动推送。对端失联时仍按 QUIC 超时和现有退避逻辑恢复。客户端连接的空闲策略保持不变。

Direct 交换开流后绑定到具体传输实例和副本代次。连接失败时，已入队数据先交给 Worker。每个副本独立保留一条待消费的故障记录，在消费完成前不重连。[responses.drain](../src/worker/responses.zig) 每次接收一个事件或一条带选择器的故障。事件消费后归还借用的接收槽位，故障由 [completion.failTransport](../src/worker/exchange/completion.zig) 按选择器收尾这一代的交换并释放配额。

NATS 的发布线程独立处理连接和写入。nats.c 订阅回调移交完整消息，通过 `xev.Async` 通知所属 Worker。连接失效时旧回程地址与未发队列一起失效。恢复后服务器重新订阅，旧请求不会自动重放。详情见[连接和故障边界](nats_transport.md#调度和故障)。

### 6.3 跨连接流控与过载

业务请求的每个方向独立控制。[flow.zig](../src/worker/flow.zig) 在转发后采样下游队列，通知上游是否继续发放接收额度，暂停期间保留一条可唤醒记录。两个方向共用同一个在途键。每次维护最多轮询 256 个暂停交换。恢复检查不延长空闲期限，移除路由时同时移除暂停记录。

- Raw QUIC → Direct 和反向响应均按流控制。下游未发数据超过 256 KiB 或 256 个写入片段时暂停，降至 128 KiB 且不超过 128 个片段时恢复。[QUIC 适配器](../src/quic/flow.c) 在所属线程检查固定版本的 picoquic 发送队列及接收方向的终止标记。已发放的额度无法收回。Direct 初始接收窗口受每连接数据槽容量限制，后续补窗取初始窗口和 512 KiB 中的较小值。网关的 Raw QUIC、Direct 和 Peer 单流发送队列另限 2 MiB 与 2,048 个片段，超出时拒绝写入。
- 客户端停止读取已提交请求的回程后，网关继续消费后端数据。即使客户端在下一次维护前已经断开，Worker 仍会恢复后端额度。Direct 仅在排入新的 `MAX_STREAM_DATA` 时驱动自己的 UDP 发送端，避免等待无关收包或协议定时器。
- WSS 共享一条 TCP 连接，NATS 共享代理连接。WSS 输出队列以及 NATS 等待或发布队列在字节数或条数超过一半时反压可控的 QUIC 来源，回落到四分之一后恢复。WSS 与 NATS 作为来源时没有逐流 QUIC 接收额度，沿用各自的有界队列与超限处理。跨节点扇出也不承诺全链路暂停。
- Direct 只合并同一完整句柄、尚未出队且没有 FIN 的队尾数据。每次先计算整段还需要多少新数据槽，确认容量和配额足够后才复制。需要交给 Worker 的控制事件和空 FIN 单独占位，优先使用无载荷槽。后端对推送发出的 `STOP_SENDING` 仅拒收回执，由副本直接结束发送方向，避免打断正文合并。推送在数据出队归还后补充额度。
- Direct 接收数据槽不足、连接或域配额用尽时，[接收池](../src/backend/receive.zig) 清除该流的待处理数据，排入 `unavailable` 并取消该流。每 Worker 预留 4,096 个无载荷控制槽，每副本最多占 256 个。只有预留与普通槽都无法记录终止事件时才关闭对应连接。计数器分别为 `rejected_streams` 和 `terminal_overflows`。

容量和恢复验证见[资源验证](resource_validation.md)。

## 7. 扩展性设计

### 7.1 新增后端服务

在对应配置的目标 realm 下新增一条路由（RouteId 和对应的 backend 名称），装配时会在每个 Worker 的注册表中为这个 `ScopedRoute` 建立独立 Transport 实例；热加载路由由各 Worker 主动预装，也允许先到的请求触发安装。

**网关代码无需修改。**

### 7.2 目的地类型（dest_kind）

传输路径（直连/中继）不在帧头编码——那是服务端的部署决策，由 RouteId 的注册关系决定，客户端无感。帧头只表达"发给谁"：

| dest_kind    | 值   | 说明                                 |
| ------------ | ---- | ------------------------------------ |
| `.gateway`   | 0x00 | 网关本地处理，不转发（控制交换）     |
| `.service`   | 0x01 | 按 RouteId 转给后端服务              |
| `.peer`      | 0x02 | 投递给一个或多个客户端（已实现）     |
| `.multicast` | 0x03 | 投递给一个或多个组播组（已实现）     |
| 其余         | -    | 解码时拒绝（白名单），不留未定义语义 |

"怎么传"由帧数表达而不是由字段表达：一次性交换是一个带 `eof` 的 OPEN，流式交换是 OPEN + N×DATA。详见 `docs/protocol_design.md` §5.2。

### 7.3 RouteId 空间

RouteId = Group（u8，业务组）+ RouteKey（u8，组内场景），共 65536 个使用场景标识，对绝大多数系统足够。

## 8. 组件分层与依赖

网关由自上而下、无环依赖的组件层组成，组装集中在最上层 `app/`（组合根）：

```text
main -> app (composition root)
          |
          +-> wss -----------+
          |                   v
          +-> worker -----> session (pure client-session contract)
          |      |
          |      +-> control / backend / protocol / reactor
          |                                  |
          +--------------------------------> quic --> io
                                               |      |
                                               +--+---+
                                                  v
                                             foundation
```

- app：加载配置、装配组件、拉起进程（`app/config.zig` 装配 RuntimeConfig，`app/bootstrap.zig` 编排 Coordinator 和多 Worker，`app/listeners.zig` 管理监听端口的预绑定与交接）
- worker 运行时持有驱动，数据面持有会话、交换、认证、路由和推送状态
- client 复用 protocol、session 和传输适配，提供原生客户端与 C ABI
- session：无具体 I/O 依赖的客户端会话身份、I/O vtable 与 binding/Worker 双向端口
- wss 处理 TLS/TCP、WebSocket 和 envelope，通过 session 契约向 Worker 报告事件
- control：控制面，节点/Worker 生命周期、SWIM membership 与集群运行器
- backend：后端出口，BackendTransport 接口、直连与 NATS 实现、路由注册表
- reactor：事件反应堆，组装 Endpoint + IoLoop 驱动收发循环
- protocol：帧头编解码与流处理器
- quic：picoquic 引擎封装，并提供 Raw QUIC 到 session 契约的 adapter
- io：事件循环、reuseport 分流、CID、本地交接与节点间 UDP 转发隧道
- foundation：配置、错误、网络地址、时间、异步 DNS

应用装配 WSS 和 Worker。Raw QUIC 的具体回调集中在 Worker 运行时边界。组件遵循统一
约定：单一 `mod.zig` 暴露接口、依赖注入、`init`/`deinit` 生命周期、可单独测试与替换。
详见 [目录设计](directory_design.md) 与 [运行时执行流](execution_flow.md)。

## 9. 审计着眼点

- 组合根持有配置和跨线程资源，每个 Worker 在线程内按逆序释放本地资源。
- 重载目录和实际传输实例的寿命不同。已绑定的 DATA 只能回到原传输和原后端流。
- 交换的请求和响应方向分别结束。批量清理先摘出条目再触发传输动作，避免重复归还配额。
- 解密前的原始包纠偏和解密后的应用消息转交各有独立队列。后者抵达目标 Worker 后只做本地投递。
- 在线状态按连接发布。多设备汇总和群权限由业务端维护。
- `node validation/check-architecture.mjs` 核对公共入口、导入方向和循环引用。模块所有权见 [目录设计](directory_design.md)。

逐行审计仍在进行。重点包括跨两段连接的背压、故障隔离、并发成员快照和热加载失败时的状态。已处理问题和回归证据见 [源码逐行审计](code_audit.md)。
