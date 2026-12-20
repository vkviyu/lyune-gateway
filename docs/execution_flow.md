# Lyune Gateway 运行时执行流

本文按真实代码入口梳理进程启动、客户端接入、认证、请求转发、后端回程、主动推送、
跨位置投递与关闭。它回答“一个事件接下来经过哪些对象、状态归谁、在哪里收敛”；线格式
仍以 [帧协议设计](protocol_design.md) 为准，当前完成度以 [实现状态](status.md) 为准。

## 1. 一张总图

```text
main → app.serve → app.bootstrap.run
  ├── Coordinator / reload / socket groups
  └── runSingleWorker → GatewayWorker.run
        ├── Raw QUIC → ServerDriver → bindings.handleNewConnection
        ├── WSS → Listener → Connection → session.Handler
        ├── maintenanceCallback → maintenance.tick / shutdown / leases
        └── loop.run(.once) 返回 → responses.drainReady → 按需过期回收
                                → server_driver.flushApplicationWrites

bindings → DataPlane.acceptClientSession → ConnectionManager
         → ingress.handleSessionData → dispatchFrame
             ├── .gateway → auth / channels / local control
             └── .service → service.open / append
                            ↓
               Router → BackendTransport
                 ├── Direct → Replica ↔ Go Reactor
                 └── NATS → Link ↔ Broker ↔ Go Reactor
                            ↓
               responses.drainReady → responses.drain
                 ├── PendingAuth → auth.collectAuthResponse
                 ├── Route → forwardResponse
                 └── peer-initiated → egress.handlePush → delivery
                            ↓
                  TransportSession → client
```

从 [GatewayWorker.run](../src/worker/worker.zig) 看每个回调的注册点，再进入 [bindings.zig](../src/worker/bindings.zig) 和 [data_plane.zig](../src/worker/data_plane.zig)。运行时管理驱动和事件循环，业务代码通过 `TransportSession` 回写客户端，通过 `BackendTransport` 访问后端。各模块对应的改动入口见 [目录设计](directory_design.md)。

## 2. 状态所有权

| 状态 | 唯一所有者 | 共享方式 |
| --- | --- | --- |
| 客户端会话、exchange、dest/group 索引 | 所属 Worker 的 `DataPlane` | 不跨线程直接访问；用有界消息交接 |
| WSS TLS/socket/输出队列 | `Listener` 维护的单个 `Connection` | `TransportSession` 是非拥有引用 |
| Raw QUIC Endpoint/连接状态 | 所属 Worker 的 `ServerDriver`/picoquic | callback key 只在接入边界翻译成 `SessionHandle` |
| 后端路由实例 | 每 Worker 的 `DirectFactory` 和 `NatsFactory` | 地址稳定，`TransportRegistry` 保存类型擦除引用 |
| NATS 连接 | 每 Worker 的 `NatsFactory` | 同名后端复用一条连接，按路由令牌分发回程 |
| 后端 QUIC client/接收槽位 | 每 Worker 的 `BackendPool` | 同 Worker 的 DirectTransport 共享设施，不共享业务路由状态 |
| 节点/Worker 生命周期、交接器 | 进程级 `Coordinator` | 原子状态或组件内部同步 |
| realm/route 热加载目录 | 进程级定容表 | 单写者追加，release/acquire 发布 |
| membership 状态 | 独立 SWIM runner 线程 | 单个槽位通过 `Table.lookup` 取一致副本，放置状态按周期更新 |

`SessionHandle` 只在一个 Worker 内定位带 generation 的槽位；`ConnToken` 才是可跨
Worker/节点携带的业务身份。底层指针、fd 和两种身份都不能互相替代。

## 3. 进程启动与装配

### 3.1 配置到进程

1. `main.main` 只解析 `server --config PATH`，调用 `app.serve`。
2. `app.serve` 通过 `foundation.config.load` 做严格 JSON 解析和静态校验，再由
   `app.config.prepare` 生成组件直接可用的 `RuntimeConfig`。
3. `app.bootstrap.run` 屏蔽 SIGHUP，创建并启动 `Coordinator`，再启动专职 reload
   线程。SIGINT/SIGTERM 处理器只翻转 Coordinator 的原子停机标志。
4. 单 Worker 直接进入 `runSingleWorker`，由各驱动创建套接字。多 Worker 先通过
   [listeners.Groups.init](../src/app/listeners.zig) 按 Worker ID 预绑定所有监听端口。
   客户端 QUIC 与可选的节点 QUIC 入口各自挂载 CID 分类器，WSS 使用 TCP 的 `SO_REUSEPORT`。
5. 全部线程创建成功后，主线程打开启动闸门。每个线程通过 `Set.take` 取走自己的一行。
   绑定失败时直接回收已建套接字。若创建线程失败，闸门通知已启动的线程退出，主线程等待它们退出并关闭全部未交接的描述符。
   运行期间任一 Worker 异常退出会终止进程，以免内核重排套接字索引后破坏 CID 归属。

### 3.2 单个 Worker 的构造顺序

`runSingleWorker` 按依赖方向构造：

```text
GatewayWorker.init(Options) + DataPlane.init
  -> c-ares Resolver
  -> BackendPool
  -> DirectFactory + NatsFactory
  -> GatewayWorker.attachRoutes -> Router.attach
  -> optional WSS Listener
  -> GatewayWorker.run()
```

销毁依靠 `defer` 逆序进行。WSS 最先下线，因为关闭会话可能发布 offline。随后等待发布线程和订阅回调退出，释放 NATS 连接与消息。
DirectTransport 必须早于 BackendPool 销毁，因为它要注销连接并归还接收槽位；最后才销毁
Worker 的 driver、event loop 和 ConnectionManager。

### 3.3 Worker 进入事件循环

`GatewayWorker.run` 依次完成：

1. 设置 `running`，向两条进程级交接队列登记 notifier；
2. 向 Coordinator 报告 Worker 已运行；
3. 给客户端 Raw QUIC driver、可选 peer driver 注册连接/流/取消回调；
4. 启动 Raw QUIC driver、抽象 `session.Acceptor`（当前为 WSS）和 peer driver；
5. `Router.start` 异步解析并连接已登记路由，启动统一维护计时器。此时客户端监听已开启，首个可用副本可能仍在握手。
6. 阻塞运行本 Worker 独占的 `xev.Loop`。

## 4. 客户端连接建立

### 4.1 Raw QUIC

```text
UDP packet
 -> io.IoLoop
 -> reactor.ServerDriver.routeInbound
 -> local Endpoint / local Worker handoff / cross-node forward
 -> picoquic handshake complete
 -> bindings.handleNewConnection
 -> quic.session.init(cnx)
 -> DataPlane.acceptClientSession
```

`quic.session` 是 picoquic 到 `TransportSession.VTable` 的唯一客户端适配器。原生 cnx
地址只作为 callback key 存进 ConnectionManager 的定容索引，进入业务路径后全部使用
`SessionHandle`。

### 4.2 WSS

```text
TCP accept
 -> OpenSSL handshake / SNI
 -> HTTP WebSocket Upgrade / Origin + Host-SNI validation
 -> wss.transport creates TransportSession
 -> session.Handler.accept -> bindings.acceptTransportSession
 -> DataPlane.acceptClientSession
```

WebSocket 二进制消息先由 RFC 6455 parser 重组，再由 WSS envelope 还原成 logical stream
事件。单个 WSS Connection 持有 TCP、TLS 和有界输出队列；Worker 只借用会话能力。Listener
结束连接时先回调 `Handler.closed` 使 `SessionHandle` 失效，再回收实现对象。

### 4.3 统一准入

两种 binding 最终都进入 `acceptClientSession`：

1. Coordinator 已 draining 时拒绝；
2. 用握手 SNI 从 `realm.Table` 解析 realm 及其控制路由与认证策略，客户端帧不能修改；
3. ConnectionManager 检查本 Worker 的空闲槽位、回调键唯一性和 realm 公平配额；
4. 分配带 generation 的槽位，写入 `ConnectionContext` 和已解析的认证策略；
5. 返回稳定的 `SessionHandle`。

这里只完成传输连接准入，不等于业务认证成功。

## 5. 客户端上行 Exchange

Raw QUIC stream callback 与 WSS STREAM record 都进入
`ingress.handleSessionData(plane, handle, stream_id, bytes, fin)`：

1. generation 校验，迟到事件无法命中已复用槽位；
2. 校验 stream 方向。客户端只能在 client-initiated bidi stream 发起请求；
3. `ingress/buffers.zig` 调用 `framing.drainFrames`，就地扫描完整帧。仅跨回调的残帧需要保存。
4. 首帧必须是 OPEN；同一 exchange 后续只能是 DATA，目的地在 OPEN 后冻结；
5. 按 `dest_kind` 进入对应分支。

三类上限作用在不同位置。QUIC 的双向流额度由传输层协商。`Buffers.max_partial_frames` 对每条接入连接限制 128 条同时保留的残帧，包括 OPEN 还未完整的流。`dispatch.max_inbound_exchanges_per_connection` 限制 64 个已接纳的上行交换。超过残帧额度时只停止受影响的流。Worker 的后端在途配额和接收槽位另行计算。

### 5.1 `.gateway`

由 Worker 本地处理控制交换：heartbeat/ping、认证、bind/unbind channel、disconnect 等。
控制交换当前必须一次性完成，不创建后端流。认证是例外：请求 body 原样委托到当前连接所属 realm 的认证
route，`PendingAuth` 记录客户端会话与响应策略。

`auth.delegateAuth` 在凭据前加上网关的 `AuthContext{realm, conn_token}`。每次认证只允许一个带 eof 的响应 OPEN，最多缓冲 65,543 字节。超过声明长度会立即结束该次认证并归还配额。完整帧仍需等后端 FIN。收到后，`auth.completeAuth` 校验 grant 并执行以下步骤。

1. 拿到 `dest_id` 后按放置策略决定是否重定向。需要重定向时不会先建立本地在线索引。
2. 同一连接切换身份时，`lifecycle.revokeAdmission` 清理旧身份、群成员和关联临时通道。同一身份续期保留原有关系。
3. 写入认证状态和到期时间，绑定 `(realm, dest_id)`，在新准入时发布 online。
4. 允许回写时，沿原客户端流返回成功或失败帧。

### 5.2 `.service`

1. [service.open](../src/worker/ingress/service.zig) 检查认证策略，用 `ScopedRoute(realm, group, route_key)` 调用 `Router.find`。新声明首次命中时按目录类型调用对应工厂，登记失败归还实例。
2. `inflight.reserveRoute` 检查本 Worker 和 realm 的容量。Direct 选择就绪副本并在后端双向流写入 OPEN。NATS 将 OPEN 和唯一 Reply 地址送入有界发布队列。尚未就绪时明确返回失败。
3. 以 `(transport id, 后端流句柄)` 登记回程。`required` 记下客户端会话和流号。`none` 或已收到 STOP 的响应方向记为 `discard`。登记失败会取消已经打开的后端流。
4. 非终帧在 `InboundExchange` 保存原绑定。`service.append` 通过 `Router.boundTransport` 核对作用域和传输实例，DATA 不能另选副本。最后一帧带 EOF。原生空 FIN 与应用 EOF 的区别在两条后端路径都保留。
5. `none` 在上行完整接纳后向客户端发送空 FIN。业务处理结果不随空 FIN 返回。路由、认证或容量错误仍可通过 `gateway_error` 或流终止通知客户端。

客户端不能在上行请求 `.peer` 或 `.multicast`；这两类下行能力只授予可信后端/peer link。

## 6. 后端回程

### NATS

1. [Router.find](../src/backend/router.zig) 按 `ScopedRoute` 查找已绑定实例。[Transport.sendStreamImpl](../src/backend/nats/transport.zig) 为 OPEN 分配句柄，向所属具名后端的 [Channel](../src/backend/nats/channel.zig) 申请在途额度。绑定前的 DATA 和原始 FIN 保存在 [Request](../src/backend/nats/request.zig) 的 FIFO 中。
2. [发布线程](../src/backend/nats/client.zig) 通过 [broker.zig](../src/backend/nats/broker.zig) 将 OPEN 送入队列组。选中的 [Go 副本](../validation/sdk/backend/nats/stream.go) 在需要续写或响应时先发布专属地址，再进入 [ServeExchange](../validation/sdk/backend/handler.go)。网关收到绑定后按顺序清空 FIFO。
3. 回调将消息交给跨线程队列，`xev.Async` 唤醒 Worker。[Link.pump](../src/backend/nats/factory.zig) 校验连接代际与路由令牌，交给相应路由。普通响应按请求句柄关联，主动推送由 [Pushes](../src/backend/nats/push.zig) 单独跟踪。`responses.drain` 消费事件，`releaseRecv` 归还消息和接收额度。
4. 响应 EOF 与上传结束可以先后到达。两个方向都完成后才能回收请求。STOP 仅终止上传。单向请求通过本地空 FIN 结束，无法由此确认业务已执行。
5. 断线时丢弃旧代待发送消息。每次轮询取出一条失效流，直到旧代清空。尚未开始响应的请求收到 `unavailable`，已开始响应的流收到 `stream_reset`。重连完成新订阅后只接收新请求。

### Direct QUIC

[Replica.readyForWrite](../src/backend/replica.zig) 在发起写入前检查该连接的 QUIC 唤醒时间。长时间暂停后，第一条客户端请求可能早于后端的定时器回调。此时先驱动到期事件，再读取连接状态。新请求分配流之前可以选择另一条已就绪的链路。原有流始终绑定自己的副本和代次，网关不会自动重发已递交的业务数据。

每个 Worker 的 `BackendPool` 按 TLS 身份、ALPN、超时和拥塞算法复用 `AsyncClient`，每组拥有独立 picoquic context/socket。所有组共用一份有界接收槽位 arena。每个 DirectTransport 仍拥有自己的 endpoint 连接状态与队列，
不会共享 RouteId 语义。

`BackendPool` 按 QUIC 连接索引转给 `Replica`，回调数据先放入该副本的有界队列。Worker 阻塞等待 libxev 完成一次 I/O 处理，退出协议栈回调后立刻调用 [responses.drainReady](../src/worker/responses.zig)。Direct 池无占用槽位和待处理故障，且 NATS 没有待消费路由时，直接跳过路由遍历。遍历开始时固定路由数，每次按值取得当前条目。处理事件时按需注册的路由从下一轮开始可见。

| `responses.drain` 中的判定顺序 | 处理 |
| --- | --- |
| 非数据事件 | `handleControl` 处理 STOP、RESET 等方向性终止 |
| 数据命中 `PendingAuth` | `auth.collectAuthResponse` 累积到完整响应再判定 |
| 数据命中 `Route` | `forwardResponse` 向客户端写回或消费 discard 响应 |
| 无映射且为后端主动流 | `egress.handlePush` 解析下行目的地 |
| 其他数据 | 记录孤立响应，不转为推送 |

同轮先消费响应，再处理到期交换。后台应答、跨 Worker 投递、peer 投递和归属调整都可能写入客户端 QUIC。Worker 在重新等待前检查 picoquic 的下次唤醒时间，已就绪时当场驱动发送。WSS 继续由自己的输出队列驱动。

每个借来的 `TransportRecv` 在离开分支时归还一次。副本故障先交付已入队的数据，再按 `failureSelector` 处理该副本、该连接代次的剩余交换。其他副本不受影响。

请求和响应分别结束。后端提前返回 FIN 后，客户端仍可继续上传。只有两个方向都结束，或明确取消、连接关闭、超时、故障时，回程项才可回收。批量清理通过 `inflight.Tables.takeRoutes` 和 `takeAuths` 先摘除再处理回调，配额统一由表维护。

## 7. 后端主动推送与控制

后端主动流没有 client inflight，进入 `egress.handlePush`：

1. 以 `(transport id, backend stream id)` 重组帧；
2. 首帧必须是 OPEN，后续 DATA 不能修改已冻结目的地；
3. `.peer` 按 `(realm, dest_id)` 投递，`.multicast` 按 `(realm, group_id)` 投递；
4. `.gateway` 只允许后端白名单控制：kick、join_group、leave_group；
5. `.service` 在下行无语义，拒绝。

`delivery/control.zig` 解码 `kick_off` 的连接令牌列表。首个 Worker 负责必要的转交，收到交接的 Worker 仅处理本地令牌，避免再次把整批令牌转发出去。

一次性推送直接扇出完整帧；流式推送在 OPEN 时冻结目标会话集合，给每个本地目标调用
`TransportSession.open`，后续 DATA 沿保存的客户端 stream id 写入。WSS 与 Raw QUIC 在此
之后完全共用同一条业务路径。

## 8. 跨 Worker 与跨节点的两类线路

两类交接不能合并：

- **原始 QUIC 包归属纠偏**：发生在解密前。CID 指向同机其他 Worker 时进
  `LocalPacketRouter`；指向其他节点时走 HMAC/replay-protected forward UDP tunnel。
  picoquic/TLS 状态始终留在 CID owner。
- **已解密应用消息投递**：发生在 egress。节点内走 `MessageRouter`，节点间走
  QUIC+mTLS peer link。目标 Worker 只做本地索引投递，不再次选址，避免环路。

[PeerLinks](../src/worker/peer_link.zig) 拥有独立的出站 `AsyncClient`。单帧、流式 OPEN/DATA 和 RESET 写入后直接驱动该客户端。新连接的双向流 ID 从 0 重新开始。连接代次用于拒绝旧流句柄的续写与取消。

WSS TCP 连接一旦被 reuseport accept 到某个 Worker 就不能迁移。认证后得到 dest_id 也
不能反推它的实际 Worker，所以本节点 `.peer` 投递必须查询所有 Worker 的线程私有索引；
连接只存在于其中一个索引，不会重复命中。

## 9. 取消、错误与关闭

- RESET 表示对端中止输入：清 spill/exchange，必要时给后端补 FIN 或 discard；
- STOP 表示对端拒绝响应：required inflight 降级为 discard，并终止本端发送方向；
- WSS 用 RESET/STOP envelope 补齐相同业务语义，可靠输出队列溢出时只关闭慢会话；
- 客户端编码违规关闭整条客户端连接；路由不存在、配额满等业务失败只结束该 exchange；
- 后端单流违规只丢对应推送/响应，不能关闭承载其他用户的整个后端连接，除非底层连接
  已经发生不可恢复故障；
- `bindings.closeClientSession` 先发布 offline，再由 `responses.cancelSession` 终止关联的后端工作，清理流式推送，最后由 `ConnectionManager.removeSession` 摘索引并归还槽位。

## 10. 周期维护与停机

Worker 的 `maintenanceCallback` 负责 WSS 握手超时和延迟销毁、后端重连、presence 与准入续期、
membership 快照刷新、rehome 和指标日志。它标记本轮需要检查 inflight 过期，待 Worker 消费完
已到达的响应后再由 `responses.expire` 执行。

停机由信号处理器置原子标志，Worker timer 在所属线程推进：第一个 Worker 让 Coordinator
广播 left 并进入 draining，所有接入器停止接新连接，存量连接在 deadline 前自然结束；
连接清空或超时后才 `event_loop.stop()`。这保证状态总在其所有者线程内销毁。

## 11. 沿代码做回归

- 新客户端传输实现 `session/` 的会话能力，在 `app` 装配。已有客户端的业务处理共用数据面。
- 新后端传输实现 `BackendTransport` 并向注册表登记，客户端帧无需携带部署路径。
- 先在 `src/worker/tests/` 复现状态迁移，再运行 `./validation/run-core-tests.sh` 验证真实后端和流的两个方向。涉及 UI 或多传输推送时，运行 [IM 验证](validation.md)。
- 组件入口和导入方向由 `node validation/check-architecture.mjs` 检查。剩余风险与审计顺序见 [当前状态](status.md) 和 [源码审计](code_audit.md)。
