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
        ├── maintenanceCallback → 置位 maintenance_due
        └── loop.run(.once) 返回
              ├── 普通 I/O → finishTurn(false)
              ├── 维护到期 → pollShutdown → runMaintenance
              │                 └── 驱动与租约维护 → finishTurn(true) → 指标采样
              └── server_driver.flushApplicationWrites

finishTurn → responses.drainReady
           → 维护到期时清理超时交换、回收推送、复查暂停流

bindings → DataPlane.acceptClientSession → ConnectionManager
         → ingress.handleSessionData → dispatchFrame
             ├── .gateway → auth / channels / local control
             └── .service → service.open / append
                            ↓
               首次提交 → Target.resolve / open → BackendTransport
               DATA 和空 FIN → Router.findById → 原后端传输
                 ├── Direct → Replica ↔ Go Reactor
                 └── NATS → Link ↔ Broker ↔ Go Reactor
                            ↓
               responses.drainReady → responses.drain
                 ├── 接收故障和方向控制 → completion.failTransport / handleControl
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
   [app.config.prepare](../src/app/config.zig) 生成组件直接可用的 `RuntimeConfig`。
   Raw 与 peer 各持独立的 `quic.Config`，只有 peer 端口要求客户端证书。WSS 直接使用
   `wss.listener.Config`。Direct 的实例地址和出站 `quic.Config` 在加载时分别编译。
3. `app.bootstrap.run` 屏蔽 SIGHUP，创建并启动 `Coordinator`，再启动专职 reload
   线程。SIGINT/SIGTERM 处理器只翻转 Coordinator 的原子停机标志。
4. 单 Worker 直接进入 `runSingleWorker`，由各驱动创建套接字。多 Worker 先通过
   [listeners.Groups.init](../src/app/listeners.zig) 按 Worker ID 预绑定所有监听端口。
   客户端 QUIC 与可选的节点 QUIC 入口各自挂载 CID 分类器，WSS 使用 TCP 的 `SO_REUSEPORT`。
5. 全部线程创建成功后，主线程打开启动闸门。每个线程通过 `Set.take` 取走自己的一行。
   绑定失败时直接回收已建套接字。若创建线程失败，闸门通知已启动的线程退出，主线程等待它们退出并关闭全部未交接的描述符。
   运行期间任一 Worker 异常退出会终止进程，以免内核重排套接字索引后破坏 CID 归属。

启动与热加载先用 [RoutingPlan](../src/app/routing_plan.zig) 收集新增项。热加载以上次成功加载的配置为基线，按 realm ID、忽略 ASCII 大小写的 SNI 和作用域路由比对，顺序变化不触发追加。删除、迁移已有域名或改变已有路由会拒绝整批配置。临时索引在本次操作结束时释放。

[appendRouting](../src/app/config.zig) 只为新增路由编译所需的后端配置。同一批引用同一具名后端的路由共享编译结果，Direct 连接预算仍按每条路由的唯一端点数分别累计。无新增域名和路由的加载只替换比对基线。分配或容量检查失败时，路由和域名的可见长度都不变。成功后以一次原子写发布两张表的可见长度。Worker 每轮维护最多检查 8 个新条目，按目录类型调用相应工厂并启动建连，失败后继续检查后续条目并在下一轮扫描重试。默认域在启动时直接保存准入策略，不分配命名域的 SNI 槽位。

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

`GatewayWorker.run` 的顺序决定了回调何时可以安全访问业务状态。

1. 向原始包队列和应用消息队列分别登记 `xev.Async`，注册接收回调，再通知 Coordinator 本 Worker 已运行。注册时会补发积压通知。两种通知共用 `notificationCallback`，按 `Completion` 地址分派到 `drainPackets` 或 `drainMessages`。回调只消费对应的队列。
2. 启动 Raw QUIC 监听器、可选 WSS 接入器和可选 peer 监听器。每个 QUIC 驱动在开始收包前将一份 [Callbacks](../src/quic/endpoint.zig) 交给 Endpoint。客户端和 peer 的握手回调不同，只有客户端接收 DATAGRAM。
3. `Router.start` 异步连接已登记的后端，安排维护定时器。此时客户端监听已开启，首个可用副本可能仍在握手。
4. 在 Worker 线程运行 `xev.Loop`。每轮处理就绪的后端响应、到期交换和待发送数据。回调通过 `loop.stopped()` 判断是否继续注册。退出时先注销唤醒源，再销毁驱动和事件循环。

## 4. 客户端连接建立

### 4.1 Raw QUIC

```text
UDP packet
 -> io.IoLoop
 -> reactor.ServerDriver.routeInbound
 -> local Endpoint / local Worker handoff / cross-node forward
 -> picoquic ready → Endpoint.callbacks.on_ready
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

传输握手完成后，[ConnectionContext](../src/worker/context.zig) 用 `allowsBusiness` 判断能否新开业务交换，用 `isAdmitted` 判断能否续租。可选认证允许匿名业务。绑定通道、发送上行数据报和按目的地或组投递时，`canUseBindings` 还会检查当前身份的有效期。身份到期后，维护扫描尚未解绑也不能沿用旧绑定。流式推送在下一帧重置并摘除失效接收方，其他接收方继续。

## 5. 客户端上行 Exchange

Raw QUIC stream callback 与 WSS STREAM record 都进入
`ingress.handleSessionData(plane, handle, stream_id, bytes, fin)`：

1. generation 校验，迟到事件无法命中已复用槽位；
2. [StreamType.fromStreamId](../src/session/stream.zig) 校验流号在 `[0, 2^62)` 内。低两位为 `00` 的流可发起请求，`01` 是网关推送流，客户端只能用空 FIN 收尾。越界流号和单向流不能承载应用帧。
3. [frame_buffers.zig](../src/worker/frame_buffers.zig) 调用 `framing.drainFrames`，就地扫描完整帧。帧边界对齐时直接借用输入字节。跨回调时保留残帧，早于 OPEN 的 STOP 也可以占用一个空载荷位置。完整帧交给 `onFrame`，返回 `false` 停止本次分发，处理错误直接交给调用方。用残帧拼出的完整帧在处理后清空，拒绝时也不会重放。
4. 首帧必须是 OPEN；同一 exchange 后续只能是 DATA，目的地在 OPEN 后冻结；
5. 按 `dest_kind` 进入对应分支。

业务拒绝已解析的 OPEN 时，立即停止解析本批后续帧，若尚未收到 FIN，还会停止该流的接收方向。收到 FIN 时仍有残缺帧，则按输入中断清理，不能把截断的 DATA 作为正常请求尾部提交。Peer 单帧投递与 FIN 同批到达时直接扇出并结束返回方向。若 FIN 尚未到达，投递前先在本连接的 64 个输入位置中占用一项，保留完成标记至 FIN 或 RESET。即使其他流先完成并淘汰了旧的流历史，等待结束的流仍有自己的记录。

三类上限作用在不同位置。QUIC 的双向流额度由传输层协商。`ClientBuffers.max_partial_frames` 对每条接入连接允许同时保留 128 条残帧或先于首字节到达的 STOP。同一流收到后续分片仍只占一个位置。`dispatch.max_inbound_exchanges_per_connection` 限制 64 个已接纳的上行交换。超过残帧额度时只停止受影响的流。Worker 的后端在途配额和接收槽位另行计算。

[InboundExchange](../src/worker/context.zig) 记录输入方向和返回方向。读 DATA、FIN、RESET 时先看 `input`。

| `input` | 保存什么 | 下一步 |
| --- | --- | --- |
| `service` | 后端路由、传输实例、流句柄、响应模式和提前到达的传输 FIN | DATA 继续写原流，收到应用 EOF 后转为 `complete` |
| `peer` | 对等节点推送在本节点的会话号 | DATA 只写 OPEN 时选定的目标 |
| `complete` | 无需后续输入 | 拒绝多余 DATA，等待传输层收尾 |

`response_closed` 独立记录返回方向。STOP 先于 OPEN 或在分片中途到达时，由 `ClientBuffers` 保存状态。没有 FIN 的空 WSS STREAM 不改变该状态。OPEN 收齐时，输入条目接过这个状态，认证和业务在途记录也会保存是否需要回写。`ConnectionContext.finishResponse` 统一处理控制回复、认证回复和空 FIN，迟到的 STOP 不会再重置已结束的回复。`retireInput` 释放残帧和输入条目，已提交请求的回程仍由 `inflight` 管理。

### 5.1 `.gateway`

[ControlType.clientRequestMode](../src/protocol/frame.zig) 给出客户端能发起的控制操作和应答模式。心跳、Ping、认证和通道绑定或解绑使用 `required`，主动断开使用 `none`。其余控制码不能由客户端发起。请求和单向控制帧共用 `encodeControlFrame`，复用请求操作码的回执通过 `encodeControlReply` 明确使用 `none`。

控制交换只有一个 OPEN。Worker 本地处理心跳、Ping、通道操作和断开。认证由当前 realm 指定的服务处理，`PendingAuth` 记录客户端会话与响应策略。

`auth.delegateAuth` 在凭据前加上网关的 `AuthContext{realm, conn_token}`。每次认证只允许一个带 eof 的响应 OPEN，最多缓冲 65,543 字节。超过声明长度会立即结束该次认证并归还配额。完整帧仍需等后端 FIN。收到后，`auth.completeAuth` 校验 grant。

1. [redirect.toHome](../src/worker/redirect.zig) 按 `dest_id` 和放置策略决定是否重定向。需要重定向时不会先建立本地在线索引。
2. [lifecycle.admit](../src/worker/lifecycle.zig) 统一处理首次登录、续期和身份切换。切换身份时，`lifecycle.revokeAdmission` 清理旧身份、群成员和关联临时通道。只有旧准入尚未过期且身份相同时，续期才保留成员关系。过期后即使后台巡检尚未访问该槽位，同一身份重新认证也先回收旧关系。
3. 写入认证状态和到期时间，绑定 `(realm, dest_id)`，在新准入时发布 online。
4. 允许回写时，沿原客户端流返回成功或失败帧。

### 5.2 `.service`

1. [service.open](../src/worker/ingress/service.zig) 检查认证策略，通过 `Target.resolve` 用 `ScopedRoute(realm, group, route_key)` 调用 `Router.getOrInstall`。请求早于预装时也能触发安装，登记失败归还实例。
2. [Target.open](../src/worker/exchange/submit.zig) 调用 `inflight.Tables.reserve` 检查 Worker 和 realm 配额。回程表和客户端输入表先预留空间，失败时不发请求。Direct 选择就绪副本写入 OPEN，NATS 把 OPEN 和 Reply 地址放入有界发布队列。
3. 发送成功后，`commitRoute` 用 `(transport id, 后端流句柄)` 登记回程并扣减配额。提交和输入登记都不再分配内存。`Route.owner` 只存一份客户端身份。`none` 或已收到 STOP 时通过 `response_suppressed` 停止回写，未完成的上传仍归原会话管理。认证和生命周期通知同样在发送前预留回程空间。
4. 非终帧在 `InboundExchange.input.service` 保存原绑定。`service.append` 通过 `Router.findById` 找回原实例，DATA 和空 FIN 使用原流句柄。传输实例由工厂持有，注册后地址稳定。应用 EOF 随最后一个 DATA 传递。没有应用 EOF 时，同一入口只补后端空 FIN。若后端已停止接收，等待已排队的控制事件处理，不重复向已发送 FIN 的客户端发 STOP。
5. `none` 在上行完整接纳后向客户端发送空 FIN。业务处理结果不随空 FIN 返回。路由、认证或容量错误仍可通过 `gateway_error` 或流终止通知客户端。

客户端不能在上行请求 `.peer` 或 `.multicast`。只有可信后端和 peer 链路可以发起这些投递。

## 6. 后端回程

### NATS

1. [Router.getOrInstall](../src/backend/router.zig) 按 `ScopedRoute` 查找已绑定实例。[Transport.sendStreamImpl](../src/backend/nats/transport.zig) 为 OPEN 分配句柄，向所属具名后端的 [Channel](../src/backend/nats/channel.zig) 申请在途额度。绑定前的 DATA 和原始 FIN 保存在 [Request](../src/backend/nats/request.zig) 的 FIFO 中。
2. [发布线程](../src/backend/nats/client.zig) 通过 [broker.zig](../src/backend/nats/broker.zig) 将 OPEN 送入队列组。选中的 [Go 副本](../validation/sdk/backend/nats/stream.go) 在需要续写或响应时先发布专属地址，再进入 [ServeExchange](../validation/sdk/backend/handler.go)。网关收到绑定后按顺序清空 FIFO。
3. 回调将消息交给跨线程队列，`xev.Async` 唤醒 Worker。[Link.pump](../src/backend/nats/factory.zig) 校验连接代际与路由令牌，交给相应路由。普通响应按请求句柄关联，主动推送由 [Pushes](../src/backend/nats/push.zig) 单独跟踪。`responses.drain` 消费事件，`releaseRecv` 归还消息和接收额度。
4. 响应 EOF 与上传结束可以先后到达。两个方向都完成后才能回收请求。STOP 仅终止上传。单向请求通过本地空 FIN 结束，无法由此确认业务已执行。
5. 断线时丢弃旧代待发送消息。每次轮询取出一条失效流，直到旧代清空。尚未开始响应的请求收到 `unavailable`，已开始响应的流收到 `stream_reset`。重连完成新订阅后只接收新请求。

### Direct QUIC

[Replica.readyForWrite](../src/backend/replica.zig) 在发起写入前检查该连接的 QUIC 唤醒时间。长时间暂停后，第一条客户端请求可能早于后端的定时器回调。此时先驱动到期事件，再读取连接状态。新请求分配流之前可以选择另一条已就绪的链路。原有流始终绑定自己的副本和代次，网关不会自动重发已递交的业务数据。

每条 Direct 路由首次解析时一次分配整个副本数组，并从 Worker 连接池领取连续编号。分配失败可以重试。续写先检查编号是否属于该数组，再由副本核对连接代次。每个 Worker 的 `BackendPool` 按完整的出站 `quic.Config` 复用 `AsyncClient`。连接池与 SIGHUP 校验都通过 [foundation.config.eql](../src/foundation/config.zig) 按内容比较参数。每组拥有独立的 picoquic 上下文和独占端口的 UDP 套接字。多个 Worker 共享的监听端口由[启动层](../src/app/listeners.zig)预先绑定。各组共享一份有界接收槽位池。每条 Direct 路由仍有独立的副本连接状态和接收队列。

[DirectTransport](../src/backend/direct.zig) 在握手前按连接的接收槽上限约束初始窗口。服务流在提交请求时接管流控，后续额度取决于客户端写队列。后端推送在首次收到未结束的数据时接管流控，归还接收槽后再尝试补窗。

`BackendPool` 按 QUIC 连接索引转给 `Replica`，回调数据先放入该副本的[有界队列](../src/backend/receive.zig)。同一流的连续非空数据先填充未结束的队尾，只有最后一段可以携带 FIN。需要通知 Worker 的控制事件和空 FIN 优先使用预留元数据，保持队列顺序。推送流的 STOP 仅关闭回执方向，不插入正文队列。Worker 阻塞等待 libxev 完成一次 I/O 处理，退出协议栈回调后由 `finishTurn` 调用 [responses.drainReady](../src/worker/responses.zig)。Direct 池无占用槽位和待处理故障，且 NATS 没有待消费路由时，直接跳过路由遍历。遍历开始时固定路由数，每次按值取得当前条目。处理事件时按需注册的路由从下一轮开始可见。

| `responses.drain` 中的判定顺序 | 处理 |
| --- | --- |
| 传输失败 | `completion.failTransport` 按实例和故障选择器回收推送、业务和认证 |
| 非数据事件 | `completion.handleControl` 处理 STOP、RESET 等方向性终止 |
| 数据命中 `PendingAuth` | `auth.collectAuthResponse` 累积到完整响应再判定 |
| 数据命中 `Route` | `forwardResponse` 向客户端写回或消费 discard 响应 |
| 无映射且为后端主动流 | `egress.handlePush` 解析下行目的地 |
| 其他数据 | 记录孤立响应，不转为推送 |

同轮先消费响应，再处理到期交换和[暂停流的唤醒](architecture.md#63-跨连接流控与过载)。后台应答、跨 Worker 投递、peer 投递和归属调整都可能写入客户端 QUIC。Worker 在重新等待前检查 picoquic 的下次唤醒时间，已就绪时当场驱动发送。WSS 继续由自己的输出队列驱动。

[BackendTransport.receive](../src/backend/transport.zig) 返回空闲、借用事件或携带选择器的故障。仅借用事件需要调用一次 `releaseRecv`。Direct 先交付已入队的数据，再逐个返回故障副本及其代次。同一轮处理完所有局部故障才检查超时。整个传输关闭时停止本轮轮询。NATS 对单流故障继续返回流级事件。

请求和响应分别结束。后端提前返回 FIN 后，客户端仍可继续上传。只有两个方向都结束，或明确取消、连接关闭、超时、故障时，回程项才可回收。[Tables.sweep](../src/worker/inflight.zig) 逆序遍历两个紧凑数组。每次用末项填补移除位置，归还 realm 配额，再把条目交给回调。游标不跨回调持有表内指针。近期没有截止时间时跳过过期扫描。到期扫描同时收集幸存路由的最近活动时间和待认证项的创建时间。两张表都遍历完后，`Sweep.finish` 用最小值计算下一次截止时间。回调期间如果提交了新条目或替换了旧条目，则保留更早的提示，下轮复查，避免错过已扫描位置上的变化。

后端 RESET 或故障可立即归还在途配额。若客户端已经发送应用 EOF，入口继续保留 `.complete`，等待这一方向的 FIN 或 RESET。业务和认证都遵守这一规则，避免同一条流在等待 FIN 时再次接受 OPEN。

## 7. 后端主动推送与控制

后端主动流由 `egress.handlePush` 按 `(transport id, backend stream id)` 重组帧。[FrameHeader.isPushOpen](../src/protocol/frame.zig) 统一检查 Direct 和 NATS 的下行首帧。投递使用 `response_mode=none`。`.peer` 按 `(realm, dest_id)` 选址，`.multicast` 按 `(realm, group_id)` 选址。只有单帧组播能指定 `unreliable`。后续 DATA 沿用 OPEN 的投递关系。

Direct 在归还推送的终止事件时检查返回方向。正常结束且没有回报时补空 FIN，上传中止时补 RESET。已发回报、已拒绝的流和收到 STOP 的流不再写入。NATS 只在请求回报时才有回复主题。

[连接控制](../src/worker/delivery/control.zig) 只在本节点执行。入口按令牌中的节点和 Worker 去重，其他本地 Worker 收到交接后只处理自己的令牌。异节点令牌不经 Peer 转发。请求回报时，`kick_off` 将未受理令牌列入回报。两种组成员变更只统计未命中数。

[PushBuffers](../src/worker/frame_buffers.zig) 按 Worker 保存最多 256 条残帧，两个后端使用相同流号也不会拼到一起。表满时仍可处理完整帧或续接已有残帧。后端 RESET、分帧失败、缺少应用 EOF 的 FIN 或连接故障都会清理相应的残帧和推送会话。

[egress](../src/worker/egress.zig) 在同批出现应用 EOF 时停止解析。若传输 FIN 尚未到达，先为流预留等待记录，再投递尾帧。每 Worker 另有 256 个等待位置。满载时仅拒绝需要新位置的流，EOF 与 FIN 一同到达的流仍可完成。已投递的前缀和 OPEN 回报无法撤回。等待记录、后端残帧和未完成推送的静默回收期限为 60 秒。客户端发来 STOP 时从冻结集合移除对应接收者，其他接收者继续。

[RouteSet.targets](../src/worker/delivery/routes.zig) 计算需要转交的 Worker 和节点。空目标列表不产生交接。`RouteSet.fromPeer` 只选择本机其他 Worker。`send` 返回实际受理的位置。两张节点位图由 [Egress](../src/worker/push_state.zig) 按 `cluster.max_nodes` 预分配，同步投递时分别用来去重和记录受理结果。下一次投递可以复用它们，跨回调状态只保存在推送会话中。用户回报会计入其他 Worker 和候选节点的受理结果。群回报按发起 Worker 的本地投递结果生成。两类回报都不能证明终端已读。

- 一次性推送由 [fanout](../src/worker/delivery/fanout.zig) 查询本地连接，可靠推送保留原帧。组数据报跳过列表前缀并按接收连接改写 channel。[Datagrams](../src/worker/datagrams.zig) 在同一块内存中分开保存本地数据报和跨 Worker、跨节点的组帧。上行数据报只有需要转交时才编码组帧。
- [流式推送](../src/worker/delivery/streaming.zig) 在 OPEN 校验目标并分配会话，冻结本地连接令牌、客户端流号、已受理的 Worker 和节点流。会话 ID 为零表示空槽。后端和 Peer 入口生成新 ID，跨 Worker 交接沿用信封中的 ID，接收方只投递本地连接。后端请求回报时，逐目标记录不可达项。本地接收者达到上限后停止开流，剩余目标仍按实际交接结果计入回报。达到节点数上限时停止开新节点流。接收者漏掉 DATA 后会退出后续投递。跨 Worker 队列恢复后，发起方下次续写或中止时只给漏帧的 Worker 发送作废信号。如果直到发送结束都无法入队，接收方在会话静默 60 秒后回收并重置未完成的流。

推送会话记录来源。后端流超时会取消对应传输句柄。Peer 流超时会按连接代次和流号清掉输入交换与残帧，并结束两端尚未完成的方向。本机交接的最后一个接收者退出时立即释放会话，之后到达的 DATA 和作废信号直接丢弃。同一身份在有效期内续期保留原推送，撤销准入或替换身份时从所有接收集合移除该连接并重置旧流。

## 8. 跨 Worker 与跨节点的两类线路

[io/handoff.zig](../src/io/handoff.zig) 中的两类队列共用环形存储实现，各有独立的容量和唤醒源。`send` 将实际载荷复制进预分配槽位。每条队列额外保留一个槽位，单个消费者可以在锁外读出 `pop` 返回的切片，直到该队列再次出队或销毁。异步留存前须复制。

- **原始 QUIC 包归属纠偏**：发生在解密前。CID 指向同机其他 Worker 时进
  `LocalPacketRouter`，本机交接保留客户端或 Peer 监听器标识。客户端包指向其他节点时走 forward UDP tunnel。Peer 监听器不使用客户端回程隧道。picoquic 和 TLS 状态始终留在 CID 所属 Worker。
- **已解密应用消息投递**：发生在 egress。节点内走 `MessageRouter`，节点间走
  QUIC+mTLS Peer 链路。节点间只允许用户和组投递，接收节点可再做一次本机交接。收到交接的 Worker 只查自己的索引。

[PeerLinks](../src/worker/peer_link.zig) 拥有独立的出站 `AsyncClient`。`prepare` 在一次同步扇出中借用原帧。需要改写 realm 时，只在第一条就绪链路发送前复制一次，后续节点复用这份帧。每条链路独立分配流号，跨回调仅保留流句柄。单帧、流式 OPEN/DATA 和 RESET 写入后直接驱动该客户端。新连接的双向流 ID 从 0 重新开始。初始双向流额度直接使用协商的流数量，只有分配下一个流号时才加 4。已断开且退出新旧成员视图的节点在重试时释放槽位，活跃链路不会被挤出。链路表统一分配连接代次。旧流的续写和取消只查表，不占新槽位。

WSS TCP 连接一旦被 reuseport accept 到某个 Worker 就不能迁移。认证后得到 dest_id 也
不能反推它的实际 Worker，所以本节点 `.peer` 投递必须查询所有 Worker 的线程私有索引；
连接只存在于其中一个索引，不会重复命中。

## 9. 取消、错误与关闭

- 客户端 RESET 中止输入。[入口](../src/worker/ingress.zig) 清理残帧，取消尚未完成的业务上传，或中止对应的 Peer 推送。已完整提交的业务和认证保留回程。没有活跃输入和残帧时，Raw QUIC 查询[原生接收状态](../src/quic/flow.c)，WSS 查询[已占用的逻辑流号](../src/wss/streams.zig)。低编号 QUIC 流的首次 RESET 可以晚于其他流的 FIN。收到完整 OPEN 后，帧边界上的 FIN 可以代替业务 EOF。未收到 OPEN 的空流、仅有 DATA 的流和截断帧都单独重置，连接上的其他流继续。
- 客户端 STOP 拒收回复。仍在上传的业务按原后端句柄停止回写。尚未提交的输入只记住 STOP。已提交且没有后端句柄时，才按客户端会话和流号查找在途项。后端响应仍需消费。对服务端发起的推送，STOP 仅摘除对应接收者。
- WSS 的 RESET 和 STOP 共用这套方向处理。可靠输出队列溢出只关闭慢会话。瞬时消息入队失败计入 `datagrams_dropped`，连接保持开放。
- 客户端分帧违规关闭该连接。路由不存在、配额满等业务失败只结束当前交换。后端单流违规只终止对应推送或响应，连接故障才按后端故障范围清理。
- `bindings.closeClientSession` 按连接角色清理。Peer 连接只中止登记在输入流上的推送会话。客户端连接先发布 offline，再由 [completion.cancelSession](../src/worker/exchange/completion.zig) 终止关联的后端工作，清理本地推送接收者。两种连接最后都由 `ConnectionManager.removeSession` 摘索引并归还槽位。

## 10. 周期维护与停机

`maintenanceCallback` 仅设置到期标志。事件循环返回后先检查停机状态，再由 `GatewayWorker.runMaintenance` 处理 WSS 握手与延迟销毁、后端连接、放置视图、租约和节点链路。日常 I/O 和定时维护共用 `finishTurn`。同轮先消费已入队的响应和推送，再由 [completion.expire](../src/worker/exchange/completion.zig) 回收超时交换，清理过期推送，复查暂停流。采样完成后重新安排维护定时器。

[Maintenance](../src/worker/maintenance.zig) 为准入到期和租约刷新共用一个 [clientBatch](../src/worker/connection.zig) 游标，按访问过的槽位计费，包括空槽与节点连接。先撤销已过期的准入，仅在发现到期续租时才重访本批次。这样离线事件可以优先使用剩余配额。目标是在 15 秒续租周期内遍历三次。以 10,000 个槽位为例，10 毫秒和 250 毫秒维护间隔分别对应每轮 20 和 500 个槽位。迁移另有游标，每轮最多检查 16 个槽位。事件循环延迟会影响实际完成时间。

### 10.1 运行指标

- [metrics.Sampler](../src/worker/metrics.zig) 在首次维护时采样，以后每分钟采样，`SIGUSR1` 可请求一次即时快照。`[HEALTH]` 报告每个 Worker 的就绪状态、目录安装、暂停交换和过载回退。`[METRICS]` 中 `push_sessions` 是当前会话数，`push_refused` 累计记录推送会话表已满的次数。
- `packets_enqueued`、`packets_dropped` 与 `messages_enqueued`、`messages_dropped` 分别统计原始包和应用消息交接，按目标 Worker 累计。拒绝计数包含队满、载荷过长和应用消息配额拒绝。重复尝试会分别计数。
- `datagrams_in` 统计入口数据报，`datagrams_dropped` 还包括扇出时的发送失败。一次输入可能有多个接收者，这两个数不能直接计算网络丢包率。
- 开启节点链路后，`[PEER_METRICS]` 记录对等链路的写入与拒绝次数。`[NATS_METRICS]` 的连接和队列指标见 [NATS 后端](nats_transport.md)。
- [SWIM 线程](../src/control/membership/runner.zig) 每分钟独立输出 `[SWIM_METRICS]`，包括活跃对端、健康倍率、解码与认证失败、地址不符和同步分片等信息。

即时采样和 Prometheus 导出命令见[本地健康检查与指标](operations.md)。

### 10.2 有序停机

停机信号只设置原子标志。Worker 在维护到期的那一轮事件循环返回后通过 `pollShutdown` 调用 `Coordinator.pollDrain`，由首个调用向 SWIM 线程请求一次 `left` 广播，其余调用轮询同一个结果。等待期间继续处理 I/O。发送结束后拒绝新连接，发送失败或 2 秒超时会记录一次警告并进入本地排空。各 Worker 在节点切换到 `draining` 后才开始计算存量连接的排空期限，客户端清空或达到期限后由所属线程停止事件循环。排空期间按预算扫描一轮客户端，向有 `dest_id` 的连接发送其他存活节点的重连提示。现有交换可继续处理。

## 11. 沿代码做回归

- 新客户端传输实现 `session/` 的会话能力，在 `app` 装配。已有客户端的业务处理共用数据面。
- 新后端传输实现 `BackendTransport` 并向注册表登记，客户端帧无需携带部署路径。
- 先在 `src/worker/tests/` 复现状态迁移，再运行 `./validation/run-core-tests.sh` 验证真实后端和流的两个方向。涉及 UI 或多传输推送时，运行 [IM 验证](validation.md)。
- 组件入口和导入方向由 `node validation/check-architecture.mjs` 检查。剩余风险与审计顺序见 [当前状态](status.md) 和 [源码审计](code_audit.md)。
