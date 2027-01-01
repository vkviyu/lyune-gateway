# Lyune Gateway 目录结构文档

## 1. 组件化分层思想

以 `src/` 的一级子目录为组件。阅读时先看公开入口，再看持有状态的类型，最后读回调和错误路径。

- 通过一个 `mod.zig` 暴露清晰的公共接口，外部只依赖 `mod.zig`，不直接伸手进内部文件；
- 依赖通过参数注入（allocator、io、config、其它组件的接口），不依赖隐藏的全局单例；
- 有明确生命周期：`init` → 使用 → `deinit`；可单独测试、可替换实现；
- 依赖方向严格自上而下、无环：上层组件依赖下层，下层不反向依赖上层。

组件的「组装」集中在最上层的 `app/`（组合根），业务逻辑分散在各组件内部。

## 2. 分层总览（自上而下）

```
app/          组合根：加载配置、装配组件、拉起进程
  │
worker/       单个事件循环的运行时与数据面，会话、认证、Exchange 和投递
client/       原生客户端核心，供 C ABI 和 Node/Electron 绑定使用
wss/          浏览器/TCP 客户端 binding：TLS、WebSocket、逻辑多流、有界队列
session/      客户端 binding 与 Worker 共享的纯会话契约
control/      控制面：节点/Worker 生命周期（网关集群自身，不含后端寻址）
backend/      后端出口：BackendTransport 接口、Direct 与 NATS、路由注册表
reactor/      事件反应堆：组装 Endpoint + IoLoop，驱动收发循环
protocol/     帧协议：帧头编解码、流处理器
quic/         QUIC 引擎：picoquic 绑定与封装
io/           I/O 与内核态分流：事件循环、reuseport、CID、跨 Worker 交接
foundation/   基础设施：配置、错误、网络地址、时间、异步 DNS
```

## 3. 从改动目标找到入口

以下路径均从仓库根目录开始。流程图和生命周期见 [运行时执行流](execution_flow.md)。

| 要修改的内容 | 入口 | 需要一起检查 |
| --- | --- | --- |
| 构建目标、C 依赖、系统 SDK | [build.zig](../build.zig) | `build/native.zig` 装配依赖，`sources.zig` 维护源文件清单，`macos.zig` 选择本机构建头文件。`libs/` 由子模块管理 |
| 配置、启动和重载 | [src/app/mod.zig](../src/app/mod.zig) | `foundation/config.zig`、`app/config.zig`、[routing_plan.zig](../src/app/routing_plan.zig)、`bootstrap.zig`、`listeners.zig`、`reload.zig` 和 `config/` 样例 |
| 线格式、前缀或响应模式 | [src/protocol/mod.zig](../src/protocol/mod.zig) | `validation/sdk/protocol`、`validation/web-client/src/wss` 和协议样本 |
| 会话事件和传输能力 | [src/session/mod.zig](../src/session/mod.zig) | `quic/session.zig`、`wss/transport.zig`、`worker/bindings.zig` |
| 鉴权、服务调用或推送 | [src/worker/mod.zig](../src/worker/mod.zig) | 先定位下表中的状态所有者，再读对应的 `worker/tests/` 用例 |
| NATS 中继与服务端适配器 | [网关](../src/backend/nats) 与 [Go SDK](../validation/sdk/backend/nats) | `factory.zig`、`transport.zig`、`request.zig`、`broker.zig` 及 `server.go` |
| 直连副本与后端调度 | [src/backend/mod.zig](../src/backend/mod.zig) | `router.zig`、`direct.zig`、`replica.zig` 和 `integration_test.zig` |
| 原生客户端及语言绑定 | [src/client/mod.zig](../src/client/mod.zig) | `src/client_sdk.zig`、`src/client/lyune_client.h` 和 `bindings/node/` |
| Go 客户端传输 | [sdk/client](../validation/sdk/client) 与 [internal/wss](../validation/sdk/internal/wss) | `dial.go` 决定建连和回退，[retry.go](../validation/sdk/client/retry.go) 管理 WSS 回退时的并发 QUIC 候选连接，`transport.go` 统一流操作，[protocol/wss.go](../validation/sdk/protocol/wss.go) 编解码信封 |
| Go 客户端、后端及示例应用 | [validation/go.work](../validation/go.work) | [Go SDK](go_sdk.md)、`validation/client-agent/`、`validation/reactor/`、`validation/web-client/` |

## 4. 网关组件职责

### app/ 和 worker/ 的分界

`main.zig` 解析命令行。`app.serve` 读取配置，`app.config.prepare` 创建运行时配置，`app.bootstrap.run` 组装进程。多 Worker 启动时，[app/listeners.zig](../src/app/listeners.zig) 预绑定每个 Worker 的客户端、节点和 WSS 套接字。启动闸门放行后，每个线程只取走自己的一组。`GatewayWorker.Options` 接收 QUIC 套接字、共享对象和容量。应用随后接入后端工厂和可选的 WSS 监听器。

| `src/worker/` 文件 | 持有的状态或执行的工作 |
| --- | --- |
| [worker.zig](../src/worker/worker.zig) | 事件循环、QUIC 驱动、节点链路、通知和停机。`run` 组织每次 I/O，`runMaintenance` 执行定时维护，`finishTurn` 处理回程和期限 |
| [data_plane.zig](../src/worker/data_plane.zig) | 每个 Worker 一份 `DataPlane`，持有连接表、回程表、后端路由器、推送和放置状态。借用协调器、时钟及可选节点链路 |
| [bindings.zig](../src/worker/bindings.zig) | 将 Raw QUIC 回调和 `session.Handler` 转成数据面事件，关闭时按会话代次清理 |
| `context.zig`、`connection.zig`、`index.zig`、`groups.zig` | 单会话状态、槽位与代次、连接及目标索引、组成员关系。回调键直接使用 `foundation.FixedIndex`，用户设备链和群成员链由 `ChainIndex` 统一维护表头与链接 |
| [ingress.zig](../src/worker/ingress.zig) 与 `ingress/` | 管理输入流、FIN、RESET 和 STOP。`dispatch` 管 OPEN 与权限，`service` 绑定及续写后端流，`channels` 管绑定和解除。[datagrams.zig](../src/worker/datagrams.zig) 持有数据报计数与两块互不重叠的编码空间 |
| [frame_buffers.zig](../src/worker/frame_buffers.zig) | `ClientBuffers` 按客户端流号保存残帧和 OPEN 前收到的 STOP。`PushBuffers` 按后端传输实例和流号保存残帧 |
| `auth.zig`、`lifecycle.zig` | `auth` 委托认证、收齐结果并校验 grant。`lifecycle` 管身份绑定、到期、租约、在线与离线事件和成员清理 |
| [flow.zig](../src/worker/flow.zig) 与 [QUIC 队列适配器](../src/quic/flow.c) | 按请求和响应方向分开控制接收额度，只轮询需要恢复的流 |
| [exchange/submit.zig](../src/worker/exchange/submit.zig) | 统一业务、认证、生命周期的路由解析、容量预留、后端发送和成功后的登记 |
| [inflight.zig](../src/worker/inflight.zig) | 持有回程、认证、暂停流及配额，处理双向完成和批量摘除。[独立基准](../src/bench_inflight.zig) 测量表操作 |
| [responses.zig](../src/worker/responses.zig) | 消费后端事件、分派响应和推送、归还借用缓冲 |
| [exchange/completion.zig](../src/worker/exchange/completion.zig) | 执行 STOP、RESET、取消、超时、会话关闭及连接故障后的收尾 |
| [metrics.zig](../src/worker/metrics.zig) | 记录上次采样时刻和请求号，生成 Worker 资源与就绪快照 |
| [egress.zig](../src/worker/egress.zig) | 接收后端推送和本机交接，管理推送分帧、终止与超时回收 |
| [delivery/](../src/worker/delivery) | `routes` 选址，`fanout` 处理单帧与瞬时消息，`streaming` 管理冻结的接收者，`control` 执行连接控制，`report` 编码回报。Peer 和通道入口直接调用相应的投递模块 |
| `push_state.zig`、`push_session.zig`、`peer_link.zig` | 分别管理推送重组、跨帧投递关系、跨节点 QUIC/mTLS 链路。转交后的消息只做本地处理 |
| `maintenance.zig`、`placement.zig`、[redirect.zig](../src/worker/redirect.zig) | 分别负责扫描预算、节点视图、归属迁移和排空提示。过期检查和续租共享批次，迁移独立推进 |
| [tests/fixture.zig](../src/worker/tests/fixture.zig) | 在无监听套接字的环境中组装数据面，按连接、上行、服务、推送、组播、节点与数据报分组验证 |

### session/ — 客户端会话契约

`session/` 不导入 Worker、WSS 或 picoquic，是具体 binding 与业务状态之间的稳定边界：

- `TransportSession` 是非拥有 `ptr + vtable`，统一 write/open/ephemeral/reset/stop/discard/close；
- `stream.zig` 定义双向流角色与合法编号，客户端发起的流为 0、4、8…，网关发起的流为 1、5、9…；
- `Handler` 把已建立会话事件送给 Worker，`Acceptor` 让 Worker 启停/维护 app 持有的 listener；
- `SessionHandle` 只表示 Worker 槽位与 generation，不泄漏 fd、TLS 对象或 QUIC 指针。

### wss/ — WSS/TCP 客户端 binding

`listener.zig` 管监听、TLS 上下文和连接列表。`connection.zig` 驱动单个连接的 TCP、TLS 和明密文收发。`upgrade.zig` 校验 HTTP Upgrade、Host、SNI 和 Origin。`websocket.zig` 处理 WebSocket 帧，`envelope.zig` 处理 Lyune 记录，`streams.zig` 管流号和生命周期，`output_queue.zig` 执行输出限额。

`transport.zig` 向数据面提供 `TransportSession`。应用把 `session.Handler` 传给监听器，并把 `Acceptor` 交给 Worker。两侧都不需要知道对方的具体运行时类型。

### control/ — 控制面

`Coordinator` 是所有 Worker 共享的进程级控制面，持有节点身份、集群关系与生命周期状态。它同时承载本机能力与集群能力，因为三者互相依赖，拆开只会变成两个结构体互相持有指针：

- `packet_router` 被两条路径共用——内核 reuseport 误分流的兜底转投，以及 forward 隧道收到跨节点报文后的投递，因此不属于本机侧或集群侧任何一方；
- `forward_tunnel` 需要 membership 才能把 node_id 解析成地址，也需要 packet_router 才能把报文交给目标 Worker；
- `pollDrain` 让各 Worker 轮询同一次 `left` 广播。收到结果或超过共同期限后才拒绝新连接。

两个可选字段只有三种合法组合：单机时都为 null；集群 + `direct` 时只有 membership；集群 + `anycast`/`l4_lb` 时两者都有。「有隧道无成员视图」不成立，`forwardSender()` 在运行期兜底检查该组合并返回 null。

控制面只关心网关集群自身，不参与后端寻址——后端副本寻址是各 Transport 实例的内部私事（见 `docs/architecture.md` 第 5 章路由模型）。

`membership/` 的 `runner.zig` 驱动时钟和 I/O。它直接接收 `swim.Config` 和种子列表，用实际绑定的端口初始化协议状态。`swim.zig` 执行协议步骤，`events.zig` 比较版本并管理怀疑证据，`probe.zig` 选探测目标，`gossip.zig` 选择和编码传播事件，`anti_entropy.zig` 处理分片同步。`table.zig` 是成员视图的唯一写入点。跨线程读者用 `lookup` 取单个槽位的一致副本。`sim.zig` 提供确定性多节点测试。

### backend/ — 后端出口

- `RouteCatalog` 保存进程共享的路由声明。`Router` 在启动、热加载后的维护周期或抢先到达的请求上选择工厂并安装实例。每个 Worker 的 [TransportRegistry](../src/backend/registry.zig) 按 `ScopedRoute` 选择首次开流的实例，后续写入、取消和流控按实例 ID 反查。只追加的绑定数组允许索引在扩容后继续有效。
- `DirectFactory` 创建 `DirectTransport`。一个实例服务一个作用域路由，在首次解析时为去重后的端点一次分配副本数组和连续的连接编号。`replica.zig` 管每个副本的解析、建连、发送和故障。`readiness.zig` 聚合路由就绪通知。
- `pool.zig` 维护 Worker 共享的 QUIC 资源。`receive.zig` 管接收槽、每连接队列及借用归还。后端流句柄由 `replica.Handle` 编解码，后续帧沿原绑定发送。
- [nats/](../src/backend/nats) 包含每 Worker 的共享连接、每路由的请求和推送。`broker.zig` 封装 nats.c，`client.zig` 管发布线程与跨线程队列，`factory.zig` 把批次分发给所属路由。`channel.zig` 管共享额度，`request.zig` 和 `push.zig` 分别管理请求与推送。`wire.zig` 编解码 NATS 主题，`credentials.c` 把 NATS 用户凭据签名交给 OpenSSL。限额和失效边界见 [NATS 设计](nats_transport.md)。

### protocol/ — 帧协议

变长帧头（OPEN 8 字节 / DATA 4 字节）+ 编解码。`FrameScanner` 在 QUIC 送来的字节上就地逐帧扫描，`framing.drainFrames` 负责把跨回调的残帧暂存下来。帧头长度由第一个字节（`frame_type`）决定，因此补齐残帧要先等到那个字节再定型。

### reactor/ — 事件反应堆

`ServerDriver` 采用 Reactor 模式：监听 `io/IoLoop` 的 UDP/定时器事件，驱动 `quic/Endpoint` 的「收包 → 协议处理 → 发包 → 定时器」循环，并向上回调连接/流事件；`AsyncClient` 用于网关主动连接后端。两者共用 [packet_pump.zig](../src/reactor/packet_pump.zig)，负责跨连接发包、分段、单轮预算和下一次唤醒。

本层不含应用层业务逻辑（认证、路由键、后端选择都在 worker 层），但承担集群数据面选路：`routeInbound` 按 CID 归属把入站报文分派为「本 Worker 处理 / 同机跨 Worker 交接 / 跨节点隧道转发」——归属判断必须在报文进入 picoquic 之前完成，无法上移。

[return_path.zig](../src/reactor/return_path.zig) 独立承载 L4 回程状态。[回程基准](../src/bench_return_path.zig) 分别测量填表、满表替换、过期后重填、刷新和查询。owner 侧记录「响应经由哪个入口回去」，ingress 侧记录「允许哪个 owner 为该客户端回包」。后者是安全边界：缺少它，任何能向 forward 隧道发包的对端都能让本节点朝任意客户端地址发送任意字节。

### quic/ — QUIC 引擎

[Endpoint](../src/quic/endpoint.zig) 封装 picoquic，固定回调表和 CID 归属字段的地址。`ServerDriver` 与 `AsyncClient` 在启动时直接传入回调表。CID 回调使用 `io/cid.zig` 签发含 node_id 与 Worker 归属的 12 字节 CID v1。`session.zig` 将客户端 cnx 适配为 `TransportSession`。原生 SDK 和后端连接池都使用 [AsyncClient](../src/reactor/client.zig)。

### io/ — I/O 与内核态分流

[io/socket.zig](../src/io/socket.zig) 统一设置非阻塞和 close-on-exec 标志，负责端口绑定与实际地址查询。多 Worker 监听器复用端口，成员通信与转发隧道独占端口。

`IoLoop` 基于 libxev（macOS kqueue / Linux io_uring），Linux 下 `sendmmsg` 批量发送。[send_queue.zig](../src/io/send_queue.zig) 负责阻塞时留存报文。[readiness.zig](../src/foundation/readiness.zig) 统一 UDP、TCP accept 和 Worker 通知在 kqueue 上的重新注册。`reuseport` 提供内核态 CID 分流；`cid` 负责 CID v1 编解码；`handoff` 分别管理解密前的原始包和解密后的应用消息；`forward` 负责带 HMAC、目标绑定和防重放的 request/response 双向节点隧道 v1，其 Worker 本地回程状态见 `reactor/return_path.zig`。

### foundation/ — 基础设施

`foundation` 提供配置、错误、网络地址、时间、定容索引、realm、配额与放置工具。Direct 副本和 Peer 链路共用 [backoff.zig](../src/foundation/backoff.zig) 计算重连时间。配置和 realm 引用协议中的路由类型。`resolver/interface.zig` 只暴露异步解析和取消。借用者无需释放解析器，Worker 按构造顺序的逆序销毁具体的 c-ares 实例。

## 5. 客户端、服务端 SDK 和依赖约束

- Zig 客户端的 `session.zig` 独立管理收发状态，`incoming.zig` 解析分片并选择聚合或增量交付，`events.zig` 管事件寿命，`raw.zig` 和 `wss.zig` 实现不同传输。`client.zig` 选择适配器，`abi.zig` 在 C ABI 边界转换类型。Node 侧 `native.mjs` 加载低级接口，`stream.mjs` 管理等待和取消，`client.mjs` 负责连接、轮询和业务调用。详见 [原生客户端 SDK](client_sdk.md)。
- Go 的 `sdk/protocol` 负责帧和业务无关的二进制前缀，`sdk/internal/sequence` 管帧序、限长聚合与增量复制。`sdk/client` 和 `sdk/backend` 共同依赖这两层，泛型 JSON 方法共用 [sdk/internal/jsonbody](../validation/sdk/internal/jsonbody) 解码完整的应用消息。`client/stream.go` 统一验证响应顺序、应用 EOF 和传输 FIN，`client/duplex.go` 管客户端双向交换，`backend/body.go` 组合读写方法，`backend/peer.go` 和 `backend/control.go` 组织下行调用。`reactor` 在服务端 SDK 上提供处理器注册。SQLite、群和账号属于 `reactor/examples/im-sqlite`，HTTP 代理属于 `client-agent`。[代理入口](../validation/client-agent/internal/agent/server.go) 统一检查 HTTP 方法和请求体，诊断交换与 IM 交换共享参数校验和执行逻辑，分别使用诊断连接与指定的 IM 会话。
- React 的 `im/session.ts` 选择 `AgentSession` 或 `WssImSession`。`im/room.ts` 合并历史、命令响应和实时推送。`wss/` 独立处理握手、帧、信封与待完成的交换，界面不操作流号。
- [validation/support/](../validation/support) 提供本机回归的共用模块。`wss-codec.mjs` 编解码帧与信封，`wss-client.mjs` 驱动真实 TLS、WebSocket 和双向流，`im-fixture.mjs` 将账号、命令和群组操作绑定到认证连接，并按消息 ID 关联发送回执和推送。`readiness.sh` 为 IM 演示和验收脚本检查进程、日志或 HTTP 就绪状态，各脚本负责停止自己启动的进程。

在根目录运行 `node validation/check-architecture.mjs`。检查覆盖 `src/` 内显式 Zig 文件导入的路径、环和组件入口，以及 Go SDK 与 Reactor 的直接生产依赖。它也会检查 `validation/go.work` 与各工作区模块声明的 Go 版本是否一致。`protocol` 和 `session` 没有仓库内下层依赖。`io` 只依赖 `foundation`，QUIC 时钟由驱动层接入。具体的检查规则见 [check-architecture.mjs](../validation/check-architecture.mjs)。新增组件时同步说明它的职责和允许的依赖。

## 6. 实现状态

本文件只维护目录和模块职责，不再复制功能完成清单。当前已实现能力、测试结果、已知缺口与
明确不做的能力统一见 `docs/status.md`，迭代顺序见 `docs/roadmap.md`。

这样可以避免源码目录变化后，README、协议设计、集群设计和本文件各自保留一份相互矛盾的
“已实现/未实现”列表。
