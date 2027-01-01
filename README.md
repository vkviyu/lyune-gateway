# Lyune Gateway

Lyune Gateway 是一个使用 Zig 构建的分布式实时通信网关。它负责 Raw QUIC/WSS 连接接入、流分发、在线推送和后端转发，只解析网关帧协议，不解析业务 Body。

项目正在进行源码审计和 macOS、Linux 实机验证，尚未发布版本。Raw QUIC 和 WSS 共用一套认证、路由和推送逻辑。后端路由可以在同一网关上混用直连 QUIC 和 [Core NATS](docs/nats_transport.md)。仓库内提供 Go 客户端与后端 SDK、可嵌入 Reactor、Zig 原生客户端和 Node/Electron 绑定。用两个浏览器窗口即可体验基于 SQLite 的真实群聊。

- 想跑通 IM，先看 [本机运行](#配置与运行)。
- 想逐行读代码，从 [目录与所有权](docs/directory_design.md) 和 [运行时执行流](docs/execution_flow.md) 开始。
- 想复核行为，查看 [源码审计](docs/code_audit.md)、[验证记录](docs/validation.md)、[生产故障模拟](docs/validation.md#生产故障模拟) 和 [Linux 实机验证](docs/validation.md#linux-实机验证)。
- 想评估容量，查看 [Linux 单机五万在线](docs/validation.md#linux-单机五万在线)。4 核 8 GB 单机在隔离回环中保持 5 万个背景账号在线，连续 4 小时平均每秒发送 1,700 条私聊。另有 100 个 SDK 账号抽样，服务端云盘共核对 24,650,800 条消息。报告单列了每秒 2,000 条的 10 分钟附加轮及其适用范围。

## 当前基线

已经实现的主路径包括：

- Zig 0.16.0、picoquic/picotls/OpenSSL 3.5.10、libxev、c-ares 与 nats.c 3.15.0 的构建集成；
- 类型擦除 `TransportSession` 客户端接入边界、保持 `lyune/2` 行为的 Raw QUIC adapter，以及 TLS/TCP 上的 `lyune.v2` WSS adapter；
- Thread-per-Core Worker、Linux `SO_REUSEPORT` cBPF 分流和有界跨 Worker 交接；
- ALPN `lyune/2`、OPEN/DATA/CONTROL/DATAGRAM 帧协议，以及 OPEN 上显式的 required/none 响应模式；
- 客户端请求、流式转发、后端响应、认证委托和在线推送闭环；
- 客户端发起请求与网关发起推送的双向流权限分离，以及 RESET_STREAM/STOP_SENDING 取消传播；
- 128 位进程隔离 `conn_token`、严格递增 lifecycle sequence 和可续期的连接级 presence 租约；
- `.peer`、`.multicast`、流式推送与 QUIC DATAGRAM；
- SNI → realm、多 realm 命名空间隔离和共享资源的 realm 级公平准入；
- `BackendTransport` 按 `ScopedRoute` 隔离直连和中继实例。每个 Worker 共享 Direct 的 QUIC 设施，同一具名 NATS 后端的各条路由共用一个代理连接。
- SWIM membership、anti-entropy、Lifeguard、HMAC 双密钥和真实 UDP runner；
- CID v1、跨 Worker 原始包交接、跨节点 forward tunnel；
- 节点间 QUIC+mTLS peer link、HRW affinity/broadcast、双查与 rehome；
- SIGHUP 增量热加载（允许新增后端、realm、SNI 别名及路由）和 drain 生命周期。

SIGHUP 对照上次成功的配置收集新增项，一次发布路由和 SNI。Worker 分批预装新增路由，已有流继续使用原后端实例。详见[配置与热加载](docs/configuration.md#sighup)。可用 [`SIGUSR1` 与本地诊断脚本](docs/operations.md)查看各 Worker 的路由就绪、流控和队列状态。多域部署需要为所有引用的后端提供 CA、客户端证书和私钥，迁移步骤见[双域部署模板](docs/configuration.md#两个-realm-的例子)。

最近的验证覆盖[在途请求与 L4 回程表](docs/validation.md#表操作与回归)、[推送与交换收尾](docs/validation.md#推送与交换收尾复验)和[路由查找](docs/validation.md#模块职责与执行流回归)。[资源验证](docs/resource_validation.md)覆盖最大帧内存、Raw QUIC 与 Direct 双向慢读、成员表争用和五节点回环收敛。详见 [当前状态](docs/status.md) 与 [Roadmap](docs/roadmap.md)。

## 架构边界

Lyune Gateway 是在线传输网关，不是业务消息系统：

- 一条 transport stream 对应一次交换：Raw QUIC 使用真实 stream，WSS 使用 logical stream；多路复用与有序性由各 binding 保证，但 TCP/WSS 不具备 QUIC 的独立流控与丢包隔离；
- 客户端通过 `dest_kind + RouteId` 表达目的地，不指定 direct/relay 等部署路径；
- realm 由 TLS SNI 确定，客户端不能通过帧切换隔离域；
- 网关不保存好友关系、房间成员权威、离线消息或业务幂等状态；
- 在线推送采用 at-most-once 语义，持久化、重试和离线补偿属于后端；
- 集群只对成员视图要求最终一致，不引入 Raft 或外部连接目录；
- 节点故障后客户端重连，不复制或迁移 QUIC/TLS 连接状态。

运行时主路径：

```text
Raw QUIC client -> UDP SO_REUSEPORT / CID(node_id, worker_id) ─┐
Browser / TCP fallback -> WSS TLS/TCP listener ────────────────┤
                                                               v
  GatewayWorker (one event loop per worker)
  -> frame ingress / auth / routing
  -> ScopedRoute(realm, group, route_key)
  -> DirectTransport -> QUIC -> Reactor
  -> NATS transport  -> Core NATS -> Reactor queue group

cluster side paths:
  SWIM UDP/HMAC        -> membership and failure detection
  forward UDP tunnel  -> misrouted encrypted QUIC packets
  peer QUIC/mTLS      -> cross-node .peer/.multicast delivery
```

详细设计见 [架构设计](docs/architecture.md)、[帧协议设计](docs/protocol_design.md) 和 [集群设计](docs/cluster_design.md)。

## 构建与测试

使用 Zig `0.16.0`、Perl 5 和 Make。构建从 [OpenSSL 正式版](https://github.com/openssl/openssl/releases/tag/openssl-3.5.10) 获取由 Zig 内容哈希锁定的源码，使用同一套目标工具链构建静态库，无需安装系统 OpenSSL 开发包。macOS 原生 SDK 还使用 Command Line Tools 的链接器。首次克隆后先初始化子模块。

```bash
git submodule update --init --recursive
zvm use 0.16.0
zig build
zig build test --summary all
zig build client-sdk
zig build -Doptimize=ReleaseSafe
```

`zig build test` 默认跳过需要外部 Go Reactor 和节点证书的两项测试。Go SDK、Reactor、IM 示例与 client-agent 统一使用 Go `1.27.4`。完整本地回归还需要 Node 和本机回环端口。脚本自动启动独立 Reactor，使用临时 SQLite 文件，构建网关与原生库，再运行 Zig、Go vet、竞态检测和半关闭联调。

```bash
node validation/check-architecture.mjs
./validation/run-core-tests.sh
./validation/run-core-tests.sh ReleaseSafe
./validation/run-nats-regression.sh
./validation/run-client-sdk-im.sh
./validation/run-client-sdk-im.sh --nats
./validation/run-im-regression.sh --full
./validation/run-im-regression.sh --nats --full
./validation/run-game-regression.sh
```

两套完整 IM 回归复用演示端口，须依次执行。脚本使用独立 SQLite 文件。设置 `ELECTRON_BIN` 可加入两个 Chromium 窗口的页面验收。

单独复测在途请求和 L4 回程表时，在仓库根目录依次执行以下命令。两者都在内存中运行，测量范围与对照结果见[表操作与回归](docs/validation.md#表操作与回归)。

```bash
zig run src/bench_inflight.zig -OReleaseSafe
zig run src/bench_return_path.zig -OReleaseSafe
```

[游戏回归](docs/game_regression.md) 在回环地址启动独立网关和 Go 后端。默认 20 人、60 Hz、128 字节，同帧广播和错开发送各测 600 帧。另有单 Worker 和四 Worker 并发认证、离线事件及后端响应延迟检查。请单独运行，避免与编译和其他压测争用 CPU。加 `-observe-clock` 可关联独立进程采样间隔与超期分布。核心和游戏回归需要 `openssl` 命令生成临时测试证书。

在 Mac 上交叉编译 Linux x86_64 musl 目标时，单独指定输出目录保留本机产物。

```bash
zig build install client-sdk -Dtarget=x86_64-linux-musl -Doptimize=ReleaseSafe --prefix zig-out/linux-musl
```

`zig-out/linux-musl/` 下的 `bin/lyune_gateway` 是静态链接的网关，`lib/liblyune_client.so` 和 `include/lyune_client.h` 供原生客户端宿主使用。[本机回归结果](docs/validation.md#本机回归结果)包含 ARM64、x86_64 的交叉构建及客户端库导出检查。x86_64 的实际运行范围见 [Linux 实机验证](docs/validation.md#linux-实机验证)。

## 配置与运行

默认配置文件为 `config/gateway.json`：

```bash
zig build run -- server --config config/gateway.json
```

构建后的可执行文件只提供服务端命令：

```bash
./zig-out/bin/lyune_gateway server [--config PATH]
```

配置覆盖 Worker 数量、客户端接入、后端传输、认证、realm、热加载容量和集群参数。JSON 使用严格解析，未知字段与非法组合会在启动时拒绝。

在 `backends` 中声明具名服务及其副本、TLS 参数，在 `realms[].routes` 中通过 `backend` 引用服务。每个 realm 独立选择 `auth` 模式，并在本域路由上标记 `handles: ["auth"]` 或 `["lifecycle"]`。单域示例和跨域复用规则见[网关配置](docs/configuration.md)。

仓库中的 `server.crt`、`server.key` 和默认 `gateway.json` 仅用于本地开发。默认配置使用 UDP 8443 接入 Raw QUIC、把后端路由指向本机 Reactor 的 UDP 9443，并关闭 WSS、后端证书验证、强制准入和集群能力；真实 IM 验证配置才额外启用 TCP 8444 的 WSS。默认配置不是生产安全模板。

Mac 真实 IM 验证使用独立配置，不修改默认配置：

```bash
go -C validation/reactor/examples/im-sqlite run . --config config/reactor.json
zig build run -- server --config config/validation-im-macos.json
go -C validation/client-agent run . --config config/client-agent.json
npm --prefix validation/web-client install
npm --prefix validation/web-client run dev
```

浏览器打开 `http://127.0.0.1:5173`，可注册两个用户、建群、凭邀请码入群并实时互发消息。页面默认直接使用 `wss://localhost:8444/lyune/v2`，也可以切换为经 client-agent 建立的真实 `lyune/2` Raw QUIC，用于对照两种 binding 的业务语义。完整的 Reactor 命令、密码/成员授权判据、M0–M18 验收矩阵和逐次证据见 [两阶段真实环境验证](docs/validation.md)。

Mac 上可以从项目根目录一键启动。两条命令使用相同的端口和默认数据库，每次选一条。

```bash
./run-im-demo.sh           # Gateway → QUIC → Reactor
./run-im-demo.sh --nats    # Gateway → Core NATS → Reactor
```

`--nats` 会在 `127.0.0.1:4222` 启动独立的本地代理。脚本优先使用 `LYUNE_NATS_SERVER` 或 PATH 里的 `nats-server`，缺少时用工作区的 Go 工具链构建固定正式版到运行目录。网关内置静态 [nats.c](https://github.com/nats-io/nats.c/releases/tag/v3.15.0) 并复用 OpenSSL。Direct 启动无需安装代理。配置示例、队列语义、权限和故障诊断见 [NATS 后端传输](docs/nats_transport.md)。

脚本自动构建、检查 UDP 8443/TCP 8444 等端口、按依赖顺序启动并打开浏览器；日志写入 `/private/tmp/lyune-im-demo/`，消息持久化到 `/private/tmp/lyune-im-demo.sqlite`，按 `Ctrl+C` 会有序停止全部子进程。需要全新数据时使用 `./run-im-demo.sh --reset`，不希望自动打开浏览器时增加 `--no-open`；Mac 多 Worker/reuseport 门禁使用 `./run-im-demo.sh --workers 2`。

复跑 NATS 验证前，先停止演示进程。下面两条命令分别覆盖传输集成和完整 IM 场景。

```bash
./validation/run-nats-regression.sh
./validation/run-im-regression.sh --nats --full
```

`server.crt` 是只覆盖 `localhost` 与 `127.0.0.1` 的自签名开发证书。首次使用浏览器 WSS 前，需要在 macOS“钥匙串访问”中导入它并仅对本地开发设为信任，然后重新打开页面；浏览器不能通过 JavaScript 绕过证书校验。Raw QUIC 对照不依赖浏览器的证书信任。

## 客户端和服务端 SDK

先按业务选择一次性调用、逐块接收或双向流。`backends.<name>.transport` 决定后端链路，Direct QUIC 与 Core NATS 都支持这三种调用方式。单向通知可以独立选择 `ResponseNone`。

| 场景 | 高级接口 | 底层入口 |
| --- | --- | --- |
| [Go 客户端](docs/go_sdk.md) | `Request`、`RequestJSON[T]`、`SendNoResponse`、`RequestTo`、`OpenStream`、频道数据报 | `Exchange`、`OpenBidiStream`、`AcceptStream`、`sdk/protocol` |
| [Go 服务端与 Reactor](docs/go_sdk.md) | `HandleService`、`HandleBuffered`、`HandleStream`，`Peer` 定向推送、组播、投递报告与连接管理 | `backend.Exchange`、`Peer.SendFrames`、`backend.Stream` |
| [Node / Electron](docs/client_sdk.md) | `Client.request`、`send`、`stream`、`openStream`、增量推送和频道事件 | `native.mjs`、Zig 客户端及 C ABI v1 |

Go SDK 的 [JSON 泛型方法](docs/go_sdk.md#用泛型方法收发-json) 支持指定回复、推送和后端请求的类型。二进制消息可继续使用原有字节接口。

Go 客户端支持 Raw QUIC、WSS 和建连时的自动回退。在 `client.DialConfig` 中同时指定 `Address` 与 `WSS` 即可优先尝试 QUIC。移动端恢复会话时可选 `client.DialWithQUICRetry`，让 WSS 与一次新的 QUIC 握手同时进行。证书错误、认证拒绝和已建立连接的断线都不会触发切换或请求重放。详见 [Go 客户端接入与 IM 重连](docs/go_sdk.md#go-客户端建连与回退)。

运行 `./validation/run-client-sdk-im.sh --go-only`，通过独立网关和临时 SQLite 数据库验证三用户混合群聊。加 `--nats` 可改用 Core NATS 后端。省略 `--go-only` 可同时验证 Node 绑定。Zig 原生核心的 WSS 套接字由宿主管理，`node bindings/node/build.mjs` 将 Node 运行文件和 TypeScript 声明放入 `zig-out/lib`。

## 集群部署模式

`cluster.enabled=false` 时不创建 membership/forward socket 或协议线程。启用后支持三种入口模型：

- `direct`：客户端直接选择节点，不启用跨节点原始包纠偏；
- `anycast`：允许入口漂移，owner 节点可以直接向客户端回包；
- `l4_lb`：响应必须通过认证 forward tunnel 回到原入口 Worker，再由服务 socket 返回客户端/LB。

`.peer`/`.multicast` 的跨节点应用投递不走 forward tunnel，而是走独立集群端口上的 QUIC+mTLS peer link。原始包纠偏和应用消息转发具有不同的安全边界与流控语义，不能合并。

后端应通过目标连接所属节点的回程下发 `kick_off`、`join_group` 和 `leave_group`。这三种控制均使用 `group=0`、`response_mode=none` 的单帧 OPEN，只有 `kick_off` 可请求回报。网关按令牌在同一节点内交接，不经 Peer 链路转发控制帧。跨节点的用户与群组推送仍走独立的 Peer 链路。详见[后端控制契约](docs/protocol_design.md#72-下行)。

## 项目结构

| 路径 | 职责 |
| --- | --- |
| [src/app](src/app)、[src/worker](src/worker)、[src/backend](src/backend) | 进程装配、线程运行时和业务数据面、后端路由与副本 |
| [src/session](src/session)、[src/protocol](src/protocol) | 传输无关的会话契约、帧和二进制前缀 |
| [src/quic](src/quic)、[src/reactor](src/reactor)、[src/wss](src/wss)、[src/io](src/io) | 原生 QUIC、事件驱动、WebSocket、UDP 和包交接 |
| [src/control](src/control)、[src/foundation](src/foundation) | 进程与成员管理、配置、realm、配额和 DNS |
| [src/client](src/client)、[bindings/node](bindings/node) | 原生客户端核心、C ABI、Node 和 Electron 绑定 |
| [validation/sdk](validation/sdk)、[validation/reactor](validation/reactor) | Go 协议、客户端、后端、可嵌入服务和 SQLite 示例 |
| [validation/client-agent](validation/client-agent)、[validation/web-client](validation/web-client) | 浏览器旁的 Raw QUIC 代理和 React IM 界面 |
| [build](build)、[libs](libs)、[config](config) | 原生编译配置、子模块和运行配置样例 |

`src/reactor` 是 Zig 事件驱动层。`validation/reactor` 是供业务后端调用的 Go 模块。

## 文档

[文档导航](docs/README.md) 汇总设计、审计与验证记录。实现细节见 [架构](docs/architecture.md)、[配置](docs/configuration.md)、[帧协议](docs/protocol_design.md)、[客户端会话](docs/transport_session_design.md)、[WSS](docs/wss_transport.md) 和 [集群](docs/cluster_design.md)。

## 发布状态

当前没有正式版本、兼容性承诺或生产发布计划。Raw QUIC 使用 `lyune/2`，WSS 使用 `lyune.v2`，原生客户端使用 C ABI v1。本轮保持上述版本和线格式。后续如需改变线格式，必须同步更新对应的协议版本。
