# 原生客户端 SDK

本文介绍 Zig 核心、C ABI 和 Node / Electron 绑定。Go 应用可直接使用 [Go 客户端 SDK](go_sdk.md#go-客户端建连与回退)，其中包含完整的 WSS 拨号、逻辑流和 QUIC 建连回退。

Electron 桌面端的连接由主进程持有。渲染进程通过 preload 暴露的业务方法登录、发消息、订阅推送。Flutter、KMP、React Native 等原生宿主可以绑定同一份 C 头文件。当前可运行的绑定是 Node / Electron。

```text
Electron renderer → preload / IPC → Electron main
                                     └─ client.mjs + stream.mjs
                                          └─ native.mjs → lyune_client.node (Node-API)
                                               └─ liblyune_client (C ABI)
                                                    ├─ Session + protocol
                                                    ├─ Raw QUIC → picoquic + libxev
                                                    └─ WSS 信封 ↔ 宿主 WebSocket
```

## 按场景选择 API

| 使用者 | 常用入口 | 需要管理的事情 |
| --- | --- | --- |
| Node / Electron 业务代码 | [Client](../bindings/node/client.mjs) 的 `authenticate`、`request`、`send`、`ping`、`heartbeat` 和推送订阅 | 业务编码、会话和错误处理 |
| 上传、Agent 逐块输出、双工会话 | `client.stream` 或 `client.openStream`，配合 [异步迭代器](../bindings/node/stream.mjs) | 读取、结束上传、超时和取消 |
| 自定义 Node 运行循环 | [native.mjs](../bindings/node/native.mjs) 的句柄、操作与事件 | `poll`、`next`、WSS 收发、超时、资源回收 |
| Zig / 其他原生语言 | [Client](../src/client/client.zig)、[C 头文件](../src/client/lyune_client.h) | 单线程驱动、事件所有权、宿主 I/O |

同一个会话可以并行发起整条请求和增量调用。网关选用 Direct QUIC 或 Core NATS 均不改变客户端入口，流式语义由每个方向的 OPEN、DATA 和 EOF 决定。

## 从哪里开始读

从 [src/client/mod.zig](../src/client/mod.zig) 进入核心。[src/client_sdk.zig](../src/client_sdk.zig) 是原生库的构建入口。[lyune_client.h](../src/client/lyune_client.h) 定义 C ABI，宿主无需导入网关运行时。

| 层次 | 代码与所有权 |
| --- | --- |
| 客户端对象 | [client.zig](../src/client/client.zig) 组合一个会话和一个选定的传输，统一处理发请求、取消、轮询与销毁 |
| 交换 | [session.zig](../src/client/session.zig) 分别管理上传、回复和推送，最多跟踪 64 条流。[incoming.zig](../src/client/incoming.zig) 增量分帧，整条聚合模式限制为 256 KiB |
| 宿主事件 | [events.zig](../src/client/events.zig) 用环形队列持有最多 128 个事件和 8 MiB 负载。队列满时返回 `EventQueueFull`，已借出的队首负载在 `pop` 或销毁前保持有效 |
| Raw QUIC | [raw.zig](../src/client/raw.zig) 借用会话，持有 [AsyncClient](../src/reactor/client.zig) 和 libxev 循环。TLS 使用调用方提供的 CA 和服务名 |
| WSS | [wss.zig](../src/client/wss.zig) 与网关共用 [envelope.zig](../src/wss/envelope.zig)。宿主负责 WebSocket 握手、收发和证书校验 |
| 语言绑定 | [abi.zig](../src/client/abi.zig) 转换类型并检查枚举取值。[addon.c](../bindings/node/addon.c) 从头文件导出事件常量。[client.mjs](../bindings/node/client.mjs) 将事件分发到等待中的 Promise 和订阅者 |

C ABI 版本保持为 1。头文件声明 18 个导出函数。既有事件编号保持不变，新事件追加在末尾。原生会话的 64 条流限制、网关每连接的上行交换额度和 QUIC 传输层 stream credit 分别计数。

## 构建和复验

Raw QUIC 通过 picoquic/picotls 使用与网关同源构建的 OpenSSL 3.5.10。[QUIC 初始化](../src/quic/tls_init.c) 对共享的 provider 表使用 `pthread_once`，并发创建多个 SDK 句柄时只会初始化一次。WSS 客户端继续使用宿主提供的 TLS。macOS 用链接器导出列表，Linux 用版本脚本限制动态符号。[ABI 检查](../validation/check-client-abi.sh) 会逐项比对安装的头文件和动态库，拒绝额外导出或对外部 TLS 动态库的依赖。

网关根目录使用项目锁定的 Zig 0.16.0 和已初始化的子模块。以下命令分别构建 C 库及头文件、构建包含原生库的 Node 绑定。

```bash
zig build client-sdk -Doptimize=ReleaseSafe
./validation/check-client-abi.sh
node bindings/node/build.mjs
```

[独立 C11 调用测试](../validation/client-sdk-abi.c) 随 `./validation/run-core-tests.sh` 编译运行，验证安装后的头文件与本机库、借用内存有效期、取消和数据报回环。

C 头文件在 `zig-out/include`，动态库和 `lyune_client.node` 在 `zig-out/lib`。构建脚本从当前 Node 安装目录找 `node_api.h`，也接受 `NODE_INCLUDE_DIR`。macOS 默认以 13.0 为最低部署目标，可通过 `MACOSX_DEPLOYMENT_TARGET` 覆盖。执行 `node bindings/node/build.mjs` 时，脚本会把下面的 Node 文件一起放进 `zig-out/lib`，可直接从这里导入。打包 Electron 时请把同一次构建的文件放在同一实际目录，例如应用 resources 下的独立目录，原生二进制需在 asar 之外。

- 运行时使用 `client.mjs`、`stream.mjs`、`native.mjs`、`lyune_client.node` 和同架构的 `liblyune_client.dylib`（Linux 用 `.so`）。
- TypeScript 使用 `client.d.mts`、`native.d.mts` 和应用现有的 Node 类型。低级句柄与流 ID 类型分开。64 位 ID 使用 `bigint`。

构建脚本同时生成本机的 `bindings/node/compile_commands.json`，供 clangd 解析 `addon.c`。移动网关仓库、切换 Node 安装或调整 `NODE_INCLUDE_DIR` 后，重新运行 `node bindings/node/build.mjs` 即可刷新。

在 Mac 上复验完整链路需要 Node、Go、Zig、C 编译器、OpenSSL、sqlite3，以及仓库内的 `validation/reactor/examples/im-sqlite`。脚本默认运行 Node。设置 `ELECTRON_BIN` 可追加真实的 Electron 主进程测试。

```bash
./validation/run-client-sdk-im.sh
./validation/run-client-sdk-im.sh --nats
ELECTRON_BIN="/path/to/Electron.app/Contents/MacOS/Electron" ./validation/run-client-sdk-im.sh
```

脚本启动独立的 Gateway 和 Go Reactor，生成临时 P-256 CA、多域名证书以及两个独立 SQLite 数据库，保留现有 IM demo 配置。默认使用 UDP 18443、TCP 18444、UDP 19443 和 19444。可分别用 `SDK_RAW_PORT`、`SDK_WSS_PORT`、`SDK_REACTOR_PORT`、`SDK_SECOND_REACTOR_PORT` 覆盖。如需指定已经构建的二进制，使用 `SDK_GATEWAY_BIN` 和 `SDK_REACTOR_BIN`。运行失败时日志和数据库留在打印出的临时目录，成功后自动清理。

默认脚本还会先运行 Go 三用户混合群聊，`--go-only` 可单独验证 Go 链路。Node 验收用两个用户注册、建群、入群，双向发送消息，并将推送 ID 与 SQLite 历史逐条核对。另测错误密码、并发请求、单请求取消、typing 的空 FIN、UDP 无响应时的 WSS 回退、错误主机名和不受信任的签发者。仓库 IM demo 的 `server.crt` 是自签的服务端叶证书，本次 Raw 客户端使用验证链的 CA 文件；验收脚本会准备完整链。

两个模式都检查打包后的 Node 接口、上传结束前收到回复、双向传输超过聚合上限的数据、单向接口和迭代中断。`--nats` 在本地启动 Core NATS，端口由 `SDK_NATS_PORT` 指定，默认 14222。NATS 多 realm 与故障回归由 `./validation/run-nats-regression.sh` 单独覆盖。

默认的 Direct 模式还会验证两个原生客户端之间的频道映射与流式群推送，并切换到具名 realm，在运行中的 Gateway 追加第二个认证后端，验证不同密码、认证路由、SNI 别名及策略变更被拒后的连接行为。见[SDK 分层与端到端复验](validation.md#sdk-分层与端到端复验)和[多 realm 验收](validation.md#按-realm-认证与-im-回归)。

## 在 Electron 主进程使用

```js
import { Client } from './zig-out/lib/client.mjs'

const client = await Client.connect({
  raw: { host: '127.0.0.1', port: 8443, serverName: 'localhost', caFile: '/path/to/ca.pem' },
  wss: { url: 'wss://localhost:8444/lyune/v2', origin: 'http://localhost:5173' },
})
client.on('push', ({ body }) => {
  const event = JSON.parse(body)
  // 在这里向已获授权的窗口分发业务事件。
})
const json = value => Buffer.from(JSON.stringify(value))
const grant = await client.authenticate(json({ action: 'login', username, password }))
const { token } = JSON.parse(grant.body)
const response = await client.request(1, 2, json({ token, type: 'list_groups' }))
const { groups } = JSON.parse(response.body)
// 退出账号或应用时调用 client.close()
```

`authenticate` 返回的 `destId` 是 BigInt，`ttlSeconds` 是秒数。凭据、token 与业务 JSON 的格式由 Reactor 定义。宿主可以用 `connectRaw` 或 `connectWss` 指定传输，也可以像上例一样提供两种入口。双入口模式仅在 Raw 建连超时后尝试 WSS。TLS 校验失败会返回错误；已发请求在断线后由业务层决定如何处理。WSS 的证书信任由宿主配置，Node 本地测试通过进程启动时的 `NODE_EXTRA_CA_CERTS` 指定 CA。使用其他 WebSocket 实现可以传入 `createWebSocket(url, protocol)`。

`request(group, routeKey, bytes, { noResponse, timeoutMs, signal })` 默认需要业务响应。一次性上行最多 65,535 字节。下行支持分片与多帧聚合，每条流的线格式字节上限为 256 KiB，每个连接最多同时跟踪 64 条双向流。无响应模式成功时返回 `null`，网关明确拒绝时抛出带原始事件的 `GatewayError`。空 FIN 表示准入，消息持久化以 `send_message` 返回的业务结果为准。

`send(group, key, bytes)` 是单向调用的快捷入口。`ping(bytes)` 返回回显字节，`heartbeat()` 等待网关空确认。聚合调用的默认超时为 8 秒。收到拒绝时可读取 `GatewayError.reason`，原始事件在 `.event`。

## 逐块读取和双向流

对于单帧输入和增量输出，使用 `stream`。下面假设路由 1/4 由能逐块返回 UTF-8 文本的业务处理器提供。用流式解码处理跨帧字符。

```js
const decoder = new TextDecoder()
const answer = client.stream(1, 4, prompt, { timeoutMs: 60000, signal })
for await (const bytes of answer) {
  appendText(decoder.decode(bytes, { stream: true }))
}
appendText(decoder.decode())
```

IM 示例的 1/0 是逐帧 echo 路由，可以直接试验双工传输。

```js
const s = client.openStream(1, 0, 'first')
try {
  console.log((await s.next()).value.toString()) // echo: first
  s.write('next')
  s.end('last')
  for await (const bytes of s) console.log(bytes.toString())
} finally {
  s.cancel()
}
```

- `write`、`end`、首块各限 65,535 字节。`await s.sendFrom(readable)` 逐块消费 Node Readable 或异步迭代器，拆分超大块并自动结束上传。数据源自行负责在取消后解除阻塞。
- `openStream` 默认保留上传方向。`endSend: true` 随首帧关闭上传。`noResponse: true` 的迭代器在空 FIN 后结束，拒绝则抛错。读到回复尾帧后，`s.writable` 仍可能为真。远端 STOP 会停止写入并保留回复。
- 每条流同时最多一个挂起的 `next()`。提前 `break`、`s.cancel()` 或 `AbortSignal` 都会清理未完成的方向。默认 60 秒是整次调用的期限。若既不读取也不取消，缓冲超过 128 块或 1 MiB 时该流会报 `StreamBufferFull`。
- `await s.collect(limit)` 聚合剩余块，默认 8 MiB。直接迭代不受整条消息的 256 KiB 上限影响。最后一块可能为空。接收方仍应及时消费，WSS 宿主发送队列临近 8 MiB 时会拒绝新的写入。

## 服务端推送和临时消息

`control` 事件单独交付网关主动通知，例如可将 `event.routeKey` 与 `controls.KICK_OFF`、`controls.REDIRECT` 比较。连接关闭可能先于通知到达，仍应订阅 `closed`。默认 `push` 事件提供完整的应用消息。调用 `client.streamPushes()` 后，新推送改为 `pushChunk` 事件。按 `streamId` 区分交错的推送，`final` 标记最后一块。`pushError` 表示重置或接收超限，业务应丢弃对应的未完成结果。`streamPushes(false)` 恢复整条接收。两种模式均去掉 `.peer` 和 `.multicast` 的变长目标列表前缀。

```js
// The backend must first grant membership in group 124 on this connection.
await client.bindChannel(2, 124n)
client.on('datagram', ({ channel, body }) => updateCursor(channel, body))
client.sendDatagram(2, cursorBytes)
// When leaving the session
await client.unbindChannel(2)
```

频道号范围为 0 到 7，按连接映射。原生客户端单个载荷最多 1,198 字节，实际还受协商大小与路径限制。Raw 使用 QUIC DATAGRAM，WSS 使用 TCP 上的 EPHEMERAL 记录。两者都可在队列拥塞时丢弃临时消息，WSS 仍有 TCP 的队头阻塞。旧的 `ephemeral` 事件保留含频道头的字节，同一业务只需订阅一种事件。

## C 宿主约定和当前范围

每个客户端在同一线程上创建、驱动并销毁。Raw 使用 `poll` 非阻塞驱动 libxev，当前 Node 绑定每 5 ms 调用一次。每次驱动后用 `peek` 读取事件，处理或复制完字节后用 `pop` 释放。终止错误前已经入队的事件也应取完。WSS 宿主完成证书校验和子协议 `lyune.v2` 协商之后创建句柄，把 `LYUNE_WSS_WRITE` 事件交给 WebSocket 发送，将收到的完整 binary message 送回 `feed_wss`。

| 低级调用 | 事件和所有权 |
| --- | --- |
| `lyune_client_control`、`lyune_client_request` | 以返回的 ID 等待 `RESPONSE`、`ACCEPTED`、`REJECTED` 或终止错误。控制码在头文件 `lyune_control_type` 中，核心自动选择控制交换的响应模式 |
| `lyune_client_open_stream`、`lyune_client_write_stream` | 设置 `final=1` 结束上传。`CHUNK` 立即交付，`STREAM_END` 在 FIN 后携带尾块。`STOPPED` 只结束写方向，`RESET`、`OVERFLOW` 终止对应交换 |
| `lyune_client_stream_pushes` | 按连接选择后续推送的接收模式。增量模式接收 `PUSH_CHUNK` 和 `PUSH_END` |
| `lyune_client_bind_channel`、`lyune_client_unbind_channel` | 等待同 ID 的控制回执。`lyune_client_send_datagram` 不产生可靠回执 |
| `lyune_client_decode_datagram` | 解析 `EPHEMERAL`，返回载荷借用输入缓冲区。若输入来自事件队列，必须在 `pop` 前用完或复制 |

原生核心在一条连接上共享 64 个交换槽位。用满时主动请求返回 `TooManyStreams`，新推送产生带对应流号的 `OVERFLOW` 并结束该流。其他已接纳请求可以继续。宿主仍需及时消费事件，接收时若事件队列也已用满，连接仍可能失败。

在 WSS 上取消上传和回程都未结束的请求，`lyune_client_cancel` 将 RESET 和 STOP 成对入队。遇到 `EventQueueFull` 可先发送并弹出待写事件再重试。取消失败保留原交换，不会只排入其中一条。队列和分配故障测试见[原生客户端测试](../src/client/tests.zig)与 [C 宿主](../validation/client-sdk-abi.c)。

上述事件在 C 中带 `LYUNE_` 前缀。Node 低级入口使用 `native.events`、`native.controls` 中的具名常量，`native.next(handle)` 已经复制 Buffer 并弹出队首，空队列返回 `undefined`。同一个句柄只能有一个事件消费者。

当前 Raw 拨号使用 IPv4。集群 redirect 后的自动重连认证和移动端宿主绑定仍待实现。[Linux x86_64 实测](validation.md#linux-实机验证)已覆盖 Go 客户端和 glibc 下的 C ABI。Linux Node 绑定与移动设备运行仍待验证。
