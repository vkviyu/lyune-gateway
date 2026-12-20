# 原生客户端 SDK

Electron 桌面端的连接由主进程持有。渲染进程通过 preload 暴露的业务方法登录、发消息、订阅推送。Flutter、KMP、React Native 等原生宿主可以绑定同一份 C 头文件。当前可运行的绑定是 Node / Electron。

```text
Electron renderer → preload / IPC → Electron main
                                     └─ bindings/node/client.mjs
                                          └─ lyune_client.node (Node-API)
                                               └─ liblyune_client (C ABI)
                                                    ├─ Session + protocol
                                                    ├─ Raw QUIC → picoquic + libxev
                                                    └─ WSS 信封 ↔ 宿主 WebSocket
```

## 从哪里开始读

从 [src/client/mod.zig](../src/client/mod.zig) 进入核心。[src/client_sdk.zig](../src/client_sdk.zig) 是原生库的构建入口。[lyune_client.h](../src/client/lyune_client.h) 定义 C ABI，宿主无需导入网关运行时。

| 层次 | 代码与所有权 |
| --- | --- |
| 客户端对象 | [client.zig](../src/client/client.zig) 组合一个会话和一个选定的传输，统一处理发请求、取消、轮询与销毁 |
| 交换 | [session.zig](../src/client/session.zig) 分配双向流编号，管理在途请求及推送。收到 FIN 后用共用帧解析器检查完整消息。最多同时跟踪 64 条流，每个交换最多累积 256 KiB |
| 宿主事件 | [events.zig](../src/client/events.zig) 用环形队列持有最多 128 个事件和 8 MiB 负载。队列满时返回 `EventQueueFull`，已借出的队首负载在 `pop` 或销毁前保持有效 |
| Raw QUIC | [raw.zig](../src/client/raw.zig) 借用会话，持有 [AsyncClient](../src/reactor/client.zig) 和 libxev 循环。TLS 使用调用方提供的 CA 和服务名 |
| WSS | [wss.zig](../src/client/wss.zig) 与网关共用 [envelope.zig](../src/wss/envelope.zig)。宿主负责 WebSocket 握手、收发和证书校验 |
| 语言绑定 | [abi.zig](../src/client/abi.zig) 转换类型并检查枚举取值。[addon.c](../bindings/node/addon.c) 从头文件导出事件常量。[client.mjs](../bindings/node/client.mjs) 将事件分发到等待中的 Promise 和订阅者 |

C ABI 版本保持为 1。原生会话的 64 条流限制、网关每连接的上行交换额度和 QUIC 传输层 stream credit 分别计数。

## 构建和复验

Raw QUIC 通过 picoquic/picotls 使用与网关同源构建的 OpenSSL 3.5.10。[QUIC 初始化](../src/quic/tls_init.c) 对共享的 provider 表使用 `pthread_once`，并发创建多个 SDK 句柄时只会初始化一次。WSS 客户端继续使用宿主提供的 TLS。macOS 用链接器导出列表，Linux 用版本脚本限制动态符号。[ABI 检查](../validation/check-client-abi.sh) 会逐项比对安装的头文件和动态库，拒绝额外导出或对外部 TLS 动态库的依赖。

网关根目录使用项目锁定的 Zig 0.16.0 和已初始化的子模块。以下命令分别构建 C 库及头文件、构建包含原生库的 Node 绑定。

```bash
zig build client-sdk -Doptimize=ReleaseSafe
./validation/check-client-abi.sh
node bindings/node/build.mjs
```

C 头文件在 `zig-out/include`，动态库和 `lyune_client.node` 在 `zig-out/lib`。构建脚本从当前 Node 安装目录找 `node_api.h`，也接受 `NODE_INCLUDE_DIR`。macOS 默认以 13.0 为最低部署目标，可通过 `MACOSX_DEPLOYMENT_TARGET` 覆盖。打包 Electron 时，把 `client.mjs`、`.node` 和同架构的动态库放在同一实际目录（例如应用 resources 下），主进程从该目录导入。addon 按相邻路径加载动态库。

构建脚本同时生成本机的 `bindings/node/compile_commands.json`，供 clangd 解析 `addon.c`。移动网关仓库、切换 Node 安装或调整 `NODE_INCLUDE_DIR` 后，重新运行 `node bindings/node/build.mjs` 即可刷新。

在 Mac 上复验完整链路需要 Node、Go、Zig、C 编译器、OpenSSL、sqlite3，以及仓库内的 `validation/reactor/examples/im-sqlite`。下面的第二条命令用本机 `$HOME/work/liky` 中的 Electron 启动主进程。其他机器按 Electron 的实际位置设置 `ELECTRON_BIN`。两条都可以独立运行。

```bash
./validation/run-client-sdk-im.sh
ELECTRON_BIN="$HOME/work/liky/node_modules/electron/dist/Electron.app/Contents/MacOS/Electron" \
  ./validation/run-client-sdk-im.sh
```

脚本启动独立的 Gateway 和 Go Reactor，生成临时 P-256 CA、多域名证书以及两个独立 SQLite 数据库，保留现有 IM demo 配置。默认使用 UDP 18443、TCP 18444、UDP 19443 和 19444。可分别用 `SDK_RAW_PORT`、`SDK_WSS_PORT`、`SDK_REACTOR_PORT`、`SDK_SECOND_REACTOR_PORT` 覆盖。如需指定已经构建的二进制，使用 `SDK_GATEWAY_BIN` 和 `SDK_REACTOR_BIN`。运行失败时日志和数据库留在打印出的临时目录，成功后自动清理。

验收用两个用户注册、建群、入群，双向发送消息，并将推送 ID 与 SQLite 历史逐条核对。另测错误密码、并发请求、单请求取消、typing 的空 FIN、UDP 无响应时的 WSS 回退、错误主机名和不受信任的签发者。仓库 IM demo 的 `server.crt` 是自签的服务端叶证书，本次 Raw 客户端使用验证链的 CA 文件；验收脚本会准备完整链。

脚本还会切换到具名 realm，在运行中的 Gateway 追加第二个认证后端，验证不同密码、认证路由、SNI 别名及策略变更被拒后的连接行为。见[本次 Mac 验收](validation.md#按-realm-认证与-im-回归)。

## 在 Electron 主进程使用

```js
import { Client } from './bindings/node/client.mjs'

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

## C 宿主约定和当前范围

每个客户端在同一线程上创建、驱动并销毁。Raw 使用 `poll` 非阻塞驱动 libxev，当前 Node 绑定每 5 ms 调用一次。每次驱动后用 `peek` 读取事件，处理或复制完字节后用 `pop` 释放。终止错误前已经入队的事件也应取完。WSS 宿主完成证书校验和子协议 `lyune.v2` 协商之后创建句柄，把 `LYUNE_WSS_WRITE` 事件交给 WebSocket 发送，将收到的完整 binary message 送回 `feed_wss`。

本阶段针对单节点可靠消息。Raw 拨号使用 IPv4，客户端支持一次性上行、整条下行和接收服务端推送。持续上行、双传输对等的 datagram 接口、集群 redirect 后重连认证，以及移动端绑定仍待实现。远程 Linux 与移动设备的实际运行验证仍在后续阶段。
