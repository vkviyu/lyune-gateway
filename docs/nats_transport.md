# Core NATS 后端传输

## 接入边界

客户端通过 Raw QUIC 或 WSS 进入相同的 Worker，网关仍负责 SNI、认证策略、连接令牌、成员关系和下行投递。每条 `(realm, group, route_key)` 路由引用一个具名后端。`quic` 使用 Direct，`nats` 使用 Relay，两者可以混用。客户端看不到 NATS 地址，无须更新帧头、ALPN 或客户端 ABI。跨节点的用户和群组投递继续使用 Peer 链路。踢下线和组成员变更须通过目标连接所属节点的回程下发，网关只在该节点内交接这些控制帧。

首期使用 [Core NATS](https://docs.nats.io/learn/core-nats/) 的即时投递。服务副本用同一队列组，每个 OPEN 只交给其中一个副本。独立订阅可用于观察和单向事件。需要响应的路由只能有一个处理组。Core NATS 至多投递一次，网关不重放业务操作。重试、幂等、持久化、离线补发属于业务层。游戏 DATAGRAM 仍适合 Direct。

## 在 Mac 上运行

在仓库根目录运行下面的命令。脚本通过[共享配置生成器](../validation/im-config.mjs)生成两份配置，单独启动监听 `127.0.0.1:4222` 的 nats-server，再按已声明的 IM 路由启动 Reactor 和 Gateway。

```bash
./run-im-demo.sh --nats
```

打开两个 `http://127.0.0.1:5173` 窗口，一个走浏览器 WSS，另一个选择经 client-agent 的 Raw QUIC。注册不同账号，创建群、凭邀请码入群，再互发消息。保持两个窗口在线可以观察实时推送，刷新窗口可验证 SQLite 历史。使用开发证书的步骤见 [README](../README.md)。Ctrl+C 会停止脚本启动的进程并保留数据库。

默认配置和日志位于 `/private/tmp/lyune-im-demo/`。检查 `gateway-config.json` 中的 `backends.reactor.transport`、`reactor.json` 中的 `nats.routes`、`nats.log` 和 `gateway.log`。看到 `[NATS] reactor ready` 表示该 Worker 的回程订阅已建立。看到 `NATS subscriptions ready` 表示 Go 服务已经完成订阅屏障。两件事彼此独立。

脚本优先使用 `LYUNE_NATS_SERVER` 指定的二进制，然后查找 PATH。都没有时，会在临时运行目录用 Go 安装 [nats-server v2.15.4](https://github.com/nats-io/nats-server/releases/tag/v2.15.4)，该工具要求 Go 1.27 或更新版本。依赖已在 Go 模块缓存中时可离线构建，首次下载需要可用的模块代理。预装二进制可以省去构建服务端的步骤。启动 Direct 继续使用 `./run-im-demo.sh`。

## 路由和配置

以下是可嵌入现有网关配置的片段。realm 7 的认证和生命周期事件经 Direct 交给账户服务。群聊、协作请求和流式任务经 NATS 分发。切换认证服务时也可以让第一条路由引用 `office`，相应的 Go 副本需要订阅 `lyune.office.req.7.1.1` 并提供认证与生命周期回调。

```json
{
  "backends": {
    "accounts": {
      "transport": "quic",
      "endpoints": [{ "host": "accounts.internal", "port": 9443 }],
      "tls": { "root_certificate_file": "ca.pem" }
    },
    "office": {
      "transport": "nats",
      "endpoints": [
        { "host": "nats-a.internal", "port": 4222 },
        { "host": "nats-b.internal", "port": 4222 }
      ],
      "tls": {
        "root_certificate_file": "ca.pem",
        "client_certificate_file": "gateway.pem",
        "client_private_key_file": "gateway.key"
      },
      "nats": {
        "subject_prefix": "lyune.office",
        "credentials_file": "gateway.creds"
      }
    }
  },
  "realms": [{
    "id": 7,
    "server_names": ["office.example.com"],
    "auth": "required",
    "routes": [
      { "group": 1, "route_key": 1, "backend": "accounts", "handles": ["auth", "lifecycle"] },
      { "group": 1, "route_key": 2, "backend": "office" },
      { "group": 1, "route_key": 3, "backend": "office" }
    ]
  }]
}
```

`endpoints` 是同一 NATS 系统的代理地址。网关依次尝试地址，遍历一轮失败后等待再试。服务副本由队列组选择。地址填写主机名、裸 IPv4 或裸 IPv6，端口单列。禁止嵌入协议、用户名或密码。`alpn` 和 `congestion_control` 专用于 Direct。网关的证书与凭据文件路径相对网关配置文件解析。

默认启用 TLS，校验 CA 和主机名，必须指定 `tls.root_certificate_file`。双向 TLS 要求成对配置证书和私钥。使用 NATS 用户 JWT 和 seed 时可同时指定 `credentials_file`，无需此认证方式就省略它。多个 realm 使用同一网关时，所有被引用的后端必须开启 TLS、验证证书并配置 CA 与配对的客户端证书和私钥。用户凭据可同时使用。单域明文开发环境显式使用 `"tls": {"enabled": false}`。NATS 拒绝 `verify_certificate: false`。开发机上的明文代理只绑定回环地址，其他进程仍可访问它。

| 字段 | 默认值 | 作用范围 |
|---|---:|---|
| `nats.subject_prefix` | 必填 | 最长 64 字节，点分隔的非空段，只含 ASCII 字母、数字、下划线和连字符 |
| `nats.credentials_file` | 省略 | 交给官方客户端的 .creds 文件 |
| `nats.connect_timeout_ms` | 2000 | 连接、写入期限和初次订阅 flush，范围 1 到 60000 ms |
| `nats.reconnect_wait_ms` | 1000 | 一轮连接失败后的重试间隔，范围 1 到 60000 ms |
| `nats.max_pending_messages` | 1024 | 每条连接上，分别限制发布队列、接收队列、绑定前 DATA 缓存和库内订阅积压 |
| `nats.max_pending_bytes` | 8388608 | 同上，按各队列的负载字节计，元数据另占内存 |
| `nats.max_inflight` | 4096 | 同一 Worker 同一具名后端的请求和流式推送共享上限 |
| `idle_timeout_ms` | 30000 | 代理连接 PING 周期和未结束下行推送的空闲回收期限，网关请求期限独立计算 |

消息数和字节数两项均为正整数，最大为 2,147,483,647。`max_inflight` 是正的 32 位无符号整数。没有为这些限额预分配同等规模的消息内存。估算进程容量时要乘以 Worker 数、实际使用的 NATS 后端数并计入不同队列。传输层、每连接 Exchange 和 Worker 的 realm 配额仍分别生效。代理的 `max_payload` 至少应容纳业务允许的最大单帧，完整 OPEN 的上界是 65,543 字节。

## 主题和消息

每条非空数据消息完整承载一帧现有的 `lyune/2` 编码。长度、OPEN、DATA、EOF、响应模式、授权上下文都沿用公共编解码器。控制信号使用空消息。下表中 P 是配置的主题前缀，G 是本次连接随机产生的地址，R 是 Worker 为路由产生的随机标识，I 是网关分配的流号。B = `P.gw.G.R`。S 和 X 分别标识服务实例和该实例上的请求。

|方向|Subject|Reply|内容|
|---|---|---|---|
|网关 → 队列组|`P.req.realm.group.route_key`|`B.r.I`|请求 OPEN，三个路由数字用十进制|
|选中副本 → 网关|`B.r.I`|`P.in.S.X`|空，绑定后续请求方向|
|网关 → 选中副本|`P.in.S.X`|`B.r.I`|请求 DATA，保持顺序|
|网关 → 选中副本|`P.in.S.X`|`B.r.I`|空，Raw QUIC 在应用 EOF 之前发来了传输 FIN，DATA 读取报告截断|
|网关 → 选中副本|`P.in.S.X`|无|空，取消请求|
|副本 → 网关|`B.r.I`|无|响应 OPEN 或 DATA|
|副本 → 网关|`B.r.I.stop` / `B.r.I.reset`|无|空，停止上传 / 重置流|
|副本 → 网关|`B.p.X`|仅请求投递报告时填写 `P.in.S.X`|独立下行 OPEN 或 DATA|
|网关 → 副本|下行携带的报告地址|无|投递报告 DATA|

G、R、S、X 均为 32 个小写十六进制字符，I 是 16 个小写十六进制字符。每次连接重新生成 G 或 S。副本对需要响应或尚未上传完的 OPEN 回送绑定。已带 EOF 的单向 OPEN 可以由普通订阅者直接消费。

- 网关用实际路由构造主题。认证与生命周期控制帧的帧头包含控制类型，不能用它推断认证服务。服务只订阅明确配置的路由。
- 首个 DATA 可能比绑定更早到达，此时在网关限量暂存。绑定只接受一次，目标必须在当前后端的续写命名空间内。即使服务先返回响应，请求方向也可以继续传输，直到 EOF、STOP 或取消。
- `response = none` 不等待应用层应答。请求方向结束后网关回收内部映射。单向消息的 Reply 仍可用于推导独立下行地址。迟到的响应绝不转换成主动推送。
- 下行只使用已登记的路由标识确定 realm。网关收到推送后仍由既有 egress 校验目的类型、处理连接和群组。地址失效后需要新的请求才能取得新的回程地址。用 NATS 账户和发布/订阅权限隔离信任域，随机地址不替代权限控制。

## 调度和故障

每个 Worker 对每个用到的具名 NATS 后端只建立一条连接和一个回程通配订阅。独立 I/O 线程执行连接、TLS、发布与重连。回调只移交消息并唤醒 libxev，所有流状态由原 Worker 修改。不同路由共享连接和限额，保留各自的 transport 身份与 inflight 索引。SIGHUP 新增路由沿用按需安装流程。

发送、接收、等待绑定的缓存和流表都有上限。未就绪或发送容量耗尽时不接受新请求。对需要响应的请求，支持 no responders 的代理会在无人订阅时返回 503，网关将它映射为当前流的 `backend unavailable`。服务已经收到了请求但未应答时，仍需要等待超时。单向空 FIN 只表示网关已接纳，不能保证有订阅者。网关在发布 OPEN 之前为本地 FIN 预留空间，避免发布后才因通知分配失败而拒绝请求。取消时一并回收待处理的本地通知。接收溢出可能破坏任意流的帧顺序，网关会断开对应的具名连接，防止把丢失中间帧的结果当作成功。连接丢失会使本代映射失效，丢弃未发布队列并唤醒 Worker，其他后端继续工作。重新连接必须完成新订阅的 flush 才能接单。正常退出时先停止接收新任务，在连接仍然健康时限时发送已排队的消息并等待代理 flush，随后等待回调和 I/O 线程退出，再释放 Worker 内存。收尾使用 `connect_timeout_ms` 作为排队发送与最后一次 flush 的时间预算，单次在途写入也有独立期限。代理确认无法证明业务处理器已经执行。

同一轮收到推送 DATA 和空闲到期通知时，[路由传输](../src/backend/nats/transport.zig) 先消费已排队的消息，再检查仍处于空闲的推送。若 Worker 拒绝了非终帧 OPEN，[Pushes.invalidate](../src/backend/nats/push.zig) 按网关句柄立即移除对应的推送记录、归还共享额度并清理回报状态。迟到的 DATA 无法重建该流，也不会释放其他推送的额度。

Go 服务端通过 `backend.Handler`、`Exchange` 和 `Peer` 复用 Direct 的业务处理器，适配层负责订阅、流亲和、取消和背压。验证使用真实 nats-server、Go 服务、网关和客户端，覆盖混合路由、认证、双向流、单向事件、独立推送、服务缺失、过载和重连。

## 读代码和定位故障

| 要追踪的行为 | 代码入口 | 所有权和检查点 |
| --- | --- | --- |
| 加载与安装 | [校验](../src/foundation/transport_config.zig) → [装配](../src/app/config.zig) → [Router](../src/backend/router.zig) | 后端配置在加载时解析。Worker 按 `ScopedRoute` 精确查找，工厂持有实例。 |
| 连接与回调 | [broker.zig](../src/backend/nats/broker.zig) → [client.zig](../src/backend/nats/client.zig) | 前者封装 [nats.c v3.15.0](https://github.com/nats-io/nats.c/releases/tag/v3.15.0)，后者负责订阅就绪、发布队列、断线和等待回调退出。 |
| 跨路由共享 | [factory.zig](../src/backend/nats/factory.zig) → [channel.zig](../src/backend/nats/channel.zig) | 同一 Worker 中同名后端共享连接、在途额度与待绑定缓存额度。不同路由的流表相互独立。 |
| 请求、续写与回程 | [transport.zig](../src/backend/nats/transport.zig) → [request.zig](../src/backend/nats/request.zig) | 每条请求持有自己的绑定地址和 FIFO。响应状态为 `none`、`awaiting_open`、`streaming` 或 `finished`，上传方向独立关闭。 |
| 推送与回报 | [push.zig](../src/backend/nats/push.zig) ↔ [peer.go](../validation/sdk/backend/nats/peer.go) | 独立的推送标识关联 DATA。回报地址只在处理对应 OPEN 时有效。过期扫描按条目倒序继续。 |
| 主题与帧 | [wire.zig](../src/backend/nats/wire.zig) ↔ [wire.go](../validation/sdk/backend/nats/wire.go) | 两端分别验证专属地址，Go 处理器只看到连接标识。业务帧复用 [codec.zig](../src/protocol/codec.zig) 和 [Go 协议包](../validation/sdk/protocol)。 |
| 服务端生命周期 | [server.go](../validation/sdk/backend/nats/server.go) → [stream.go](../validation/sdk/backend/nats/stream.go) | 启动失败返回给调用者。已就绪的连接断开后取消本代处理器，等待退出，再为新连接建立订阅。 |

网关和该 C 库链接同一套静态 OpenSSL。nats.c 读取 .creds 文件并解析 NKey，[credentials.c](../src/backend/nats/credentials.c) 调用 [OpenSSL EVP](https://docs.openssl.org/3.5/man7/EVP_SIGNATURE-ED25519/) 完成代理随机质询的 Ed25519 签名。原生客户端库没有引入 NATS。

[Go SDK](../validation/sdk/backend/nats) 使用 [nats.go v1.53.0](https://github.com/nats-io/nats.go/releases/tag/v1.53.0)，与其余 SDK 包统一使用 Go `1.27.4`。服务入口和处理器示例见 [Go SDK](go_sdk.md)。处理器应监听传入的 context，收到取消信号后尽快返回。网关默认在请求空闲 60 秒后取消，Go 端默认 90 秒清理没有收到取消信号的交换。

[NATS 路由](../src/backend/nats/transport.zig) 的 `resolve` 与发送共用 `isReady`。代理会话必须可用，且当前路由必须完成旧会话的终止事件交付。两者可以按任意顺序完成。连接先恢复时，`ready` 指标会先恢复，仍在清理的路由会拒绝新请求。就绪通知不承诺队列有空位，也不保证业务服务在线。

网关日志的 `[NATS_METRICS]` 按 Worker 汇总。`ready` 表示就绪连接数与具名连接总数。`streams` 是在途数量，`waiting` 是等待副本绑定的 DATA 数，`incoming` 和 `outgoing` 是接收与发送队列中的消息数。`rejected` 统计本地限额和接收失败，`no_responders` 统计代理返回的无人订阅通知，`reconnects` 统计成功恢复次数。原 `[METRICS]` 内的 `backend_connections` 和 `recv_slots` 只统计 Direct。

### 权限边界

网关只需向 `P.req.<允许的路由>` 和 `P.in.*.*` 发布，订阅自己的 `P.gw.G.>`。副本应只订阅被授权的请求和自己的 `P.in.S.*`，向 `P.gw.>` 发布。授权规则需允许实际的订阅表达式。具有这些权限的主体能看见业务负载、令牌或认证材料。不同信任域应使用独立 NATS 账户或前缀、独立凭据与精确权限。避免把通配观察者接到认证主题，也要注意观察者会影响 no responders 判定。参考 [NATS 授权文档](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/authorization)。

使用 JWT 时给网关与副本分别签发 .creds 文件。网关使用 `backends.<name>.nats.credentials_file`，Go 副本通过 `nats.UserCredentials` 传入自己的凭据。文件包含私有 seed，只在运行时加载。路径里的 G 和 S 每次连接都变，静态权限可按限定的前缀放行 `P.gw.*.>` 和 `P.in.*.*`。它们会覆盖该前缀下的所有实例。需要更严格的隔离时应拆分账户或前缀。回归中使用的具体权限见 [测试凭据生成器](../validation/sdk/backend/nats/credentials_test.go)。

### 复现

```bash
./validation/run-nats-regression.sh
./validation/run-im-regression.sh --nats --full
```

第一条使用随机回环端口和临时双向 TLS 证书，分别运行纯 mTLS 和 mTLS 加用户 JWT 两组测试，覆盖服务端证书地址不匹配、端点切换、缺少用户凭据和越权订阅。第二条使用 IM 固定端口与临时数据库，运行前先停止演示进程。设置 `ELECTRON_BIN` 可以同时跑两个 Chromium 窗口。两种后端的完整验收都会在临时数据库上执行三次 Reactor 恢复与两次网关重启。NATS 另做两次代理中断，保留同一条 WSS 会话，核对写入失败、恢复推送和 SQLite 历史。使用 `./validation/run-im-regression.sh --full` 可单独复验 Direct。见 [验证记录](validation.md#core-nats-后端回归)。
