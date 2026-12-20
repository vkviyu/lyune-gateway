# Go SDK 与可嵌入 Reactor

`validation/sdk` 是客户端与网关后端共享的 Go module。网关可以直连 QUIC 服务，也可以通过 Core NATS 访问同一个处理器。浏览器经 client-agent 使用 Raw QUIC 时，agent 在另一条连接上扮演客户端。

| 包 | 职责 |
| --- | --- |
| `sdk/protocol` | 使用标准库读写 OPEN/DATA、DATAGRAM、组成员与频道绑定，定义认证、生命周期和推送前缀。 |
| `sdk/internal/sequence` | 只在 SDK 内部使用。客户端和后端复用同一套 OPEN 首帧与 DATA 续帧读取检查。 |
| `sdk/client` | 建立客户端会话，处理认证、交换、推送与流半关闭。 |
| `sdk/backend` | 接受网关连接，为每个交换提供独立的请求读取、响应写入和停止上传能力。 |
| `sdk/backend/nats` | 按路由订阅 Core NATS，管理副本绑定、双向收尾、背压与推送报告。 |
| `reactor` | 将认证、业务路由、流式处理和生命周期事件分派给调用方注册的函数。 |
| `reactor/examples/im-sqlite` | 以独立 Go module 提供可运行的 IM 示例，拥有用户名密码、SQLite、群授权和历史记录。 |

普通服务处理器接收请求字节并返回响应字节。流式处理器可以在上传结束前发送最终响应，随后继续读取 DATA，或显式停止上传。认证处理器接收网关提供的 realm、连接 token 和原始凭据，返回准入结果或拒绝原因。应用负责授权与存储。Go 端的客户端、后端和验证程序从同一个 protocol 包取得帧类型。Zig 网关与原生客户端继续使用 `src/protocol`。

Go 编码测试和穿过真实 Zig 网关的半关闭测试使用同一份 OPEN/DATA 字节样本，便于发现帧布局漂移。[协议样本](../validation/sdk/protocol/testdata/service-stream.bin)

本地工作区使用 `validation/go.work` 同时开发四个模块。常规服务只引用 reactor 或 sdk/backend，SQLite 驱动属于示例模块。

## 协议与处理器边界

- [frame.go](../validation/sdk/protocol/frame.go) 构造并验证帧，保留位错误在构造时返回。`codec.go` 负责读写。`body.go` 与 `targets.go` 维护准入、生命周期和目标列表等前缀。
- [客户端](../validation/sdk/client) 的 `dial.go` 配置连接，`control.go` 处理认证和 Ping，`request.go` 选择请求接口，`stream.go` 处理上传、取消、超时和响应，`push.go` 读取网关主动流。客户端 context 被取消时，在阻塞的读写上也会生效。
- [后端](../validation/sdk/backend) 的 `server.go` 负责监听与连接寿命。`exchange.go` 独立维护请求与响应状态。`handler.go` 在处理器返回时收尾。要求响应却未发送首帧时，SDK 返回通用错误。已发送部分响应后失败时，仅重置该流。
- [Peer.Push](../validation/sdk/backend/peer.go) 将 `[]uint64` 的目标列表和业务字节组成 `.peer` 单帧推送。调用成功只表示传输层接纳了这次写入。业务需要送达确认时应单独定义确认机制。
- [可嵌入 Reactor](../validation/reactor) 的 `reactor.go` 注册并分派路由，`control.go` 处理认证与生命周期。该模块不依赖 SQLite 或 IM 示例。

## QUIC 拨号与房间 DATAGRAM

`client.DialConn` 根据解析出的目的 IP 选择 udp4 或 udp6，证书校验使用原始主机名或显式 `ServerName`。拨号失败或会话结束后释放 UDP 套接字。`client.Dial` 复用这条连接路径。

1. 后端从认证上下文取得 `ConnToken`，通过 `Peer.JoinGroup(ctx, groupID, tokens)` 发送加组控制帧。成功返回表示该控制帧已被提交，网关异步应用成员关系。
2. 客户端用 `protocol.BuildChannelBinding` 构造绑定内容，向 `ControlBindChannel` 发起需要应答的交换。先确认回执，再向该频道发包。
3. `protocol.AppendDatagram` 追加两字节帧头和业务载荷，经 `Client.Conn().SendDatagram` 发送。接收端用 `protocol.ParseDatagram` 解析频道和借用的载荷。每条连接有自己的频道编号。应用仍需遵守协商后的报文大小，处理丢失、乱序和过期。

完整示例见[认证与加组](../validation/client-agent/game/room_test.go)、[收发与计时](../validation/client-agent/game/game_test.go)和[运行说明](game_regression.md)。游戏测试走 Raw QUIC，WSS 的临时消息使用已有的传输封装。

## 接入业务服务

Go 包的导入前缀为 `github.com/vkviyu/lyune-gateway/validation`。业务进程调用 `reactor.New()`，注册处理器，最后调用 `Serve`。下面的 `accounts.Authenticate` 由业务实现，它可查询自己的账号服务，并用 `reactor.Deny("invalid credentials")` 返回可向客户端展示的拒绝原因。普通错误留在服务端日志里。

```go
app := reactor.New()
app.HandleAuth(accounts.Authenticate) // func(context.Context, reactor.AuthRequest) (reactor.AuthGrant, error)
app.HandleService(1, 2, func(ctx context.Context, req reactor.Request) ([]byte, error) {
    return []byte("received"), nil
})
cfg := backend.Config{Addr: "127.0.0.1:9443", TLS: tlsConfig}
return app.Serve(ctx, cfg)
```

网关配置决定每个 realm 的认证和生命周期事件发往哪个后端。认证回调可以从 `AuthRequest.Realm` 区分 realm。普通 service 请求的帧只带 group、route_key 和业务负载。IM 示例在业务请求中验证会话 token，再检查群成员资格。后端可以通过 `req.Peer.Push(ctx, destIDs, payload)` 沿当前网关连接发起推送。推送写入成功和收件人收到消息是两个时间点，示例先持久化消息，断线用户重连后可以查历史。

`HandleService` 接受单帧请求。对于 `ResponseNone`，处理器照常执行，框架通过空 FIN 结束响应方向。对分片上传、流式响应或提前回执使用 `HandleStream`。下面的处理器约定调用方请求响应，首帧 body 为上传元数据，后续 DATA 交给业务函数。

```go
app.HandleStream(1, 4, func(ctx context.Context, x *backend.Exchange) error {
    if err := acceptUpload(ctx, x.Open.Body); err != nil {
        x.StopReading()
        return err
    }
    if err := x.Respond([]byte("accepted"), true); err != nil {
        return err
    }
    for {
        chunk, err := x.ReadData()
        if err == io.EOF { return nil }
        if err != nil { return err }
        if err := storeChunk(ctx, chunk.Body); err != nil { return err }
    }
})
```

`Respond(..., true)` 当场发送最后一帧并关闭响应方向。业务可继续读取上传或用 `StopReading()` 停止上传。一次交换可同时有一个读取者和一个写入者，处理器返回前应等待两者结束。取消传给 `Serve` 的 context 后，服务会关闭连接并等待处理器退出。

## 使用 Core NATS

把上面注册好处理器的 `app` 交给适配器。示例引入 `natsbackend "github.com/vkviyu/lyune-gateway/validation/sdk/backend/nats"`。给定 realm 7、认证路由 1/1、业务路由 1/2，两条路由都指向前缀为 `lyune.office` 的后端，服务可按下面的方式启动。

```go
cfg := natsbackend.Config{
    URL:           "nats://127.0.0.1:4222",
    SubjectPrefix: "lyune.office",
    Queue:         "reactor",
    Routes: []natsbackend.Route{
        {Realm: 7, Group: 1, RouteKey: 1},
        {Realm: 7, Group: 1, RouteKey: 2},
    },
}
return natsbackend.Serve(ctx, cfg, app.Handler())
```

同一服务的副本使用同一个队列组。`natsbackend.RouteFromContext(ctx)` 返回精确的订阅路由。普通请求走同一个 `backend.Exchange`，可以使用 `Respond`、`ReadData` 和 `StopReading`。需要独立推送时调用 `Peer.Push` 或 `Peer.JoinGroup`。`Peer.SendFrames(ctx, open, data...)` 负责完整下行流，OPEN 设置 `protocol.FlagReport` 时返回一帧 DATA 诊断结果。建议为等待报告的调用设置截止时间。

`Peer` 可在请求结束后继续用于独立推送。它绑定到接收请求的网关连接和路由。网关更换连接或服务副本重连后，从新请求取得新的 `Peer`。旧地址上的单向发送即使被本地库接纳，也不能证明存在活跃订阅者。

生产者和消费者共用 `protocol.MarshalFrame` 和 `protocol.UnmarshalFrame`。后者要求一个载荷恰好包含一帧。`backend.Stream` 和 `backend.ServeExchange` 供适配器接入，业务代码只依赖 Handler。示例使用本地明文。远程部署时可引入 `github.com/nats-io/nats.go`，在调用 `Serve` 前配置 TLS 和副本自己的用户凭据。根据代理要求选用客户端证书或用户凭据，以下示例同时启用两者。

```go
cfg.URL = "tls://nats-a.internal:4222,tls://nats-b.internal:4222"
cfg.Options = []nats.Option{
    nats.RootCAs("ca.pem"),
    nats.ClientCert("reactor.pem", "reactor.key"),
    nats.UserCredentials("reactor.creds"),
}
```

首次连接失败时 `Serve` 返回错误。运行期间失联会取消对应的 context 并重新建连。业务需要响应取消，避免遗留阻塞的处理器。默认每副本 4096 个交换，每流最多 64 个排队 DATA，全局 DATA 队列默认限制 1024 条消息和 8 MiB 载荷。另对每个库内订阅设置同等积压上限。队列不足时重置受影响的流，底层订阅已丢消息时重建连接。主题、空 FIN、失败与重放边界见 [NATS 传输](nats_transport.md)。

## 在本地使用

从网关根目录执行。完整体验使用仓库内的 React 前端、Go 客户端代理和 SQLite IM 示例。

```sh
./run-im-demo.sh
go -C validation test ./sdk/... ./client-agent/... ./reactor/... ./reactor/examples/im-sqlite/...
```

在其他本地 Go 项目复用时，把业务模块与本仓库的 `validation/reactor`、`validation/sdk` 加入同一个 Go workspace，或在业务项目的 `go.mod` 中为需要的本地模块配置 `replace`。示例的 `go.mod` 展示了独立构建用的相对路径。[示例注册入口](../validation/reactor/examples/im-sqlite/im/service.go) 只组装应用处理器。认证和账户见 `auth.go` 与 `accounts.go`，命令分派见 `commands.go`，群权限、历史、在线租约和推送分别见 `groups.go`、`messages.go`、`presence.go` 和 [delivery.go](../validation/reactor/examples/im-sqlite/im/delivery.go)。`store.go` 负责 SQLite 连接与表结构。

只验证一个模块时可使用 `GOWORK=off go -C validation/sdk test -race -mod=readonly ./...`。需要穿过真实网关验证半关闭时，使用根目录的 `./validation/run-core-tests.sh`。
