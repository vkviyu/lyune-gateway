# Go SDK 与可嵌入 Reactor

`validation/sdk` 是客户端与网关后端共享的 Go module。网关可以直连 QUIC 服务，也可以通过 Core NATS 访问同一个处理器。浏览器经 client-agent 使用 Raw QUIC 时，agent 在另一条连接上扮演客户端。

| 包 | 职责 |
| --- | --- |
| `sdk/protocol` | 使用标准库读写 OPEN/DATA、WSS 信封、DATAGRAM、组成员与频道绑定，定义认证、生命周期和推送前缀。 |
| `sdk/internal/jsonbody` | 客户端和后端共用的 JSON 解码逻辑。解码失败时丢弃未完成的结果。 |
| `sdk/internal/sequence` | 只在 SDK 内部使用。客户端和后端复用同一套 OPEN 首帧与 DATA 续帧读取检查。 |
| `sdk/internal/wss` | 管理 TLS 升级、WebSocket 读写、逻辑流和有界队列。 |
| `sdk/client` | 选择 QUIC 或 WSS，统一处理认证、交换、推送与流半关闭。 |
| `sdk/backend` | 接受网关连接，为每个交换提供独立的请求读取、响应写入和停止上传能力。 |
| `sdk/backend/nats` | 按路由订阅 Core NATS，管理副本绑定、双向收尾、背压与推送报告。 |
| `reactor` | 将认证、业务路由、流式处理和生命周期事件分派给调用方注册的函数。 |
| `reactor/examples/im-sqlite` | 以独立 Go module 提供可运行的 IM 示例，拥有用户名密码、SQLite、群授权和历史记录。 |

普通服务处理器接收请求字节并返回响应字节。流式处理器可以在上传结束前发送最终响应，随后继续读取 DATA，或显式停止上传。认证处理器接收网关提供的 realm、连接 token 和原始凭据，返回准入结果或拒绝原因。应用负责授权与存储。Go 端的客户端、后端和验证程序从同一个 protocol 包取得帧类型。Zig 网关与原生客户端继续使用 `src/protocol`。

Go 编码测试和穿过真实 Zig 网关的半关闭测试使用同一份 OPEN/DATA 字节样本，便于发现帧布局漂移。[协议样本](../validation/sdk/protocol/testdata/service-stream.bin)

SDK、client-agent、Reactor 和 SQLite IM 示例的最低 Go 版本都是 **1.27.4**。`validation/go.work` 统一这四个模块的开发版本。使用 GVM 时可执行 `gvm use go1.27.4`。常规服务只引用 reactor 或 sdk/backend，SQLite 驱动属于示例模块。

## Go 客户端建连与回退

导入 `github.com/vkviyu/lyune-gateway/validation/sdk/client`。Go 应用可以直接连网关，不依赖浏览器、client-agent、Node 或原生动态库。

| 传给 `client.Dial` 的地址 | 连接策略 |
| --- | --- |
| 只填 `Address` | 只拨 Raw QUIC，保持已有 Go 调用的行为 |
| 只填 `WSS` | 直接使用 TLS 上的 WebSocket，跳过 UDP |
| 同时填两项 | 先尝试 QUIC，网络不可达或握手超时后尝试一次 WSS |
| 都不填 | 返回配置错误 |

下面的地址对应 [本地 IM 配置](../config/validation-im-macos.json)。`roots` 是用 `x509.NewCertPool()` 创建并用 `AppendCertsFromPEM` 导入仓库 `server.crt` 的证书池。检查导入结果。公网可信证书可用系统根证书池，传 `nil` 即可。`credentials` 是后端约定的字节，SQLite 示例使用带 `action`、`username`、`password` 的 JSON。

```go
func login(ctx context.Context, roots *x509.CertPool, credentials []byte,
    onPush func(client.Push)) (*client.Client, client.AuthGrant, error) {
    c, err := client.Dial(ctx, client.DialConfig{
        Address:    "127.0.0.1:8443",
        ServerName: "localhost",
        RootCAs:    roots,
        WSS: &client.WSSConfig{
            URL:    "wss://localhost:8444/lyune/v2",
            Origin: "http://localhost:5173",
        },
    }, client.Options{OnPush: onPush})
    if err != nil { return nil, client.AuthGrant{}, err }
    grant, err := c.Authenticate(ctx, credentials)
    if err != nil {
        c.Close("authentication failed")
        return nil, client.AuthGrant{}, err
    }
    return c, grant, nil
}
```

成功后由调用方在退出登录时调用 `c.Close("logout")`。从 `grant.Opaque` 解析业务会话，`grant.DestID` 标识网关的推送目标。`c.Transport()` 返回 `client.TransportQUIC` 或 `client.TransportWSS`。`c.Status()` 包含实际地址、TLS ALPN 和 WSS 子协议。只有 QUIC 失败且 WSS 成功时，`FallbackReason` 才有内容。

### 拨号边界

- 显式设置 `ServerName` 可让两个入口使用同一证书身份和 realm。URL 指向 IP 时必须用 `ServerName` 指定域名，供 WSS 设置 TLS SNI 和 HTTP Host。`WSS.URL` 只接受 `wss://`，省略路径时自动补 `/lyune/v2`，升级须协商 `lyune.v2`。`Origin` 需匹配网关白名单，只有监听器允许缺省时可以省略。
- `Timeout` 默认 8 秒，覆盖解析和所有传输握手。调用方更早的截止时间优先。双入口下 `QUICAttemptTimeout` 默认取 1.5 秒和剩余总时间一半中的较小值。显式设定时需给 WSS 留出时间。已取消或总时间耗尽时不会继续拨号。
- 可回退的失败包括 DNS 解析失败、UDP 不可用、网络不可达和 QUIC 尝试超时。地址格式错误、证书或主机名校验失败、ALPN 不匹配、对端明确拒绝均直接返回。两个入口都失败时用 `errors.As` 取得 `*client.DialError` 的 `QUIC` 与 `WSS` 字段。认证发生在建连后，错误密码不会触发回退。
- `KeepAlivePeriod` 默认 10 秒。WSS 客户端用 WebSocket Ping/Pong 保活，三个周期没有 Pong 会终止连接。应用层 `Ping` 与 `Heartbeat` 仍可用于网关检查。

### 可选的并行重拨

移动网络上，一次 QUIC 超时只能说明本次握手没在预算内完成。调用 `client.DialWithQUICRetry(ctx, cfg, opts)` 时，首次 QUIC 握手仍使用 `QUICAttemptTimeout`。如果遇到允许回退的网络错误，SDK 同时启动 WSS 和一次全新的 QUIC 握手。配置单个入口时与 `client.Dial` 相同。

| 返回值 | 调用方的责任 |
| --- | --- |
| `err != nil` | 处理建连失败，没有需要接管的连接 |
| `c != nil, retry == nil` | 只对 `c` 认证。结束时关闭它 |
| `c != nil, retry != nil` | WSS 先就绪。先用 `c` 恢复服务，再选择接管或放弃并行的 QUIC 握手 |

- 只给获选连接安装 `opts`。SDK 不会提交凭据。首次 QUIC 的证书、协议和明确拒绝错误会阻止启动并行尝试。`client.IsReachabilityError` 可用于判断单次拨号错误是否属于可回退的网络错误。
- `retry.Wait(ctx, separateOpts)` 只能接管一次，成功后返回一条独立且未认证的 QUIC 连接。使用独立的推送处理器，以免把候选连接的事件混入主连接。放弃接管、认证失败或退出时调用 `retry.Close()`。它不会关闭已接管的连接或影响 WSS。
- 发起拨号的上下文在返回后可以取消。尚未接管的握手最迟在原总截止时间与重拨开始后 1.5 秒两者中较早的时间释放。取消等待也会放弃候选。
- 应用可在 WSS 正常收发的同时异步验证候选，通过心跳、原会话恢复和同步检查后再交接。登录拒绝、账号变化、业务请求和文件信令的处理都由应用决定。SDK 不会擅自替换已有客户端。

### IM 断线处理

连接建立后固定使用一条传输，不会在后台切换、自动重新登录或重发消息。监听 `c.Closed()`，用 `errors.Is(c.CloseCause(), client.ErrKicked)` 识别被踢下线，用 `client.ErrRedirected` 识别重定向。`OnControl` 可以接收网关通知，关闭和通知可能同时发生。

普通断线后，应用可退避重拨，再次认证并恢复频道绑定。推送回调可能并发执行，应用应按业务消息 ID 合并实时推送与历史。发送失败时，消息可能已经落库，重试需业务幂等键或先查历史确认。详见[三用户混合传输联调](../validation/client-agent/sdk_im_test.go)。

## 先选调用方式

`backends.<name>.transport` 只决定网关到后端使用直连 QUIC 还是 Core NATS。路由无需增加 `streaming` 配置。请求和响应各自用 OPEN 开始，单帧消息在 OPEN 上标 EOF，多帧消息在最后一个 DATA 上标 EOF。是否需要业务响应由请求的 `ResponseMode` 决定。这几个选择彼此独立。

| 需求 | Go 客户端 | Go 后端 |
| --- | --- | --- |
| 一次调用拿到完整结果 | `Request` | `HandleService` 接受单帧请求，`HandleBuffered` 接受指定上限内的多帧请求 |
| 单向通知 | `SendNoResponse` | 两种完整请求处理器都执行，忽略返回值 |
| 单帧请求，逐块读取回复 | `RequestStream` 或 `RequestTo` | `HandleStream` 配合 `Respond` 或 `RespondFrom` |
| 边上传边接收 | `OpenStream` 配合 `Send`、`End`、`Recv` | `HandleStream` 配合 `Open.Body`、`ReadData`、`Respond` |
| 接收后端推送 | `Options.OnPush` 或 `OnPushStream` | `Peer.Push`、`Multicast` 及其流式和回报方法 |
| 自行处理帧或接入传输 | `Exchange`、`OpenBidiStream`、`AcceptStream`、`ExchangeOnStream`、`protocol` | `WriteFrame`、`Peer.SendFrames`、`backend.Stream`、`ServeExchange` |

### 用泛型方法收发 JSON

业务已经约定 JSON 时，可以直接指定结果类型。下例以 IM 的 `history` 命令为例，`token` 来自 IM 认证成功后的会话，`groupID` 是用户已加入的群。每条消息的 ID 直接解析到 `uint64`。

```go
type Message struct {
    ID   uint64 `json:"id"`
    Text string `json:"text"`
}

type History struct {
    OK       bool      `json:"ok"`
    Error    string    `json:"error"`
    Messages []Message `json:"messages"`
}

func history(ctx context.Context, c *client.Client, token string, groupID uint64) ([]Message, error) {
    reply, err := c.RequestJSON[History](ctx, 1, 2, map[string]any{
        "type": "history", "token": token, "group_id": groupID,
    })
    if err != nil {
        return nil, err
    }
    if !reply.OK {
        return nil, errors.New(reply.Error)
    }
    return reply.Messages, nil
}
```

- `c.RequestJSON[T]` 先用 `encoding/json.Marshal` 编码请求，再调用 `Request` 并解码完整回复。请求必须装进一帧，回复沿用 `MaxMessageBytes`。已经编码好的字节可以直接交给 `Request`。普通 `[]byte` 传给 `RequestJSON` 时遵循 Go 的 JSON 规则，会编码成 Base64 字符串。
- `push.DecodeJSON[T]()` 只解析 `client.Push.Payload`，保留 `Dest` 和 `Targets`。推送体可能还包含事件类型和消息外层对象，请按完整事件定义 `T`。可参考[混合传输群聊测试](../validation/client-agent/sdk_im_test.go)。
- `x.ReadJSON[T](limit)` 供 `backend.Exchange` 处理器使用。它按字节数限制 OPEN 和所有 DATA 的总长度，再解码一次。超限会返回 `protocol.ErrMessageTooLarge`。如果 JSON 无效，仍可用 `x.RespondBytes` 向需要回复的客户端返回业务错误。

三个方法出错时都返回 `T` 的零值。用 `errors.AsType[*client.GatewayError](err)` 或 `errors.AsType[*json.UnmarshalTypeError](err)` 区分网关拒绝与字段类型错误。JSON 解码沿用标准库对 `null`、缺失字段和未知字段的规则，业务仍需检查必填字段、权限和成功状态。认证凭据、二进制帧、流式分块和 DATAGRAM 继续使用已有字节接口。

### 客户端请求

下面假设 `c` 已经通过 `client.Dial` 建立连接，并完成该 realm 所要求的认证。使用 `errors.As` 可以分别识别 `*client.AuthError`（后端拒绝凭据）和 `*client.GatewayError`（网关拒绝这次交换）。`Heartbeat` 只检查网关存活，`Ping` 回显载荷。QUIC 和 WSS 共用以下接口。

```go
func ask(ctx context.Context, c *client.Client, prompt []byte, dst io.Writer) error {
    ctx, cancel := context.WithTimeout(ctx, time.Minute)
    defer cancel()
    _, err := c.RequestTo(ctx, 1, 4, prompt, dst)
    return err
}
```

`Request` 默认最多聚合 8 MiB 响应，可用 `client.Options.MaxMessageBytes` 调整。超出上限返回 `protocol.ErrMessageTooLarge`，不返回部分成功结果。`Request`、`Authenticate`、`Ping`、`Heartbeat` 和 `Exchange` 在 context 没有截止时间时默认 12 秒。`SendNoResponse` 默认为 4 秒，成功表示收到网关的空 FIN，持久化和处理结果由业务协议确认。

流式方法沿用调用方的 context，覆盖建流、写入和读取。用 `defer s.Close()` 清理提前返回的路径。下面配对的后端先发出接收许可，再继续读取上传。

```go
func upload(ctx context.Context, c *client.Client, meta []byte, content io.Reader) error {
    s, err := c.OpenStream(ctx, 1, 4, meta, client.StreamOptions{})
    if err != nil { return err }
    defer s.Close()
    receipt, err := s.ReadAll(128)
    if err != nil { return err }
    if string(receipt) != "accepted" { return errors.New("upload declined") }
    return s.SendFrom(content)
}
```

- `StreamOptions{}` 保留上传方向。`EndSend: true` 让 OPEN 同时结束上传。`NoResponse: true` 允许分块单向通知，写完后仍须 `Recv` 到 `io.EOF` 或处理网关拒绝。
- `Send` 和 `End` 各写一帧，载荷最多 65,535 字节。`Write` 自动拆帧，可配合 `io.Copy` 和 `CloseSend`。`SendFrom` 读到 EOF 时自动结束上传。
- `Recv` 逐块读取，`RecvFrame` 保留头字段。最后一块可以为空，再读才返回 `io.EOF`。`ReadAll(limit)` 和 `WriteTo(dst)` 消费剩余内容。可并行运行一个读者和一个写者。持续双工协议应及时读取，避免两边都在等待发送窗口。
- 远端 STOP 只停止本地上传，仍可继续读回复。`Close` 或取消 context 会中止未完成的方向。SDK 无法打断应用自行阻塞的 `io.Reader` 或 `io.Writer`，调用方须安排其退出。

## 协议与处理器边界

- [frame.go](../validation/sdk/protocol/frame.go) 构造并验证帧，保留位错误在构造时返回。`codec.go` 负责读写。`body.go` 与 `targets.go` 维护准入、生命周期和目标列表等前缀。
- [客户端](../validation/sdk/client) 的 `dial.go` 配置连接，`control.go` 处理认证和 Ping，`request.go` 选择请求接口，`duplex.go` 管理双向流，`transport.go` 适配两种传输，`stream.go` 实现低级流操作，`push.go` 读取网关主动流。客户端 context 被取消时，在阻塞的读写上也会生效。
- [后端](../validation/sdk/backend) 的 `server.go` 负责监听与连接寿命。`exchange.go` 独立维护请求与响应状态。`handler.go` 在处理器返回时收尾。要求响应却未发送首帧时，SDK 返回通用错误。已发送部分响应后失败时，仅重置该流。
- [Peer.Push](../validation/sdk/backend/peer.go) 将 `[]uint64` 的目标列表和业务字节组成 `.peer` 单帧推送。调用成功只表示传输层接纳了这次写入。业务需要送达确认时应单独定义确认机制。
- [可嵌入 Reactor](../validation/reactor) 的 `reactor.go` 注册并分派路由，`control.go` 处理认证与生命周期。该模块不依赖 SQLite 或 IM 示例。

## 低级流与频道数据报

需要自行读写帧时，通过 `c.OpenBidiStream(ctx)` 开流。申请成功后及时写完 OPEN 或取消两个方向。WSS 按流号顺序提交完整 OPEN，各流的 DATA 可以交错。首次写入前调用 `CancelRead` 仍可上传，SDK 会在发送第一段数据之前发送 STOP。若预留后直接取消两个方向，则不发送任何记录。`c.AcceptStream(ctx)` 用于手动接收主动流，请勿与 `OnPush`、`OnPushStream` 或 `OnControl` 同时使用。低级流的 context 只约束申请或接收操作，后续可用 `SetReadDeadline` 和 `SetWriteDeadline` 分设读写截止时间，或用 `SetDeadline` 同时设置。需要中止某个方向时调用 `CancelRead` 或 `CancelWrite`。读完推送需用 `Close` 返回空 FIN。

低级流接口 `ExchangeOnStream`、`ExchangeStreamBody` 和 `SendNoResponseOnStream` 与 `Stream.RecvFrame` 共用[响应读取逻辑](../validation/sdk/client/stream.go)。需要响应时，直接收到空 FIN 会返回 `io.ErrUnexpectedEOF`。单向请求可以空 FIN 成功。拒绝帧必须带应用 EOF，随后读到传输 FIN 才能作为完整的网关拒绝处理。`ExchangeOnStream` 和 `ExchangeStreamBody` 保留原始响应头，业务接口和单向发送接口将完整拒绝转为 `*GatewayError`。

`ExchangeStreamBody` 的聚合上限为 `client.DefaultMessageLimit`（8 MiB），超过时返回 `protocol.ErrMessageTooLarge`，不交付部分响应。该函数不读取 `Client` 的 `MaxMessageBytes` 设置。大响应可用 `RequestTo` 增量写入，或通过 `RequestStream` 逐帧消费。

`client.DialConn` 专用于 QUIC，按目的地址选择 udp4 或 udp6，拨号失败或会话结束后释放 UDP 套接字。WSS 上 `c.Conn()` 返回 `nil`，`c.ActiveConn()` 返回 `client.ErrNotQUIC`。WSS 信封编解码见 [protocol/wss.go](../validation/sdk/protocol/wss.go)。

WSS 每个方向最多 64 条活跃逻辑流，本地开流满额后等待空位或 context 取消。单流未读上限为 128 条记录或 1 MiB，每连接未读载荷上限为 8 MiB。超限流返回 `client.ErrWSSSlowReader`，其他流仍可收发。详见 [WSS 传输](wss_transport.md)。

### 房间数据报

1. 后端从认证上下文取得 `ConnToken`，按连接所属网关分组，分别通过该节点的 `Peer.JoinGroup(ctx, groupID, tokens)` 发送加组控制帧。成功返回表示该控制帧已被提交，网关异步应用成员关系。
2. 客户端调用 `c.BindChannel(ctx, channel, groupID)` 并等待回执。先于成员变更到达的绑定会被拒绝。每条连接独立选择 0 到 7 号频道，同一组的两台设备可分别使用 2 和 6。
3. 使用 `c.SendDatagram(channel, payload)` 和 `c.ReceiveDatagram(ctx)`。后端可调用 `peer.MulticastDatagram(ctx, groupIDs, payload)`。应用需要遵守协商大小并容忍丢失、乱序和过期。
4. `c.UnbindChannel(ctx, channel)` 解除本机映射。后端调用 `peer.LeaveGroup(ctx, groupID, tokens)` 撤销成员资格。低级接口保留 `protocol.BuildChannelBinding`、`AppendDatagram` 和 `ParseDatagram`，同一连接只启用一个数据报读取循环。

完整示例见[认证与加组](../validation/client-agent/game/room_test.go)、[收发与计时](../validation/client-agent/game/game_test.go)和[运行说明](game_regression.md)。游戏性能测试走 Raw QUIC。[混合频道测试](../validation/client-agent/game/sdk_interop_test.go) 验证 QUIC DATAGRAM 与 WSS EPHEMERAL 互通。WSS 的 1,200 字节限制包含 2 字节频道头，队列繁忙时可返回 `client.ErrWSSQueueFull`。WSS 经过 TCP，存在队头阻塞，适合允许丢弃的短时状态。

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

`HandleService` 接受单帧请求。对于 `ResponseNone`，处理器照常执行，框架通过空 FIN 结束响应方向。业务需要等上传完成再处理时，可用 `HandleBuffered` 明确最大请求字节数。完整请求超限时跳过业务处理器。两种处理器都自动拆分大型响应。

```go
app.HandleBuffered(1, 3, 2 << 20, func(ctx context.Context, req reactor.Request) ([]byte, error) {
    return processDocument(ctx, req.Body)
})
```

需要立即消费首帧、流式响应或提前回执时使用 `HandleStream`。下面的处理器约定调用方请求响应，首帧 body 为上传元数据，后续 DATA 交给业务函数。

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

读取请求时，可选 `x.ReadAll(limit)`、`x.ReadJSON[T](limit)` 或 `x.CopyRequest(dst)`，三者都包含首帧且只能消费一次。手工读取时使用 `x.Open.Body` 和 `x.ReadData()`。`x.RespondBytes` 自动拆分已有字节，`x.RespondFrom` 边读边发，源读取失败时应把错误返回给框架。一次流式响应已经发出尾帧后，上面的上传示例无法再靠这条响应报告落盘结果。

## 服务端推送与连接控制

| `backend.Peer` 方法 | 目标与返回语义 |
| --- | --- |
| `Push`、`Multicast` | 发送完整消息，目标分别为 dest ID 列表和网关组 ID 列表。编码前缀与应用数据合计最多 65,535 字节 |
| `PushWithReport`、`MulticastWithReport` | 返回未受理的目标 ID。组播只统计发起 Worker 的本地投递，无法据此判断组是否为空。业务已读需要独立确认 |
| `PushFrom`、`MulticastFrom` | 从 `io.Reader` 增量发送，首帧冻结目标，每次最多 `backend.MaxStreamTargets`（8）个 ID，超限可用 `errors.Is(err, backend.ErrTooManyStreamTargets)` 识别 |
| `JoinGroup`、`LeaveGroup` | 传入组 ID 和连接 token 列表，异步更新网关成员关系 |
| `KickOff`、`KickOffWithReport` | 传入认证上下文中的 128 位连接 token。后者返回未命中的 token。离线事件代表准入已撤销，QUIC 关闭期间原 token 仍可能被定位，直到连接槽位释放 |
| `SendFrames` | 调用者提供完整 OPEN/DATA 序列。报告位设在 OPEN 上，回报为终结 DATA。流式推送在 OPEN 阶段结算目标 |

`Peer.SendFrames` 在提交前逐帧校验。`Frame.ValidatePushOpen` 检查目的地、响应模式和列表长度，直接返回目标数。用户或群列表后面可以附带业务负载，连接控制的令牌列表必须恰好占满剩余字节。`JoinGroup` 和 `LeaveGroup` 不支持回报。仅单帧组播可以设置 `FlagUnreliable`。Direct 回报须以单个 DATA 的 EOF 和传输 FIN 结束，两者可以分开到达。

**控制消息的节点范围**。后端应随连接令牌保存所属网关的 `Peer` 回程。向多个节点的连接发送 `JoinGroup`、`LeaveGroup` 或 `KickOff` 时，按所属节点分批调用对应的 `Peer`。网关只在本节点的 Worker 间转交这三种控制消息。无回报调用成功仅表示控制帧已提交。`KickOffWithReport` 可查询网关未受理的令牌，跨 Worker 入队后仍需等待目标 Worker 执行。详见[下行控制契约](protocol_design.md#72-下行)。

`client.Options.OnPush` 聚合后回调，与 `Request` 共用 `MaxMessageBytes` 上限。`OnPushStream` 优先，回调中可用 `p.Recv()`、`p.ReadAll(limit)` 或 `p.WriteTo(dst)`。检查 `p.Dest` 即可区分 `p.Targets` 中的用户和组。第一块已去掉目标前缀，可能为空。每条推送可并发回调，退出回调会停止未消费的内容。网关主动发出的控制通知单独交给 `OnControl`，避免把二进制通知交给业务解码器。三种回调都未设置时，可自己用 `c.AcceptStream(ctx)` 和 `client.OpenPush`，此时自行管理 FIN 和取消。

自定义适配器可通过 `backend.NewPeer` 接入批量写入，或用 `NewStreamingPeer` 逐帧消费 `FrameProducer`。生产者会复用读取缓冲，回调需要在返回前消费或复制帧。Direct QUIC 与 Core NATS 均支持增量推送。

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

同一服务的副本使用同一个队列组。`natsbackend.RouteFromContext(ctx)` 返回精确的订阅路由。普通请求走同一个 `backend.Exchange`，可以使用 `Respond`、`ReadData` 和 `StopReading`。需要独立推送时调用 `Peer.Push`。加组时用目标连接所属网关的 `Peer.JoinGroup`。`Peer.SendFrames(ctx, open, data...)` 负责完整下行流，OPEN 设置 `protocol.FlagReport` 时返回一帧 DATA 诊断结果。建议为等待报告的调用设置截止时间。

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

单独验证 Go App 链路时运行下面任一条命令。脚本通过 Node 生成隔离配置，`--go-only` 跳过 Node 原生绑定的构建与测试。每轮使用临时证书、测试账号和独立 SQLite 库，不要求修改系统钥匙串。

```sh
./validation/run-client-sdk-im.sh --go-only
./validation/run-client-sdk-im.sh --go-only --nats
```

在其他本地 Go 项目复用时，把业务模块与本仓库的 `validation/reactor`、`validation/sdk` 加入同一个 Go workspace，或在业务项目的 `go.mod` 中为需要的本地模块配置 `replace`。示例的 `go.mod` 展示了独立构建用的相对路径。[示例注册入口](../validation/reactor/examples/im-sqlite/im/service.go) 只组装应用处理器。认证和账户见 `auth.go` 与 `accounts.go`，命令分派见 `commands.go`，群权限、历史、在线租约和推送分别见 `groups.go`、`messages.go`、`presence.go` 和 [delivery.go](../validation/reactor/examples/im-sqlite/im/delivery.go)。`store.go` 负责 SQLite 连接与表结构。

只验证一个模块时可使用 `GOWORK=off go -C validation/sdk test -race -mod=readonly ./...`。需要穿过真实网关验证半关闭时，使用根目录的 `./validation/run-core-tests.sh`。
