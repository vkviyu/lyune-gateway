# Go SDK 与可嵌入 Reactor

`validation/sdk` 是客户端与网关后端共享的 Go module。网关通过 QUIC 连接后端。浏览器经 client-agent 使用 Raw QUIC 时，agent 在另一条连接上扮演客户端。

| 包 | 职责 |
| --- | --- |
| `sdk/protocol` | 使用标准库读写 OPEN/DATA，定义控制码和认证、生命周期、推送目标等协议前缀。 |
| `sdk/client` | 建立客户端会话，处理认证、交换、推送与流半关闭。 |
| `sdk/backend` | 接受网关连接，为每个交换提供独立的请求读取、响应写入和停止上传能力。 |
| `reactor` | 将认证、业务路由、流式处理和生命周期事件分派给调用方注册的函数。 |
| `reactor/examples/im-sqlite` | 以独立 Go module 提供可运行的 IM 示例，拥有用户名密码、SQLite、群授权和历史记录。 |

普通服务处理器接收请求字节并返回响应字节。流式处理器可以在上传结束前发送最终响应，随后继续读取 DATA，或显式停止上传。认证处理器接收网关提供的 realm、连接 token 和原始凭据，返回准入结果或拒绝原因。应用负责授权与存储。Go 端的客户端、后端和验证程序从同一个 protocol 包取得帧类型。Zig 网关与原生客户端继续使用 `src/protocol`。

Go 编码测试和穿过真实 Zig 网关的半关闭测试使用同一份 OPEN/DATA 字节样本，便于发现帧布局漂移。[协议样本](../validation/sdk/protocol/testdata/service-stream.bin)

本地工作区使用 `validation/go.work` 同时开发四个模块。常规服务只引用 reactor 或 sdk/backend，SQLite 驱动属于示例模块。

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

## 在本地使用

从网关根目录执行。完整体验使用仓库内的 React 前端、Go 客户端代理和 SQLite IM 示例。

```sh
./run-im-demo.sh
go -C validation test ./sdk/... ./client-agent/... ./reactor/... ./reactor/examples/im-sqlite/...
```

在其他本地 Go 项目复用时，把业务模块与本仓库的 `validation/reactor`、`validation/sdk` 加入同一个 Go workspace，或在业务项目的 `go.mod` 中为需要的本地模块配置 `replace`。示例的 `go.mod` 展示了独立构建用的相对路径。认证、存储和群组逻辑可分别在 [IM 处理器](../validation/reactor/examples/im-sqlite/im/service.go) 和 [SQLite 实现](../validation/reactor/examples/im-sqlite/im/store.go) 中查阅。
