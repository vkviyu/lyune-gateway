# Lyune Validation Client Agent

这是浏览器旁的轻量 Go 验证代理，用于 Mac 与 Linux 两阶段真实环境验证。浏览器不能直接打开自定义 ALPN `lyune/2` 的原生 QUIC，因此代理引用共享的 [Go SDK](../../docs/go_sdk.md) 中的 `sdk/protocol` 与 `sdk/client`，由 `internal/agent` 在其之上暴露本地 HTTP API 与 Gateway 互操作；Gateway 根据路由选择 Direct QUIC 或 Core NATS 连接 Reactor。

两类入口同时保留：

- `/api/connect`、`/api/exchange`：M2–M8 的控制帧、echo、长流、并发和慢读取诊断；
- `/api/im/*`：真实用户认证、独立会话、群命令和后端 `.peer` 推送。应用 token 只保存在 agent 内存，浏览器只持有随机 session id。

要求 JSON 的 POST 接口接收单个对象，整个请求体最多 1 MiB，空白也计入上限。未知字段、`null`、连续多个值或多余内容会返回 HTTP 400。

```bash
go run . --config config/client-agent.json
```

默认配置让 agent 监听 `127.0.0.1:8787` 并连接本机 Gateway。测试云服务器时，复制并修改 `config/client-agent.json`：

```json
{
  "listen": "127.0.0.1:8787",
  "gateway_address": "你的云 Gateway 公网地址:8443",
  "server_name": "证书中的域名",
  "insecure_skip_verify": false,
  "allowed_origins": ["http://127.0.0.1:5173", "http://localhost:5173"]
}
```

`gateway_address` 是 Gateway 的 UDP/QUIC 地址，`server_name` 必须匹配 Gateway 证书的 SAN。只有开发自签名证书无法在本机信任时才使用 `insecure_skip_verify: true`。agent 只应监听 loopback，不是远程管理 API，也不是生产客户端 SDK。

## Go 客户端独立验证

Go 应用可以直接拨号 WSS 或配置 QUIC 优先和 WSS 回退。浏览器的 Raw QUIC 验证代理仍只负责 QUIC。运行 `./validation/run-client-sdk-im.sh --go-only`，可在独立网关与临时数据库上复验 [三用户 IM](sdk_im_test.go) 和 [跨传输频道与组播](game/sdk_interop_test.go)。追加 `--nats` 时只运行 Core NATS 后端的 IM 场景。

## 代码入口

`internal/agent/server.go` 组装 HTTP 路由。真实 IM 的命令、HTTP 适配、会话、推送和事件队列分别在 `im.go`、`im_http.go`、`im_session.go`、`im_push.go` 与 `im_events.go`。每个会话保留最近 512 条事件，每个轮询者使用自己的游标。持久聊天记录仍从 Reactor 读取。

协议验证使用 `exchange.go` 和 `probe.go`，实际认证、请求与推送共用 [Go SDK](../sdk)。从仓库根目录执行 `./validation/run-core-tests.sh` 可复验 Raw QUIC 与 WSS 的半关闭行为。

[游戏 DATAGRAM 回归](../../docs/game_regression.md) 使用单独的 `game` 构建标签，在仓库根目录运行 `./validation/run-game-regression.sh`。它在回环上启动独立网关和 Go 后端，直接调用 SDK，无需启动浏览器代理。
