// Package client 提供接入 Lyune Gateway 的原生 Go QUIC 客户端 SDK（ALPN "lyune/2"）。
//
// 本包封装了连接握手与保活、网关控制面准入认证（Authenticate）、带响应与无响应服务调用
// （Request / SendNoResponse）、连接探活（Ping），以及服务端主动发起的 .peer 推送流接收。
// SDK 只负责协议帧与 QUIC 流生命周期，不解析或绑定任何具体业务序列化格式（JSON / Protobuf 等）。
//
// Client 的所有导出方法均可安全地由多个 goroutine 并发调用，每次请求自动在底层连接上多路复用一条独立的双向 QUIC 流。
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/sdk/wire"
)

const (
	// DefaultDialTimeout 是 DialConfig.Timeout 未指定时的默认握手超时时间。
	DefaultDialTimeout = 8 * time.Second
	// DefaultExchangeTimeout 是调用方传入的 Context 未设置 Deadline 时，
	// Authenticate、Request、Ping、Exchange 默认采用的单次请求超时时间。
	DefaultExchangeTimeout = 12 * time.Second
	// DefaultNoResponseTimeout 是调用方传入的 Context 未设置 Deadline 时，
	// SendNoResponse 等待网关空 FIN 准入确认的默认超时时间。
	DefaultNoResponseTimeout = 4 * time.Second
	// DefaultKeepAlivePeriod 是 DialConfig.KeepAlivePeriod 未指定时的默认 QUIC 保活周期。
	DefaultKeepAlivePeriod = 10 * time.Second
)

// DialConfig 定义连接 Lyune Gateway 所需的网络与 TLS 参数。
type DialConfig struct {
	// Address 是网关 UDP 监听地址，格式为 "host:port"（例如 "127.0.0.1:8443" 或 "gw.example.com:8443"）。
	Address string
	// ServerName 是 TLS SNI 服务名，网关同时依据 SNI 判定连接所属的隔离域（realm），必须与网关证书 SAN 匹配。
	ServerName string
	// RootCAs 指定验证网关服务端证书所使用的受信任根证书池；为 nil 时使用操作系统默认根证书池。
	RootCAs *x509.CertPool
	// InsecureSkipVerify 为 true 时跳过服务端证书链与主机名校验，仅限本地自签名开发调试使用，生产环境切勿开启。
	InsecureSkipVerify bool
	// Timeout 是 QUIC + TLS 1.3 握手超时时间；小于等于 0 时使用 DefaultDialTimeout。
	Timeout time.Duration
	// KeepAlivePeriod 是空闲连接发送 QUIC PING 保活帧的间隔；小于等于 0 时使用 DefaultKeepAlivePeriod。
	KeepAlivePeriod time.Duration
}

// Options 配置 Client 运行期的异步事件回调。
type Options struct {
	// OnPush 在收到网关主动打开的 .peer 推送流并成功解码后触发。
	// 若设置为非 nil，Client 会在后台自动启动推送流接收循环，并在读取完毕后向网关回发空 FIN 收尾；
	// 每条推送在独立 goroutine 中回调，宿主实现需自行保证并发安全。
	// 若为 nil，Client 不会抢占 conn.AcceptStream，高级调用方可自行接管服务端流。
	OnPush func(Push)
	// OnError 在后台接收或解析服务端推送流发生非预期错误时回调；为 nil 时静默丢弃异常推送流。
	OnError func(error)
}

// Push 表示一条由后端发起、经网关 .peer 流投递到客户端的实时推送消息。
type Push struct {
	// ReceivedAt 是客户端完成该推送帧读取的 UTC 时间戳。
	ReceivedAt time.Time
	// Targets 是推送帧头携带的目标 destID 列表。
	Targets []uint64
	// Payload 是后端下发的原始业务负载字节（已剥离目标列表前缀，独立拷贝可安全持有）。
	Payload []byte
}

// AuthGrant 表示网关准入认证成功（ControlAuthSuccess）后返回的结果。
type AuthGrant struct {
	// DestID 是网关为当前客户端身份绑定的路由标识（用于接收后续 .peer 定向推送）。
	DestID uint64
	// TTLSeconds 是本次准入租约在网关侧的有效时长（秒）。
	TTLSeconds uint32
	// Opaque 是后端认证服务原样透传给客户端的业务会话数据（如业务登录态 token、用户资料等）。
	Opaque []byte
}

// Status 描述 Client 当前的连接与网关准入快照。
type Status struct {
	// Connected 为 true 表示底层 QUIC 连接仍处于活跃未关闭状态。
	Connected bool
	// Target 是拨号时指定的网关目标地址。
	Target string
	// ServerName 是握手使用的 TLS SNI 名称。
	ServerName string
	// ALPN 是已完成协商的 TLS 应用层协议名（正常连接为 "lyune/2"）。
	ALPN string
	// LocalAddress 是本机侧绑定的 UDP 地址（Connected 为 true 时有效）。
	LocalAddress string
	// RemoteAddress 是对端网关的 UDP 地址（Connected 为 true 时有效）。
	RemoteAddress string
	// ConnectedAt 是 Client 实例建立连接的时间。
	ConnectedAt time.Time
	// DestID 是最近一次 Authenticate 成功后记录的准入身份标识；未认证时为 0。
	DestID uint64
	// AdmissionTTL 是最近一次 Authenticate 成功后记录的准入有效期（秒）；未认证时为 0。
	AdmissionTTL uint32
	// ConnectionClosedBy 记录连接主动关闭原因或底层 QUIC 终止错误文本。
	ConnectionClosedBy string
}

// GatewayError 表示网关在流级别明确下发了 ControlGatewayError（0xF0）拒绝本次交换
// （例如路由不存在、未完成准入认证、并发配额耗尽或后端暂不可达）。
//
// 调用方可通过 errors.As(err, &gwErr) 将网关侧拒绝与底层网络/超时错误区分开；
// 该错误仅影响当前请求流，底层 QUIC 连接仍然健康可复用。
type GatewayError struct {
	Reason string
}

func (e *GatewayError) Error() string {
	return e.Reason
}

// Client 管理一条与 Lyune Gateway 建立的原生 lyune/2 QUIC 连接。
//
// 实例创建后可由多个 goroutine 并发复用；退出账号或应用关闭时应调用 Close 释放底层 UDP 与协程资源。
type Client struct {
	conn        *quic.Conn
	target      string
	serverName  string
	connectedAt time.Time
	onPush      func(Push)
	onError     func(error)

	mu        sync.RWMutex
	destID    uint64
	ttl       uint32
	closedErr string
}

// DialConn 按 cfg 建立一条协商了 wire.ALPN、TLS 1.3 且启用 QUIC Datagram 与保活的底层 *quic.Conn。
// 绝大多数场景应优先使用高级封装 Dial；仅当调用方需要自行管理裸连接时才直接调用本函数。
func DialConn(ctx context.Context, cfg DialConfig) (*quic.Conn, error) {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultDialTimeout
	}
	keepAlive := cfg.KeepAlivePeriod
	if keepAlive <= 0 {
		keepAlive = DefaultKeepAlivePeriod
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := quic.DialAddr(dialCtx, cfg.Address, &tls.Config{
		ServerName:         cfg.ServerName,
		RootCAs:            cfg.RootCAs,
		NextProtos:         []string{wire.ALPN},
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}, &quic.Config{
		EnableDatagrams: true,
		KeepAlivePeriod: keepAlive,
	})
	if err != nil {
		return nil, fmt.Errorf("QUIC dial %s: %w", cfg.Address, err)
	}
	return conn, nil
}

// Dial 建立到网关的 QUIC 连接并返回可立即发起认证或请求的 *Client。
// 若 opts.OnPush 非空，将在后台自动接收网关下发的 .peer 推送流。
func Dial(ctx context.Context, cfg DialConfig, opts Options) (*Client, error) {
	conn, err := DialConn(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return New(conn, cfg.Address, cfg.ServerName, opts), nil
}

// New 将一条已建立的 *quic.Conn 包装为 *Client。
// target 与 serverName 仅用于填充 Status 快照元数据。
func New(conn *quic.Conn, target, serverName string, opts Options) *Client {
	c := &Client{
		conn:        conn,
		target:      target,
		serverName:  serverName,
		connectedAt: time.Now(),
		onPush:      opts.OnPush,
		onError:     opts.OnError,
	}
	if opts.OnPush != nil {
		go c.acceptPushes()
	}
	return c
}

// Conn 返回底层 *quic.Conn 供需要直接操作原生流或 Datagram 的高级场景使用。
func (c *Client) Conn() *quic.Conn {
	return c.conn
}

// ActiveConn 在底层 QUIC 连接仍存活时返回 *quic.Conn；若连接已断开则返回包含断开原因的错误。
func (c *Client) ActiveConn() (*quic.Conn, error) {
	select {
	case <-c.conn.Context().Done():
		return nil, fmt.Errorf("QUIC connection is closed: %w", context.Cause(c.conn.Context()))
	default:
		return c.conn, nil
	}
}

// Authenticate 在新的双向流上向网关发送 ControlAuthRequest（0x10）完成连接准入认证。
//
// credentials 为直接透传给后端认证服务的原始凭据字节（单帧上限 wire.MaxBodySize）。
// 认证成功时自动更新 Client.Status() 中的 DestID 与 AdmissionTTL，并返回包含后端透传数据的 AuthGrant；
// 若认证被拒绝或网关报错（如未配置认证服务，返回 *GatewayError），返回相应错误。
func (c *Client) Authenticate(ctx context.Context, credentials []byte) (AuthGrant, error) {
	request, err := wire.NewOpen(wire.DestGateway, 0, wire.ControlAuthRequest, wire.ResponseRequired, wire.FlagEOF, credentials)
	if err != nil {
		return AuthGrant{}, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return AuthGrant{}, err
	}
	if response.Header.Type != wire.FrameOpen || response.Header.DestKind != wire.DestGateway {
		return AuthGrant{}, errors.New("gateway returned an invalid authentication response")
	}
	switch response.Header.RouteKey {
	case wire.ControlAuthFailure:
		return AuthGrant{}, fmt.Errorf("authentication rejected: %s", response.Body)
	case wire.ControlGatewayError:
		return AuthGrant{}, &GatewayError{Reason: string(response.Body)}
	case wire.ControlAuthSuccess:
	default:
		return AuthGrant{}, fmt.Errorf("unexpected authentication control type 0x%02x", response.Header.RouteKey)
	}

	destID, ttl, opaque, err := wire.ParseAuthGrant(response.Body)
	if err != nil {
		return AuthGrant{}, fmt.Errorf("parse auth grant: %w", err)
	}
	c.mu.Lock()
	c.destID = destID
	c.ttl = ttl
	c.mu.Unlock()
	return AuthGrant{
		DestID:     destID,
		TTLSeconds: ttl,
		Opaque:     append([]byte(nil), opaque...),
	}, nil
}

// Request 向指定后端服务路由 (group, routeKey) 发起一次需要响应的请求，并返回完整重组后的响应负载字节。
//
// 行为细节：
//   - 请求体 body 作为单帧 OPEN+EOF 发送（最大 wire.MaxBodySize 字节）；如需分片上传超大请求，请使用 Conn().OpenStreamSync 配合 ExchangeStreamBody；
//   - 若 parent 未设置 Deadline，默认应用 DefaultExchangeTimeout；
//   - 下行支持单帧（OPEN+EOF）及超过 64KB 的多帧流式响应（OPEN + N×DATA 直至 FlagEOF），自动按序拼接返回；
//   - 若后端提前发送 STOP_SENDING 终止上行但同时发回了合法响应，仍会完整保留并返回该响应；
//   - 若网关拒绝该路由/权限，返回 *GatewayError。
func (c *Client) Request(parent context.Context, group, routeKey uint8, body []byte) ([]byte, error) {
	request, err := wire.NewOpen(wire.DestService, group, routeKey, wire.ResponseRequired, wire.FlagEOF, body)
	if err != nil {
		return nil, err
	}
	ctx, cancel := c.withDefaultTimeout(parent, DefaultExchangeTimeout)
	defer cancel()
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("open QUIC stream: %w", err)
	}
	header, responseBody, err := ExchangeStreamBody(ctx, stream, request)
	if err != nil {
		return nil, err
	}
	if header.DestKind == wire.DestGateway && header.RouteKey == wire.ControlGatewayError {
		return nil, &GatewayError{Reason: string(responseBody)}
	}
	if header.DestKind != wire.DestService {
		return nil, errors.New("gateway returned an invalid service response")
	}
	return responseBody, nil
}

// SendNoResponse 向指定后端服务路由 (group, routeKey) 发起一次无需业务响应的请求（ResponseNone，如正在输入状态等）。
//
// 返回 nil 仅代表网关已完成准入校验并将请求转发至后端传输层（对端以空 FIN 确认），不代表后端业务逻辑处理完成；
// 若网关因未认证、路由缺失或配额不足拒绝该请求，返回 *GatewayError。
func (c *Client) SendNoResponse(parent context.Context, group, routeKey uint8, body []byte) error {
	request, err := wire.NewOpen(wire.DestService, group, routeKey, wire.ResponseNone, wire.FlagEOF, body)
	if err != nil {
		return err
	}
	ctx, cancel := c.withDefaultTimeout(parent, DefaultNoResponseTimeout)
	defer cancel()
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return fmt.Errorf("open no-response stream: %w", err)
	}
	return SendNoResponseOnStream(ctx, stream, request)
}

// Ping 向网关发送一帧 ControlPing（0x02）控制帧并等待网关回显 ControlPong（0x03），用于应用层探活与 RTT 测量。
func (c *Client) Ping(ctx context.Context, payload []byte) ([]byte, error) {
	request, err := wire.NewOpen(wire.DestGateway, 0, wire.ControlPing, wire.ResponseRequired, wire.FlagEOF, payload)
	if err != nil {
		return nil, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return nil, err
	}
	if response.Header.DestKind == wire.DestGateway && response.Header.RouteKey == wire.ControlGatewayError {
		return nil, &GatewayError{Reason: string(response.Body)}
	}
	if response.Header.DestKind != wire.DestGateway || response.Header.RouteKey != wire.ControlPong {
		return nil, errors.New("gateway returned an invalid pong frame")
	}
	return response.Body, nil
}

// Exchange 在新打开的双向 QUIC 流上发送单帧 request，并读取对端返回的单帧（要求携带 FlagEOF）原始协议帧。
// 适合发送自定义控制帧或需要直接检查响应 wire.Header 的底层调用。
func (c *Client) Exchange(parent context.Context, request *wire.Frame) (*wire.Frame, error) {
	ctx, cancel := c.withDefaultTimeout(parent, DefaultExchangeTimeout)
	defer cancel()
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("open QUIC stream: %w", err)
	}
	return ExchangeOnStream(ctx, stream, request)
}

// Status 返回当前连接状态、协商协议、网络四元组以及网关准入身份的线程安全快照。
func (c *Client) Status() Status {
	c.mu.RLock()
	closedErr := c.closedErr
	destID := c.destID
	ttl := c.ttl
	c.mu.RUnlock()

	status := Status{
		Target:       c.target,
		ServerName:   c.serverName,
		ConnectedAt:  c.connectedAt,
		DestID:       destID,
		AdmissionTTL: ttl,
	}
	select {
	case <-c.conn.Context().Done():
		if closedErr == "" {
			closedErr = fmt.Sprint(context.Cause(c.conn.Context()))
		}
		status.ConnectionClosedBy = closedErr
		return status
	default:
		state := c.conn.ConnectionState()
		status.Connected = true
		status.ALPN = state.TLS.NegotiatedProtocol
		status.LocalAddress = c.conn.LocalAddr().String()
		status.RemoteAddress = c.conn.RemoteAddr().String()
		status.ConnectionClosedBy = closedErr
		return status
	}
}

// Close 使用应用错误码 0 和可读原因 reason 立即优雅关闭底层 QUIC 连接，并唤醒所有阻塞在流或 Closed() 上的调用。
// 多次调用是幂等安全的。
func (c *Client) Close(reason string) {
	_ = c.conn.CloseWithError(0, reason)
	c.mu.Lock()
	c.closedErr = reason
	c.mu.Unlock()
}

// Closed 返回一个只读 channel，当底层 QUIC 连接因本地调用 Close、空闲超时或对端断开而终止时立即关闭。
func (c *Client) Closed() <-chan struct{} {
	return c.conn.Context().Done()
}

func (c *Client) withDefaultTimeout(parent context.Context, fallback time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := parent.Deadline(); ok {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, fallback)
}

func (c *Client) acceptPushes() {
	for {
		stream, err := c.conn.AcceptStream(c.conn.Context())
		if err != nil {
			c.mu.Lock()
			if c.closedErr == "" {
				c.closedErr = fmt.Sprint(context.Cause(c.conn.Context()))
			}
			c.mu.Unlock()
			return
		}
		go c.readPushStream(stream)
	}
}

func (c *Client) readPushStream(stream *quic.Stream) {
	defer stream.Close()
	push, err := ReadPeerPush(stream)
	if err != nil {
		if !errors.Is(err, io.EOF) && c.onError != nil {
			c.onError(fmt.Errorf("read .peer push stream: %w", err))
		}
		return
	}
	c.onPush(push)
}

// ReadPeerPush 从网关主动发起的服务端流 r 中读取并校验一条单帧 .peer（DestPeer + FlagEOF）推送消息。
//
// 注意：lyune/2 规定网关发起的双向推送流反向半边仅允许客户端以空 FIN 收尾，禁止回写任何应用层字节；
// 若调用方自行通过 Conn().AcceptStream 接管推送流，应在调用本函数后直接调用 stream.Close()。
func ReadPeerPush(r io.Reader) (Push, error) {
	frame, err := wire.ReadFrame(r)
	if err != nil {
		return Push{}, err
	}
	if frame.Header.Type != wire.FrameOpen || frame.Header.DestKind != wire.DestPeer || !frame.Header.Flags.IsEOF() {
		return Push{}, errors.New("expected one-shot .peer OPEN push frame")
	}
	targets, payload, err := wire.ParseTargetList(frame.Body)
	if err != nil {
		return Push{}, fmt.Errorf("parse .peer target list: %w", err)
	}
	return Push{
		ReceivedAt: time.Now().UTC(),
		Targets:    targets,
		Payload:    append([]byte(nil), payload...),
	}, nil
}
