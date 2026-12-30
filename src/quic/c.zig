//! picoquic C 绑定
//!
//! 这个文件导入 picoquic 的 C 头文件，并提供类型别名。

pub const c = @cImport({
    @cInclude("picoquic.h"); // 核心 API（连接、stream 等）
    @cInclude("picoquic_utils.h"); // 工具函数
    // 拥塞控制算法
    @cInclude("picoquic_newreno.h");
    @cInclude("picoquic_cubic.h");
    @cInclude("picoquic_bbr.h");
    @cInclude("picoquic_fastcc.h");
});

// =============================================================================
// 类型别名
// =============================================================================

/// QUIC 上下文（服务端或客户端实例）
///
/// picoquic 的顶层上下文指针。一个 Server 或 Client 对应一个 picoquic_quic_t
pub const QuicCtx = *c.picoquic_quic_t;

/// QUIC 连接
///
/// 单个 QUIC 连接的指针，一个上下文可以有多个连接
pub const QuicCnx = *c.picoquic_cnx_t;

/// 连接 ID，
/// 包含 ID 字节和长度。这是值类型，不是指针。
pub const ConnectionId = c.picoquic_connection_id_t;

// =============================================================================
// 回调事件类型
// =============================================================================

/// 回调事件类型
///
/// 把 C 的宏常量转换为 Zig 枚举。enum(c_int) 指定底层类型为 C 的 int。
pub const CallbackEvent = enum(c_int) {
    /// 收到 stream 数据，但还没结束（没有 FIN）。
    stream_data = c.picoquic_callback_stream_data,
    /// stream 结束，收到 FIN 标志，表示对端结束了这个 stream 的发送
    stream_fin = c.picoquic_callback_stream_fin,
    /// 准备发送数据。picoquic 请求应用层提供要发送的数据（用于流控）。
    prepare_to_send = c.picoquic_callback_prepare_to_send,
    /// 连接关闭。连接正常关闭。
    close = c.picoquic_callback_close,
    /// 对端发送了 STOP_SENDING 帧，请求停止发送数据。
    stop_sending = c.picoquic_callback_stop_sending,
    /// stream 重置，对端发送了 RESET_STREAM 帧，中止了这个 stream
    stream_reset = c.picoquic_callback_stream_reset,
    /// 无状态重置。收到无状态重置包，连接被强制终止。
    stateless_reset = c.picoquic_callback_stateless_reset,
    /// 应用层关闭。应用层主动关闭连接。
    application_close = c.picoquic_callback_application_close,
    /// TLS 握手即将完成，但还没完全就绪。
    almost_ready = c.picoquic_callback_almost_ready,
    /// 连接就绪。连接完全建立，可以开始收发应用数据。这是发送数据的最佳时机。
    ready = c.picoquic_callback_ready,
    /// 收到一个 QUIC DATAGRAM（RFC 9221）。负载就是回调带来的那一段字节，
    /// 不会跨回调被切开——datagram 本身就是完整单元（设计文档 §6）。
    datagram = c.picoquic_callback_datagram,
    /// datagram 已被对端确认。
    ///
    /// 映射它只是为了让 `else => {}` 不再吞掉一类可识别的事件；本网关不消费这三个
    /// 事件——不可靠通路的语义就是"发出去就不管了"，为它记账等于把 QUIC 已经
    /// 明确放弃的可靠性又请回来一半。
    datagram_acked = c.picoquic_callback_datagram_acked,
    /// datagram 被判丢失。
    datagram_lost = c.picoquic_callback_datagram_lost,
    /// datagram 被误判丢失（其实到了）。
    datagram_spurious = c.picoquic_callback_datagram_spurious,
    /// 其他事件（用于未知事件），Zig 非穷尽枚举语法，允许接收未定义的值而不报错。
    /// 这样即使 picoquic 新增事件类型，代码也不会崩溃。
    _,
};

// =============================================================================
// 常量
// =============================================================================

/// 重置密钥的大小（用于生成无状态重置包）
pub const RESET_SECRET_SIZE = c.PICOQUIC_RESET_SECRET_SIZE;

/// 最大包大小。1350 字节是考虑 Ipv6 + UDP 头部后的安全 MTU 值。
pub const MAX_PACKET_SIZE = 1350; // 典型 MTU 安全值

/// 空连接 ID（运行时获取）
pub fn nullConnectionId() ConnectionId {
    // 返回一个空的 Connection ID。这是函数而不是常量，
    // 因为 picoquic_null_connection_id 在编译期无法求值（它是 C 的全局变量）。
    return c.picoquic_null_connection_id;
}

// =============================================================================
// 辅助函数
// =============================================================================

extern fn lyune_init_tls_providers() c_int;

/// The pinned picoquic provider table must be fully populated before any
/// concurrent picoquic_create calls. This runs once per linked library.
pub fn initTlsProviders() error{CreateFailed}!void {
    if (lyune_init_tls_providers() != 0) return error.CreateFailed;
}

/// Apply to outbound contexts only. An mTLS credential must not implicitly
/// turn a client socket into a listener. Missing roots must not silently
/// downgrade an explicitly verified connection.
pub fn configureClient(ctx: QuicCtx, verify_cert: bool) void {
    c.picoquic_enforce_client_only(ctx, 1);
    if (verify_cert) c.picoquic_set_client_cert_verification_policy(ctx, 1);
}

/// Unlike picoquic_create_client_cnx, the split create/start API used for
/// placement hints leaves the caller responsible for a failed start.
pub fn startClient(cnx: QuicCnx) error{ConnectFailed}!void {
    if (c.picoquic_start_client_cnx(cnx) != 0) {
        c.picoquic_delete_cnx(cnx);
        return error.ConnectFailed;
    }
}

/// 获取当前时间（微秒）
///
/// 获取 picoquic 使用的时间戳（微秒级），用于协议计时。
pub fn currentTime() u64 {
    return c.picoquic_current_time();
}
