//! QUIC 连接封装
//!
//! 封装单个 QUIC 连接的操作。

const std = @import("std");
const quic_c = @import("c.zig");

extern fn lyune_stream_has_room(cnx: quic_c.QuicCnx, id: u64, bytes: usize, records: usize) c_int;
extern fn lyune_stream_send_open(cnx: quic_c.QuicCnx, id: u64) c_int;
const Credit = enum(c_int) { unchanged = 0, paused = 1, extended = 2 };
extern fn lyune_stream_credit(cnx: quic_c.QuicCnx, id: u64, paused: c_int) Credit;

pub const Connection = struct {
    /// inner 存储 picoquic 的 C 连接指针（picoquic_cnx_t*）。这是对 C 结构体的包装
    inner: quic_c.QuicCnx,

    /// 工厂方法：把 C 指针包装成 Zig 的 Connection 结构
    pub fn fromRaw(cnx: quic_c.QuicCnx) Connection {
        return .{ .inner = cnx };
    }

    /// 只在完整握手之后发送应用数据。
    pub fn isConnected(self: *const Connection) bool {
        return quic_c.c.picoquic_get_cnx_state(self.inner) == quic_c.c.picoquic_state_ready;
    }

    /// 获取本地连接 ID
    pub fn getLocalConnectionId(self: *const Connection) quic_c.ConnectionId {
        return quic_c.c.picoquic_get_local_cnxid(self.inner);
    }

    pub fn getRemoteConnectionId(self: *const Connection) quic_c.ConnectionId {
        return quic_c.c.picoquic_get_remote_cnxid(self.inner);
    }

    /// 握手后由 picoquic 按双方协商的空闲超时安排保活。
    pub fn setKeepAlive(self: Connection, enabled: bool) void {
        if (enabled) quic_c.c.picoquic_enable_keep_alive(self.inner, 0) else quic_c.c.picoquic_disable_keep_alive(self.inner);
    }

    pub fn congested(self: Connection, id: u64, paused: bool) bool {
        const limit: usize = if (paused) 128 else 256;
        return lyune_stream_has_room(self.inner, id, limit * 1024, limit) == 0;
    }

    /// 远端 FIN / RESET 可能先于应用 OPEN 到达，也可能晚于本端回报或 STOP。
    /// 只有仍可写的半边需要收尾。返回 true 时端点有新的发送工作。
    pub fn finishSendIfOpen(self: *Connection, id: u64, end: enum { fin, reset }) bool {
        if (lyune_stream_send_open(self.inner, id) == 0) return false;
        switch (end) {
            .fin => self.streamWrite(id, &.{}, true) catch self.closeStream(id),
            .reset => self.closeStream(id),
        }
        return true;
    }

    pub fn updateCredit(self: Connection, id: u64, paused: bool) Credit {
        return lyune_stream_credit(self.inner, id, @intFromBool(paused));
    }

    /// Bound data already in flight when credit stops, including tiny chunks.
    /// Empty FIN must still be able to close the sending half.
    pub fn writeBounded(self: *Connection, id: u64, data: []const u8, fin: bool) Error!void {
        const max_bytes = 2 * 1024 * 1024;
        if (data.len > max_bytes or (data.len != 0 and lyune_stream_has_room(self.inner, id, max_bytes - data.len, 2047) == 0))
            return error.StreamBackpressure;
        return self.streamWrite(id, data, fin);
    }

    /// 向 stream 写入数据
    pub fn streamWrite(
        self: *Connection,
        stream_id: u64,
        data: []const u8,
        is_fin: bool,
    ) Error!void {
        const rc = quic_c.c.picoquic_add_to_stream(
            self.inner,
            stream_id,
            data.ptr,
            data.len,
            if (is_fin) 1 else 0, // bool 转 C int
        );
        if (rc != 0) {
            return Error.StreamWriteFailed;
        }
    }

    /// 发送一个 QUIC DATAGRAM（RFC 9221，设计文档 §6）。
    ///
    /// **不排队重传、不分片。** 一个 datagram 必须整体装进一个 QUIC 包，超过对端
    /// 通告的 `max_datagram_frame_size` 时 picoquic 直接返回错误——这是正确行为，
    /// 上层应当把它当成"这一包发不出去"并丢弃，而不是尝试切开：切开就需要分片 id、
    /// 乱序重组、超时回收，等于在不可靠通路上重新实现一遍流。
    ///
    /// 对端没有通告 `max_datagram_frame_size`（不支持或没开）时同样返回错误。
    pub fn sendDatagram(self: *Connection, data: []const u8) Error!void {
        const rc = quic_c.c.picoquic_queue_datagram_frame(self.inner, data.len, data.ptr);
        if (rc != 0) return Error.DatagramSendFailed;
    }

    /// 关闭 stream
    ///
    /// 发送 RESET_STREAM 帧关闭 stream
    pub fn closeStream(self: *Connection, stream_id: u64) void {
        _ = quic_c.c.picoquic_reset_stream(self.inner, stream_id, 0);
    }

    /// 废弃一条双向 stream，但保留承载它的 QUIC 连接。
    ///
    /// RESET_STREAM 只终止本端的发送方向；STOP_SENDING 才会要求对端停止响应。
    /// picoquic_discard_stream 同时完成两者并清除该 stream 的应用上下文，适合
    /// request deadline、主动取消等不应扩大到整条复用连接的场景。
    pub fn discardStream(self: *Connection, stream_id: u64) void {
        _ = quic_c.c.picoquic_discard_stream(self.inner, stream_id, 0);
    }

    /// 关闭连接（正常关闭，application error code = 0）
    pub fn close(self: *Connection) void {
        self.closeWithError(0);
    }

    /// 带应用层错误码关闭连接。
    ///
    /// 协议违规必须带上错误码，否则客户端只看到一次普通关闭，无法区分
    /// "网关正常下线"和"我发出的字节被判违规"——后者需要修客户端，
    /// 前者只需要重连。错误码取值见 protocol.frame.AppError。
    pub fn closeWithError(self: *Connection, app_error_code: u64) void {
        _ = quic_c.c.picoquic_close(self.inner, @intCast(app_error_code));
    }

    /// 握手就绪后读取客户端提供的 SNI，按配置选择 realm。用户身份由该 realm 的认证策略确定。
    /// 切片由 picotls 持有，生命周期跟随连接。
    pub fn getServerName(self: *const Connection) ?[]const u8 {
        const raw = quic_c.c.picoquic_tls_get_sni(self.inner) orelse return null;
        return std.mem.span(raw);
    }

    pub const Error = error{
        StreamWriteFailed,
        StreamBackpressure,
        DatagramSendFailed,
    };
};
