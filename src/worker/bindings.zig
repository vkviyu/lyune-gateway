//! Convert driver callbacks to generation-checked session events. Only the
//! dedicated mTLS listener can register a peer. All client transports share admission.
const std = @import("std");
const client_session = @import("../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const TransportSession = client_session.TransportSession;
const protocol = @import("../protocol/mod.zig");
const quic = @import("../quic/mod.zig");
const QUICConnection = quic.connection.Connection;
const QUICCallbackEvent = quic.c.CallbackEvent;
const DataPlane = @import("data_plane.zig").DataPlane;
const ingress = @import("ingress.zig");
const lifecycle = @import("lifecycle.zig");
const responses = @import("responses.zig");
const egress = @import("egress.zig");

pub fn handler(plane: *DataPlane) client_session.Handler {
    return .{ .ptr = plane, .vtable = &session_handler_vtable };
}

const session_handler_vtable: client_session.Handler.VTable = .{
    .accept = acceptTransportSession,
    .stream_data = handleSessionData,
    .control = handleSessionControl,
    .ephemeral = handleSessionEphemeral,
    .closed = handleSessionClose,
    .now_us = sessionNow,
};

fn fromHandler(ptr: *anyopaque) *DataPlane {
    return @ptrCast(@alignCast(ptr));
}

fn acceptTransportSession(ptr: *anyopaque, transport_session: TransportSession, server_name: ?[]const u8) anyerror!SessionHandle {
    return fromHandler(ptr).acceptClientSession(transport_session, server_name);
}

fn handleSessionData(ptr: *anyopaque, handle: SessionHandle, stream_id: u64, bytes: []const u8, fin: bool) void {
    ingress.handleSessionData(fromHandler(ptr), handle, stream_id, bytes, fin);
}

fn handleSessionControl(ptr: *anyopaque, handle: SessionHandle, stream_id: u64, event: client_session.StreamControl) void {
    ingress.handleSessionControl(fromHandler(ptr), handle, stream_id, event);
}

fn handleSessionEphemeral(ptr: *anyopaque, handle: SessionHandle, bytes: []const u8) void {
    ingress.handleEphemeral(fromHandler(ptr), handle, bytes);
}

fn handleSessionClose(ptr: *anyopaque, handle: SessionHandle) void {
    const self = fromHandler(ptr);
    closeClientSession(self, handle, .transport_closed);
    std.log.info("[CONN] client session closed: worker={} slot={} generation={}", .{
        self.worker_id,
        handle.slot,
        handle.generation,
    });
}

fn sessionNow(ptr: *anyopaque) u64 {
    return fromHandler(ptr).nowUs();
}

fn fromRaw(ud: ?*anyopaque) *DataPlane {
    return fromHandler(ud.?);
}

/// 新连接建立（握手完成）。
///
/// drain 期间直接关掉：让客户端立刻去重连别的节点，比把新连接挂在一个正在
/// 退出的进程上更好——后者会一直等到空闲超时才被动断开。
///
/// realm 在这里定死。SNI 是**握手完成后**才可读的，而它由证书链背书，因此这是
/// 唯一可信的隔离域来源——帧里的任何字段都是客户端自称的（设计文档 §12.3）。
/// 解析不出 realm 就关连接：多 realm 部署下一个拼错的域名不该静默落进别人的
/// 命名空间。
///
/// 注册进 conn_manager 后，业务状态就以 conn.inner 这个稳定的 C 句柄为键，
/// 因为回调传进来的 conn 包装只在本次调用期内有效。
pub fn handleNewConnection(ud: ?*anyopaque, conn: *QUICConnection) void {
    const self = fromRaw(ud);
    _ = self.acceptClientSession(quic.session.init(conn.inner), conn.getServerName()) catch |err| {
        // 没有上下文，这条连接的所有流数据都会被静默丢弃，不如立刻关掉：
        // 让客户端去连别的节点，而不是挂在这里等空闲超时。
        std.log.warn("[CONN] refusing connection: {s}", .{@errorName(err)});
        conn.close();
        return;
    };
}

/// 集群监听器上的新连接：对端已经在 TLS 层证明了自己是网关节点。
///
/// 这个回调**没有 realm 解析**，而且这不是遗漏：集群监听器的 SNI 不代表任何 realm，
/// 对等节点的每一帧自带 realm（`FrameHeader.realmHint()`）。
///
/// 它也**没有身份校验代码**，同样不是遗漏：能走到这里就意味着 mTLS 握手已经完成，
/// 而这个端口要求由私有集群 CA 签发的客户端证书（`require_client_auth`）。
/// "握手成功"与"对端是网关节点"因此是同一件事，不需要 nonce、HMAC、防重放窗口
/// 或时钟同步（设计文档 §8.5）。
///
/// drain 期间同样拒绝：本节点正在退出，接进来的投递没有意义。
pub fn handlePeerConnection(ud: ?*anyopaque, conn: *QUICConnection) void {
    const self = fromRaw(ud);
    if (!self.coordinator.acceptsNewConnections()) {
        conn.close();
        return;
    }

    _ = self.conn_manager.addPeerNode(quic.session.init(conn.inner)) catch |err| {
        std.log.warn("[CLUSTER] refusing peer link: {s}", .{@errorName(err)});
        conn.close();
        return;
    };
    const cid = conn.getLocalConnectionId();
    std.log.info("[CLUSTER] peer link established: {x}", .{cid.id[0..cid.id_len]});
}

/// 连接关闭
pub fn handleConnectionClose(ud: ?*anyopaque, conn: *QUICConnection, event: QUICCallbackEvent) void {
    const self = fromRaw(ud);
    const handle = self.conn_manager.handleForCallback(@intFromPtr(conn.inner)) orelse return;
    const ctx = self.conn_manager.getByHandle(handle).?;
    const reason = ctx.offline_reason orelse switch (event) {
        .application_close => protocol.body.SessionLifecycle.Reason.application_closed,
        .stateless_reset => .stateless_reset,
        else => .transport_closed,
    };
    // picoquic 按值返回 connection id；必须让结构体副本活到格式化结束，不能从
    // 一个辅助函数返回指向其局部副本的切片（那会在关闭日志里打印栈垃圾）。
    const cid = conn.getLocalConnectionId();
    closeClientSession(self, handle, reason);
    std.log.info("[CONN] closed: {x}, reason: {s}", .{ cid.id[0..cid.id_len], @tagName(event) });
}

pub fn handleStreamData(ud: ?*anyopaque, conn: *QUICConnection, stream_id: u64, data: []const u8, is_fin: bool) void {
    const self = fromRaw(ud);
    const handle = self.conn_manager.handleForCallback(@intFromPtr(conn.inner)) orelse return;
    ingress.handleSessionData(self, handle, stream_id, data, is_fin);
}

pub fn handleStreamControl(
    ud: ?*anyopaque,
    conn: *QUICConnection,
    stream_id: u64,
    event: quic.c.CallbackEvent,
) void {
    const self = fromRaw(ud);
    const handle = self.conn_manager.handleForCallback(@intFromPtr(conn.inner)) orelse return;

    switch (event) {
        .stream_reset => ingress.handleSessionControl(self, handle, stream_id, .reset),
        .stop_sending => ingress.handleSessionControl(self, handle, stream_id, .stop),
        else => unreachable,
    }
}

pub fn handleDatagram(ud: ?*anyopaque, conn: *QUICConnection, data: []const u8) void {
    const self = fromRaw(ud);
    const handle = self.conn_manager.handleForCallback(@intFromPtr(conn.inner)) orelse {
        self.datagrams_in +%= 1;
        self.datagrams_dropped +%= 1;
        return;
    };
    ingress.handleEphemeral(self, handle, data);
}

/// Finish business cleanup before the binding frees its transport resources.
fn closeClientSession(self: *DataPlane, handle: SessionHandle, reason: protocol.body.SessionLifecycle.Reason) void {
    const ctx = self.conn_manager.getByHandle(handle) orelse return;
    lifecycle.publishOffline(self, ctx, ctx.offline_reason orelse reason);
    responses.cancelSession(self, handle);
    var inputs = ctx.inbound_exchanges.valueIterator();
    while (inputs.next()) |entry| {
        if (entry.push_session != 0) egress.abortSessionById(self, entry.push_session);
    }
    self.conn_manager.removeSession(handle);
}
