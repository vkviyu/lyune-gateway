//! 检查通道绑定权限，沿已绑定的通道投递临时消息。

const std = @import("std");

const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const client_session = @import("../../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const fanout = @import("../delivery/fanout.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;

/// 绑定时已校验组成员关系。逐包只核对准入有效期并查通道表，防止维护扫描前
/// 沿用过期绑定。无效数据报只计数和丢弃，避免高频日志或影响同连接的可靠流。
pub fn handleEphemeral(self: *DataPlane, session: ?SessionHandle, data: []const u8) void {
    const stats = &self.datagrams;
    stats.received +%= 1;
    const handle = session orelse return stats.drop();
    const ctx = self.conn_manager.getByHandle(handle) orelse return stats.drop();
    const now = self.nowUs();
    if (!ctx.canUseBindings(now)) return stats.drop();
    const parsed = protocol.datagram.decode(data) catch return stats.drop();
    if (parsed.payload.len > stats.limit) return stats.drop();
    const group_id = ctx.channelGroup(parsed.channel) orelse return stats.drop();
    fanout.fanOutUnreliable(self, ctx, group_id, parsed.payload, now);
}

/// 一次绑定请求的判定结果。
///
/// 把"决定"与"回执"分开是为了让判定可测：回执要往一条真实的 QUIC 连接上写，而绑定
/// **授权**这件事恰恰是最需要用例钉住的部分（放开它就是一次越权）。
pub const BindOutcome = enum {
    bound,
    malformed,
    not_admitted,
    not_a_member,
};

/// 只允许绑定后端通过 `join_group` 授予的组（协议 §6.1）。成功时原样回显，
/// 失败时返回 `gateway_error`，原有绑定保持不变。
pub fn bindChannel(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) void {
    switch (resolveBind(self, ctx, parsed)) {
        .bound => self.replyControl(ctx.session_handle, stream_id, .bind_channel, parsed.body),
        .malformed => {
            std.log.warn("[CHAN] malformed channel binding on stream {}", .{stream_id});
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "malformed channel binding");
        },
        .not_admitted => self.replyControl(ctx.session_handle, stream_id, .gateway_error, "authentication required"),
        .not_a_member => {
            std.log.warn("[CHAN] bind refused, not a member: realm={} stream={}", .{ ctx.realm, stream_id });
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "not a member of that group");
        },
    }
}

/// 判定并（在通过时）落实一次绑定。
pub fn resolveBind(self: *DataPlane, ctx: *ConnectionContext, parsed: codec.Frame) BindOutcome {
    // 门禁与 `.service` 交换同一道：未认证的连接不该拿到任何投递能力。
    if (!ctx.canUseBindings(self.nowUs())) return .not_admitted;

    const binding = protocol.body.ChannelBinding.decode(parsed.body) catch return .malformed;
    if (!self.conn_manager.isGroupMember(ctx.session_handle, binding.group_id)) return .not_a_member;

    ctx.bindChannel(binding.channel, binding.group_id);
    return .bound;
}

/// `unbind_channel`：解除一个通道的绑定。
///
/// 不校验成员关系，也不校验这个通道当初绑过什么：解绑只会收窄能力，任何时候都安全。
pub fn unbindChannel(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) void {
    const channel = protocol.body.decodeChannel(parsed.body) catch |err| {
        std.log.warn("[CHAN] malformed unbind on stream {}: {}", .{ stream_id, err });
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "malformed channel number");
        return;
    };
    ctx.unbindChannel(channel);
    self.replyControl(ctx.session_handle, stream_id, .unbind_channel, parsed.body);
}
