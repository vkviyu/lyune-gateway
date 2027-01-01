//! Shared destination selection and redirect delivery for successful auth,
//! placement changes and graceful draining.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../protocol/mod.zig");
const ConnectionContext = @import("connection.zig").ConnectionContext;
const DataPlane = @import("data_plane.zig").DataPlane;

const AuthResponse = struct { stream_id: u64, bytes: []const u8 };

/// 认证成功和漂移巡检共用此入口。先确认目标地址可拨，再写认证结果和重定向帧。
/// 目标地址暂不可用时留在本节点，避免客户端因失效地址反复重连。
pub fn toHome(
    self: *DataPlane,
    ctx: *ConnectionContext,
    dest_id: u64,
    pre: ?AuthResponse,
) bool {
    if (dest_id == 0) return false;
    const home = self.placement.view.redirectTarget(ctx.realm, dest_id) orelse return false;
    return sendRedirect(self, ctx, dest_id, home, pre, .rehome);
}

/// Only hint during drain. The client decides when to switch connections and
/// keeps the original connection for in-progress exchanges until the deadline.
pub fn hintDrain(self: *DataPlane, ctx: *ConnectionContext, candidates: []const u16) void {
    if (ctx.dest_id == 0) return;
    const placement = foundation.placement;
    const hashed = placement.key(ctx.realm, ctx.dest_id);
    const target = placement.homeNode(hashed, candidates) orelse return;
    if (target == self.placement.view.self.node_id) return;
    _ = sendRedirect(self, ctx, ctx.dest_id, .{
        .node_id = target,
        .worker_id = placement.homeWorker(hashed, self.placement.view.worker_count),
    }, null, .drain);
}

fn sendRedirect(self: *DataPlane, ctx: *ConnectionContext, dest_id: u64, home: foundation.placement.Location, pre: ?AuthResponse, mode: enum { rehome, drain }) bool {
    const view = self.coordinator.membershipView() orelse return false;
    const member = view.lookup(home.node_id) orelse return false;
    if (!member.isForwardable() or (mode == .drain and member.status != .alive)) return false;
    var body_buf: [128]u8 = undefined;
    const body = self.redirect_ports.encode(ctx.transport.kind(), home, member.address, &body_buf) orelse {
        std.log.warn("[PLACE] cannot redirect dest_id={} to node {}: no dialable address", .{ dest_id, home.node_id });
        return false;
    };
    var frame_buf: [256]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&frame_buf);
    const redirect = encoder.encodeControlFrame(.redirect, body) catch |err| {
        err_handler.reportError(.session, "Failed to encode redirect frame", err);
        return false;
    };
    if (pre) |first| ctx.finishResponse(first.stream_id, first.bytes);
    _ = ctx.transport.open(redirect, true) catch |err| {
        err_handler.reportError(.session, "Failed to send redirect", err);
        if (mode == .drain) return false;
    };
    std.log.info("[PLACE] redirecting dest_id={} realm={} to node {} worker {} via {s}", .{
        dest_id, ctx.realm, home.node_id, home.worker_id, @tagName(ctx.transport.kind()),
    });

    // 带错误码关闭：重定向帧可能在关闭竞态里送不到，而错误码一定随 CONNECTION_CLOSE
    // 到达。客户端靠它区分"换地址重连，凭据还有效"和"该重新认证"。
    if (mode == .rehome) ctx.transport.close(@intFromEnum(protocol.frame.AppError.redirected));
    return true;
}
