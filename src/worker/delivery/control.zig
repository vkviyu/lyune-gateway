//! Backend-only controls and their local handoff handlers.
const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const RealmId = foundation.realm.RealmId;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const body = protocol.body;
const frame = protocol.frame;
const backend = @import("../../backend/mod.zig");
const BackendTransport = backend.BackendTransport;
const connection = @import("../connection.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;
const lifecycle = @import("../lifecycle.zig");
const RouteSet = @import("routes.zig").RouteSet;
const TokenReportBuilder = @import("report.zig").TokenReportBuilder;

/// The only backend commands that can be shared between Workers. The
/// command borrows the frame and is never forwarded to another node.
const Command = struct {
    ctrl: frame.ControlType,
    targets: body.TokenList,
    group_id: u64 = 0,

    fn decode(parsed: codec.Frame) !Command {
        const ctrl = parsed.header.controlType() orelse return error.UnknownControl;
        switch (ctrl) {
            .kick_off => return .{ .ctrl = ctrl, .targets = try body.TokenList.decodeExact(parsed.body) },
            .join_group, .leave_group => {
                const binding = try body.GroupBinding.decode(parsed.body);
                return .{ .ctrl = ctrl, .targets = binding.members, .group_id = binding.group_id };
            },
            else => return error.UnsupportedControl,
        }
    }

    fn apply(self: Command, plane: *DataPlane, realm: RealmId, token: connection.ConnToken) bool {
        // byToken checks the node, Worker, slot and generation. The origin
        // realm still comes from the registered route, never from the token.
        const ctx = plane.conn_manager.byToken(token) orelse return false;
        if (ctx.realm != realm) {
            std.log.warn("[CTRL] refused {s} from realm={} for realm={}", .{ @tagName(self.ctrl), realm, ctx.realm });
            return false;
        }
        switch (self.ctrl) {
            .kick_off => kick(plane, ctx),
            .join_group => plane.conn_manager.joinGroup(ctx.session_handle, self.group_id) catch |err| {
                std.log.warn("[GROUP] join refused: group={} err={}", .{ self.group_id, err });
                return false;
            },
            .leave_group => plane.conn_manager.leaveGroup(ctx.session_handle, self.group_id),
            else => unreachable,
        }
        return true;
    }
};

/// A handoff terminates here. Only the originating Worker owns the report.
pub fn applyHandoff(self: *DataPlane, realm: RealmId, parsed: codec.Frame) void {
    const cmd = Command.decode(parsed) catch |err| {
        std.log.warn("[ROUTE] invalid handed-off control: {}", .{err});
        return;
    };
    for (0..cmd.targets.count) |i| {
        _ = cmd.apply(self, realm, connection.ConnToken.decode(cmd.targets.get(i)));
    }
}

pub fn dispatch(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    backend_stream: backend.transport.StreamHandle,
    parsed: codec.Frame,
) bool {
    const cmd = Command.decode(parsed) catch |err| {
        std.log.warn("[CTRL] invalid backend control: backend_stream={} error={}", .{ backend_stream, err });
        return false;
    };
    const sent = handoffControls(self, realm, cmd.targets, parsed.bytes);
    const want_report = parsed.header.flags.report;
    var report = TokenReportBuilder{ .buf = self.egress.report_buf };
    var applied: usize = 0;
    var handed_off: usize = 0;
    const view = self.placement.view;
    for (0..cmd.targets.count) |i| {
        const raw = cmd.targets.get(i);
        const token = connection.ConnToken.decode(raw);
        if (token.node_id == view.self.node_id and token.worker_id == view.self.worker_id) {
            if (cmd.apply(self, realm, token)) {
                applied += 1;
                continue;
            }
        } else if (sent.contains(view, .{ .node_id = token.node_id, .worker_id = token.worker_id })) {
            handed_off += 1;
            continue;
        }
        if (want_report) report.add(raw);
    }

    const missed = cmd.targets.count - applied - handed_off;
    if (cmd.ctrl == .kick_off) {
        std.log.info("[KICK] backend_stream={} realm={} targets={} accepted={} workers={} missed={}", .{
            backend_stream, realm, cmd.targets.count, applied + handed_off, sent.count(), missed,
        });
        if (want_report) report.send(transport, backend_stream);
    } else {
        std.log.info("[GROUP] backend_stream={} realm={} ctrl=0x{x} group={} members={} applied={} handed_off={} missed={}", .{
            backend_stream, realm, @intFromEnum(cmd.ctrl), cmd.group_id, cmd.targets.count, applied, handed_off, missed,
        });
    }
    return true;
}

fn handoffControls(self: *DataPlane, realm: RealmId, list: body.TokenList, bytes: []const u8) RouteSet {
    const view = self.placement.view;
    var routes = RouteSet{};
    for (0..list.count) |i| {
        const token = connection.ConnToken.decode(list.get(i));
        if (token.node_id != view.self.node_id or token.worker_id == view.self.worker_id) continue;
        if (token.worker_id < view.worker_count) routes.workers.set(token.worker_id);
    }
    return routes.send(self, realm, bytes, null);
}

fn kick(self: *DataPlane, ctx: *connection.ConnectionContext) void {
    // 顺序是有意的：**先吊销，再通知，最后关闭。**
    //
    // 吊销是本地状态改动，一定生效；写帧和关连接都可能失败或在竞态里丢掉。这样即使
    // 通知没送到、连接一时还没断，它也已经什么都做不了了——数据帧过不了准入门禁
    // （§10.2），也不再可被 `.peer` 寻址。
    lifecycle.revokeAdmission(self, ctx, .kicked);

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    if (encoder.encodeControlFrame(.kick_off, "kicked")) |notice| {
        _ = ctx.transport.open(notice, true) catch |err| {
            err_handler.reportError(.session, "Failed to notify a kicked client", err);
        };
    } else |err| {
        err_handler.reportError(.session, "Failed to encode kick_off", err);
    }

    // 带错误码关闭：上面那个通知帧可能在关闭竞态里送不到，而错误码一定随
    // CONNECTION_CLOSE 到达，客户端靠它区分"该重新认证"和"网关下线了"。
    ctx.transport.close(@intFromEnum(frame.AppError.kicked));
}
