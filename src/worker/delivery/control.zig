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

/// 这个 `conn_token` 指向的连接是否就在本 Worker 上。
fn isLocal(self: *DataPlane, token: connection.ConnToken) bool {
    return token.node_id == self.placement.view.self.node_id and
        token.worker_id == self.placement.view.self.worker_id;
}

/// 解出一个 conn_token 列表；畸形则记日志返回 null。
fn decodeTokens(payload: []const u8) ?body.TokenList {
    return body.TokenList.decode(payload) catch |err| {
        std.log.warn("[ROUTE] malformed conn_token list: {}", .{err});
        return null;
    };
}

/// A handoff is terminal. The token list includes other workers, which already
/// received their own copy. Never route again or send a second backend report.
pub fn applyHandoff(self: *DataPlane, realm: RealmId, parsed: codec.Frame) void {
    const ctrl = parsed.header.controlType() orelse return;
    switch (ctrl) {
        .kick_off => {
            const list = decodeTokens(parsed.body) orelse return;
            for (0..list.count) |i| {
                const token = connection.ConnToken.decode(list.get(i));
                if (isLocal(self, token)) _ = kickOne(self, realm, token);
            }
        },
        .join_group, .leave_group => applyGroupBinding(self, realm, ctrl, parsed.body),
        else => std.log.warn("[ROUTE] control type 0x{x} is not routable", .{@intFromEnum(ctrl)}),
    }
}

/// 后端控制交换（§7.2）与客户端共用编码。这里只允许下方列出的连接管理动作，
/// 客户端可发起的操作和应答模式由 ControlType.clientRequestMode 单独约束。
pub fn dispatch(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    backend_stream: backend.transport.StreamHandle,
    parsed: codec.Frame,
) bool {
    const ctrl = parsed.header.controlType() orelse {
        std.log.warn("[CTRL] backend sent an unknown control type: backend_stream={}", .{backend_stream});
        return false;
    };
    switch (ctrl) {
        .kick_off, .join_group, .leave_group => {},
        else => {
            // 白名单之外一律拒绝。控制类型是开放空间，但"后端能指挥网关做什么"
            // 必须是封闭集合，否则新增一个客户端方向的控制类型就顺带给了后端一项权限。
            std.log.warn("[CTRL] control type 0x{x} is not allowed from a backend: backend_stream={}", .{ @intFromEnum(ctrl), backend_stream });
            return false;
        },
    }
    if (!parsed.header.isLast()) {
        std.log.warn("[CTRL] backend control exchange must be one-shot: backend_stream={}", .{backend_stream});
        return false;
    }

    if (ctrl == .join_group or ctrl == .leave_group) {
        return dispatchGroupBinding(self, realm, backend_stream, ctrl, parsed);
    }

    const list = body.TokenList.decode(parsed.body) catch |err| {
        std.log.warn("[KICK] malformed target list on backend_stream={}: {}", .{ backend_stream, err });
        return false;
    };

    kickAll(self, transport, realm, backend_stream, list, parsed.bytes, parsed.header.flags.report);
    return true;
}

/// 对等链路只接受 .peer / .multicast。控制消息只交给本节点上被点名的 Worker，
/// 每个 Worker 一份。保留 node_id 判定，避免把同编号的异节点 Worker 计为受理。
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

fn dispatchGroupBinding(
    self: *DataPlane,
    realm: RealmId,
    backend_stream: backend.transport.StreamHandle,
    ctrl: frame.ControlType,
    parsed: codec.Frame,
) bool {
    const binding = body.GroupBinding.decode(parsed.body) catch |err| {
        std.log.warn("[GROUP] malformed group binding on backend_stream={}: {}", .{ backend_stream, err });
        return false;
    };

    const sent = handoffControls(self, realm, binding.members, parsed.bytes);
    var handed_off: usize = 0;
    var applied: usize = 0;
    for (0..binding.members.count) |i| {
        const token = connection.ConnToken.decode(binding.members.get(i));
        if (isLocal(self, token)) {
            if (applyGroupChange(self, realm, ctrl, binding.group_id, token)) applied += 1;
        } else if (sent.contains(self.placement.view, .{ .node_id = token.node_id, .worker_id = token.worker_id })) {
            handed_off += 1;
        }
    }

    std.log.info("[GROUP] backend_stream={} realm={} ctrl=0x{x} group={} members={} applied={} handed_off={} missed={}", .{
        backend_stream,
        realm,
        @intFromEnum(ctrl),
        binding.group_id,
        binding.members.count,
        applied,
        handed_off,
        binding.members.count - applied - handed_off,
    });
    return true;
}

/// 在本 Worker 上执行一条组成员变更；返回是否真的作用到了一条连接。
fn applyGroupChange(
    self: *DataPlane,
    realm: RealmId,
    ctrl: frame.ControlType,
    group_id: u64,
    token: connection.ConnToken,
) bool {
    const ctx = self.conn_manager.byToken(token) orelse return false;

    // 授权校验：只能作用于**发起方所属 realm** 里的连接。少了这一道，realm A 的后端
    // 拿一个猜中的 token 就能把 realm B 的用户塞进自己的组，从而收走那个组的全部广播。
    if (ctx.realm != realm) {
        std.log.warn("[GROUP] cross-realm membership change refused: from realm={} target realm={}", .{ realm, ctx.realm });
        return false;
    }

    if (ctrl == .join_group) {
        self.conn_manager.joinGroup(ctx.session_handle, group_id) catch |err| {
            std.log.warn("[GROUP] join refused: group={} err={}", .{ group_id, err });
            return false;
        };
    } else {
        self.conn_manager.leaveGroup(ctx.session_handle, group_id);
    }
    return true;
}

/// 转投过来的组成员变更：解出 binding 后逐条就地执行。
fn applyGroupBinding(self: *DataPlane, realm: RealmId, ctrl: frame.ControlType, payload: []const u8) void {
    const binding = body.GroupBinding.decode(payload) catch |err| {
        std.log.warn("[GROUP] malformed handed-off group binding: {}", .{err});
        return;
    };
    for (0..binding.members.count) |i| {
        const token = connection.ConnToken.decode(binding.members.get(i));
        if (isLocal(self, token)) _ = applyGroupChange(self, realm, ctrl, binding.group_id, token);
    }
}

/// 逐个执行 kick，并按需回报没踢到的目标。
///
/// 回报对 kick 比对推送更重要：推送丢了是消息没到，业务层能补；kick 没生效是安全
/// 动作静默失效，被踢的人还在线，而后端会以为自己踢成功了。
fn kickAll(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    backend_stream: backend.transport.StreamHandle,
    list: body.TokenList,
    bytes: []const u8,
    want_report: bool,
) void {
    var report = TokenReportBuilder{ .buf = self.egress.report_buf };
    // 先确定交接结果，再按输入顺序回报未受理的 token。
    const sent = handoffControls(self, realm, list, bytes);
    var accepted: usize = 0;
    for (0..list.count) |i| {
        const raw = list.get(i);
        const token = connection.ConnToken.decode(raw);
        const done = if (isLocal(self, token))
            kickOne(self, realm, token)
        else
            sent.contains(self.placement.view, .{ .node_id = token.node_id, .worker_id = token.worker_id });
        if (done) {
            accepted += 1;
        } else if (want_report) {
            report.add(raw);
        }
    }

    std.log.info("[KICK] backend_stream={} realm={} targets={} accepted={} workers={} missed={}", .{
        backend_stream,
        realm,
        list.count,
        accepted,
        sent.count(),
        list.count - accepted,
    });

    if (!want_report) return;
    report.send(transport, backend_stream);
}

/// 踢掉一条连接；返回是否真的踢到了。
fn kickOne(self: *DataPlane, realm: RealmId, token: connection.ConnToken) bool {
    // 本地连接已经关闭或槽位已被复用时，旧 token 不再命中。
    const ctx = self.conn_manager.byToken(token) orelse return false;

    // 授权校验：kick 只能作用于**发起方所属 realm** 里的连接。少了这一道，
    // realm A 的后端拿一个猜中的 token 就能踢掉 realm B 的用户。
    // byToken 刻意不管这件事——定位与授权失败时的处置不同，混在一起会看不清。
    if (ctx.realm != realm) {
        std.log.warn("[KICK] cross-realm kick refused: from realm={} target realm={}", .{ realm, ctx.realm });
        return false;
    }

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
    return true;
}
