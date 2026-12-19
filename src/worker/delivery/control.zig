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

/// 后端 → 网关的控制交换（设计文档 §7.2）。
///
/// 这是 `.gateway` 在下行方向唯一被允许的用途：后端请求网关对某些连接执行一个动作。
/// 它与"网关不是后端的客户端"不矛盾——后端不是在借隧道调别的服务，而是在指挥网关
/// 自己。语法与客户端的控制交换完全相同（`.gateway` + `route_key = ControlType`），
/// **但白名单不同**：这正是 §1.5「语法对称，权限不对称」。
///
/// - 客户端能发：`heartbeat` / `ping` / `disconnect` / `auth_request`
/// - 后端能发：`kick_off` / `join_group` / `leave_group`
///
/// 这条通道让后端能命令网关断开任意连接、把任意连接放进任意组，因此它的安全性完全
/// 依赖网关 ↔ 后端的双向认证（§10.1 的 mTLS）。在 mTLS 落地之前，任何能连上后端
/// 端口的东西都能冒充后端。
pub fn dispatch(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    backend_stream: u64,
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

/// 组播成员变更：本 Worker 上的连接就地处理，别的位置转投过去。
///
/// 与 kick 一样按 `conn_token` 定位而不是选址函数——token 自带 (节点, Worker)，
/// 所以这里连"算 home"都不需要，更不需要广播。
fn dispatchGroupBinding(
    self: *DataPlane,
    realm: RealmId,
    backend_stream: u64,
    ctrl: frame.ControlType,
    parsed: codec.Frame,
) bool {
    const binding = body.GroupBinding.decode(parsed.body) catch |err| {
        std.log.warn("[GROUP] malformed group binding on backend_stream={}: {}", .{ backend_stream, err });
        return false;
    };

    var routes = RouteSet{};
    var applied: usize = 0;
    for (0..binding.members.count) |i| {
        const token = connection.ConnToken.decode(binding.members.get(i));
        if (isLocal(self, token)) {
            if (applyGroupChange(self, realm, ctrl, binding.group_id, token)) applied += 1;
        } else {
            routes.mark(self, .{ .node_id = token.node_id, .worker_id = token.worker_id });
        }
    }
    routes.flush(self, realm, parsed.bytes);

    std.log.info("[GROUP] backend_stream={} realm={} ctrl=0x{x} group={} members={} applied={} routed={}", .{
        backend_stream,
        realm,
        @intFromEnum(ctrl),
        binding.group_id,
        binding.members.count,
        applied,
        routes.sent,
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
        _ = applyGroupChange(self, realm, ctrl, binding.group_id, connection.ConnToken.decode(binding.members.get(i)));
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
    backend_stream: u64,
    list: body.TokenList,
    bytes: []const u8,
    want_report: bool,
) void {
    var report = TokenReportBuilder{ .buf = self.egress.report_buf };
    var routes = RouteSet{};
    var kicked: usize = 0;

    // 先把不在本 Worker 的目标转投出去，再按原序结算——回报必须与目标列表同序，
    // 而转投的成败要在结算之前就已知。
    //
    // token 自带 (节点, Worker)，所以 kick 的寻址是精确的：既不需要算 home，
    // 也不需要广播。这是 §8.4「两跳都不知道」的破解口——kick 的前提是连接已经
    // 认证过了，那一刻网关完全知道"我在哪"，只要在 `AuthContext` 里说出来就行。
    for (0..list.count) |i| {
        const token = connection.ConnToken.decode(list.get(i));
        if (isLocal(self, token)) continue;
        routes.mark(self, .{ .node_id = token.node_id, .worker_id = token.worker_id });
    }
    routes.flush(self, realm, bytes);

    for (0..list.count) |i| {
        const raw = list.get(i);
        const token = connection.ConnToken.decode(raw);
        const done = if (isLocal(self, token))
            kickOne(self, realm, token)
        else
            routes.accepted(self, .{ .node_id = token.node_id, .worker_id = token.worker_id });
        if (done) {
            kicked += 1;
        } else if (want_report) {
            report.add(raw);
        }
    }

    std.log.info("[KICK] backend_stream={} realm={} targets={} kicked={} routed={} missed={}", .{
        backend_stream,
        realm,
        list.count,
        kicked,
        routes.sent,
        report.count,
    });

    if (!want_report) return;
    report.send(transport, backend_stream);
}

/// 踢掉一条连接；返回是否真的踢到了。
fn kickOne(self: *DataPlane, realm: RealmId, token: connection.ConnToken) bool {
    // 查不到有三种情形，都归为"没踢到"：
    // 1. token 指向别的节点/Worker——需要跨 Worker/跨节点投递通路，尚未建（§8.5 第一层）
    // 2. 连接已经关了
    // 3. 槽位已被复用（generation 失配）
    // 三者对后端的含义相同（这条 kick 没生效），因此不细分，但都必须回报。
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
    if (encoder.encodeKickOff("kicked")) |notice| {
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
