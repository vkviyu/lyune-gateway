//! 接入认证
//!
//! 网关不解析 token：`auth_request` 的 body 被原样转发给配置指定的后端认证服务，
//! 由它返回 auth_success / auth_failure。
//!
//! 这样做的理由是职责边界：token 的签发、校验、吊销都是业务逻辑，放进网关就意味着
//! 网关要跟着业务的认证方案一起改。网关只需要知道"这条连接过了没有"。
//!
//! 但两个方向上各有一段**网关自有的定长前缀**（设计文档 §10.3/§10.4），它们不违反上面
//! 那条边界——网关只碰自己的字段，token 的形态依然完全不可见：
//!
//! - 请求方向 `AuthContext{realm, conn_token}`：告诉后端"这是哪个 realm 的、
//!   哪一条连接"。`conn_token` 是后端之后精确 kick 这条连接的唯一依据（§7.2）；
//!   没有它，后端只能按 `dest_id` 踢掉一个账号的全部设备。
//! - 响应方向 `AuthGrant{dest_id, ttl_seconds}`：告诉网关准入到什么程度。
//!   `dest_id` 让 `.peer` 投递能找到这条连接，**只能由认证服务下发**，采信客户端
//!   声明的值等于允许任何人冒领别人的消息。TTL 让准入状态有生命周期，没有它
//!   token 过期与账号吊销都无法反映到已经建立的连接上。
//!
//! 等待期间的状态放在 inflight.Tables 里（与普通请求共用同一套上限与回收），
//! 本文件只负责委托、累积响应、判定结果这三步。

const std = @import("std");

const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../protocol/mod.zig");
const backend = @import("../backend/mod.zig");
const connection = @import("connection.zig");
const ConnectionContext = connection.ConnectionContext;
const lifecycle = @import("lifecycle.zig");
const inflight = @import("inflight.zig");
const DataPlane = @import("data_plane.zig").DataPlane;

/// 只有完整、成功的认证响应才携带可用的准入信息。
pub const Verdict = union(enum) {
    success: protocol.body.AuthGrant,
    failure,
    invalid,
};

/// 把 `AuthContext` 前缀 + 客户端原样 body 重编成一个 auth_request 帧。
///
/// 就地拼装：前缀写在帧头之后，客户端 body 紧跟其后，最后回填帧头。全程只用这一块
/// 缓冲、只拷一次（客户端 body 那一次无法避免——插了前缀，长度变了）。
fn buildAuthRequest(
    scratch: []u8,
    context: protocol.body.AuthContext,
    client_body: []const u8,
) protocol.frame.FrameError![]const u8 {
    const header_size = protocol.frame.OPEN_HEADER_SIZE;
    const prefix = protocol.body.AuthContext.SIZE;
    const body_len = prefix + client_body.len;
    if (body_len > protocol.frame.MAX_BODY_SIZE) return error.BodyTooLarge;
    if (scratch.len < header_size + body_len) return error.BufferTooSmall;

    try context.encode(scratch[header_size..][0..prefix]);
    @memcpy(scratch[header_size + prefix ..][0..client_body.len], client_body);
    const header = protocol.frame.FrameHeader.initControl(.auth_request, @intCast(body_len));
    _ = try header.encode(scratch[0..header_size]);
    return scratch[0 .. header_size + body_len];
}

/// 把认证请求转发给后端认证服务，网关不解析 token。
///
/// 连接在握手时绑定所属 realm 的认证策略。
/// 转发的不是原帧，而是"`AuthContext` 前缀 + 客户端原样 body"重编出的帧。前缀里的
/// `conn_token` 是后端之后精确 kick 这条连接的唯一依据（§7.2）。这仍然不违反"网关
/// 不解析 token"：网关只写自己的定长前缀，客户端那段字节一个都不看。
pub fn delegateAuth(self: *DataPlane, ctx: *ConnectionContext, client_stream_id: u64, parsed: protocol.codec.Frame) void {
    const route = ctx.auth_policy.route orelse {
        self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "authentication not configured");
        return;
    };
    const scope = backend.ScopedRoute.scoped(ctx.realm, route);
    const transport = self.backends.getOrInstall(scope) catch |err| {
        std.log.warn("[AUTH] authentication route unavailable: realm={} error={}", .{ ctx.realm, err });
        self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "authentication service unavailable");
        return;
    };
    // 走不到 null：ctx 就是从管理器里取出来的。用 orelse 而不是 .? 是因为一旦真的
    // 发生（将来有人改了调用路径），回一个认证失败远比崩掉整个 Worker 好。
    const token = self.conn_manager.tokenFor(ctx.session_handle) orelse {
        self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "connection not registered");
        return;
    };
    const forwarded = buildAuthRequest(
        self.control_scratch,
        .{ .realm = ctx.realm, .conn_token = token.encode() },
        parsed.body,
    ) catch |err| {
        // 唯一现实原因是客户端的认证 body 已经贴着 64KB 上限，插不进 18 字节前缀。
        std.log.warn("[AUTH] cannot frame auth request: {}", .{err});
        self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "authentication payload too large");
        return;
    };
    const now = self.nowUs();
    // 区分整个认证表已满和单个 realm 超额，便于排查登录失败的影响范围。
    const admission = self.inflight.reserve(.auth, ctx.realm) catch {
        self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "authentication service busy");
        return;
    };
    switch (admission) {
        .ok => {},
        .table_full => {
            std.log.warn("[AUTH] pending auth table full, rejecting stream={}", .{client_stream_id});
            self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "authentication service busy");
            return;
        },
        .realm_over_share => {
            std.log.warn("[AUTH] realm over pending-auth share: realm={} stream={}", .{ ctx.realm, client_stream_id });
            self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "realm authentication quota exceeded");
            return;
        },
    }
    const backend_stream_id = transport.send(forwarded) catch |err| {
        err_handler.reportError(.session, "Failed to forward auth request", err);
        self.replyControl(ctx.session_handle, client_stream_id, .auth_failure, "authentication service unavailable");
        return;
    };
    const key: inflight.StreamKey = .{ .transport = transport.id(), .stream = backend_stream_id };
    self.inflight.commitAuth(key, .{
        .client = .{ .session = ctx.session_handle, .stream_id = client_stream_id },
        .realm = ctx.realm,
        .buffer = .empty,
        .created_at = now,
    });
    std.log.info("[AUTH] delegated: client_stream={} -> backend_stream={} realm={} group=0x{x} route=0x{x}", .{ client_stream_id, backend_stream_id, ctx.realm, route.group, route.route_key });
}

/// 累积认证服务的响应分片，收到 fin 后解码并更新连接认证状态。
///
/// 认证响应必须攒齐再判定：只看第一个分片可能把一个截断的 auth_success
/// 当成认证通过。
pub fn collectAuthResponse(self: *DataPlane, key: inflight.StreamKey, pending: *inflight.PendingAuth, data: []const u8, is_fin: bool) void {
    appendResponse(self.allocator, &pending.buffer, data) catch |err| {
        const message = if (err == error.OutOfMemory) "authentication service busy" else "invalid auth service response";
        const entry = self.inflight.takeAuth(key).?;
        return reject(self, .{ .key = key, .pending = entry }, message);
    };
    if (!is_fin) return;

    var entry = self.inflight.takeAuth(key).?;
    defer entry.buffer.deinit(self.allocator);
    completeAuth(self, &entry);
}

/// Discard the backend stream and release a detached authentication attempt.
/// STOP suppresses the reply but never delays quota or buffer reclamation.
pub fn reject(plane: *DataPlane, item: inflight.DetachedAuth, reason: ?[]const u8) void {
    var pending = item.pending;
    defer pending.buffer.deinit(plane.allocator);
    defer plane.cancelBackendStream(item.key);
    const message = reason orelse return; // Session is already closing.
    if (!pending.response_suppressed) {
        plane.replyControl(pending.client.session, pending.client.stream_id, .auth_failure, message);
    }
    const ctx = plane.conn_manager.getByHandle(pending.client.session) orelse return;
    ctx.retireInput(pending.client.stream_id);
}

/// Authentication has exactly one response frame. Bound both the bytes and
/// the allocation, even if the backend never sends FIN. A valid frame without
/// FIN is still pending and must not grant admission.
fn appendResponse(allocator: std.mem.Allocator, buffer: *std.ArrayList(u8), data: []const u8) !void {
    const limit = protocol.frame.MAX_FRAME_SIZE;
    if (data.len > limit - buffer.items.len) return error.FrameTooLarge;
    const total = buffer.items.len + data.len;
    if (total > buffer.capacity) {
        const next = @max(total, 64, buffer.capacity * 2);
        try buffer.ensureTotalCapacityPrecise(allocator, @min(next, limit));
    }
    buffer.appendSliceAssumeCapacity(data);
    if (total < protocol.frame.OPEN_HEADER_SIZE) return;
    const header = try protocol.frame.FrameHeader.decode(buffer.items);
    if (responseType(header) == null or total > header.frameSize()) return error.InvalidAuthResponse;
}

fn responseType(header: protocol.frame.FrameHeader) ?protocol.frame.ControlType {
    if (!header.isLast() or header.response_mode != .none) return null;
    const ctrl = header.controlType() orelse return null;
    return switch (ctrl) {
        .auth_success, .auth_failure => ctrl,
        else => null,
    };
}

/// 根据认证服务返回的帧标记连接状态，并把响应原样回给客户端。
fn completeAuth(self: *DataPlane, auth: *const inflight.PendingAuth) void {
    // 等待认证结果期间连接可能已经关闭
    const ctx = self.conn_manager.getByHandle(auth.client.session) orelse {
        std.log.warn("[AUTH] connection closed before auth completed", .{});
        return;
    };

    const response = auth.buffer.items;
    switch (classify(response)) {
        .success => |grant| {
            // 确定归属后才绑定身份。重定向时先写认证结果，再通知客户端重连。
            if (redirectToHome(self, ctx, grant.dest_id, if (auth.response_suppressed) null else .{
                .stream_id = auth.client.stream_id,
                .bytes = response,
            })) return;

            // 维护扫描可能还未收回过期准入。即使重新绑定同一身份，也不能沿用过期的成员关系。
            const now = self.nowUs();
            if (ctx.authenticated and !ctx.isAdmitted(now)) {
                lifecycle.revokeAdmission(self, ctx, .admission_expired);
            } else if (ctx.authenticated and ctx.dest_id != grant.dest_id) {
                lifecycle.revokeAdmission(self, ctx, .identity_replaced);
            }
            const announce_online = !ctx.authenticated;
            ctx.authenticated = true;
            ctx.auth_expires_at = expiryFrom(now, grant.ttl_seconds);
            // 绑定寻址标识：这一步之后 .peer 投递才能找到这条连接。
            // dest_id 只来自认证服务，客户端声明的任何字段都不参与；它只在本连接的
            // realm 内唯一，realm 由 ConnectionManager 从连接上下文自己取。
            self.conn_manager.bindDest(auth.client.session, grant.dest_id);
            if (announce_online) lifecycle.publishOnline(self, ctx);
            std.log.info("[AUTH] success: stream={} realm={} dest_id={} ttl={}s", .{
                auth.client.stream_id,
                ctx.realm,
                grant.dest_id,
                grant.ttl_seconds,
            });
        },
        .failure => std.log.info("[AUTH] failure: stream={}", .{auth.client.stream_id}),
        .invalid => {
            std.log.warn("[AUTH] invalid response from auth service", .{});
            if (!auth.response_suppressed) {
                self.replyControl(auth.client.session, auth.client.stream_id, .auth_failure, "invalid auth service response");
            }
            return;
        },
    }

    if (auth.response_suppressed) return;
    ctx.finishResponse(auth.client.stream_id, response);
}

const AuthResponse = struct { stream_id: u64, bytes: []const u8 };

/// 认证成功和漂移巡检共用此入口。先确认目标地址可拨，再写认证结果和重定向帧。
/// 目标地址暂不可用时留在本节点，避免客户端因失效地址反复重连。
pub fn redirectToHome(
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
pub fn hintDrain(self: *DataPlane, ctx: *ConnectionContext, candidates: []const u16) bool {
    if (ctx.dest_id == 0) return false;
    const placement = foundation.placement;
    const hashed = placement.key(ctx.realm, ctx.dest_id);
    const target = placement.homeNode(hashed, candidates) orelse return false;
    if (target == self.placement.view.self.node_id) return false;
    return sendRedirect(self, ctx, ctx.dest_id, .{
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

/// TTL 秒数换算成绝对失效时刻；0 表示不过期。
///
/// 饱和加法而不是普通加法：ttl 来自后端，u32 上限对应约 136 年，正常配置下不会
/// 溢出，但一个畸形的大值不该把失效时刻绕回到过去（那会让连接立刻不可用，
/// 而原因极难定位）。
fn expiryFrom(now: u64, ttl_seconds: u32) u64 {
    if (ttl_seconds == 0) return 0;
    return now +| (@as(u64, ttl_seconds) * std.time.us_per_s);
}

/// 校验认证服务返回的必须是一个完整的 auth_success / auth_failure 控制帧，
/// 并在成功时解出网关自有的准入前缀（设计文档 §10.3）。
///
/// 长度必须精确等于帧长（由 parseExactFrame 保证）：多一个字节就说明这不是
/// 单一的认证响应，不能凭它给连接打上已认证标记。
///
/// `auth_success` 的 body 短于前缀长度一律判 invalid。宁可拒绝也不能把一个截断的
/// 响应当成"认证通过且不可寻址且永不过期"——那会让一次网络截断变成静默降级。
pub fn classify(data: []const u8) Verdict {
    const parsed = protocol.codec.parseExactFrame(data) catch return .invalid;
    const ctrl = responseType(parsed.header) orelse return .invalid;
    return switch (ctrl) {
        .auth_success => blk: {
            const grant = protocol.body.AuthGrant.decode(parsed.body) catch {
                std.log.warn("[AUTH] auth_success without a complete grant prefix", .{});
                break :blk .invalid;
            };
            break :blk .{ .success = grant };
        },
        .auth_failure => .failure,
        else => .invalid,
    };
}

/// 拼一个带准入前缀的 auth_success body（认证服务本该这么发）。
fn testGrantBody(buf: []u8, grant: protocol.body.AuthGrant, tail: []const u8) []const u8 {
    grant.encode(buf) catch unreachable;
    @memcpy(buf[protocol.body.AuthGrant.SIZE..][0..tail.len], tail);
    return buf[0 .. protocol.body.AuthGrant.SIZE + tail.len];
}

test "buildAuthRequest prefixes the gateway context without touching the client body" {
    const allocator = std.testing.allocator;
    const scratch = try allocator.alloc(u8, protocol.frame.OPEN_HEADER_SIZE + protocol.frame.MAX_BODY_SIZE);
    defer allocator.free(scratch);

    const context: protocol.body.AuthContext = .{ .realm = 9, .conn_token = 0x0102_0304_0506_0708 };
    const frame_bytes = try buildAuthRequest(scratch, context, "opaque-token");

    const parsed = try protocol.codec.parseExactFrame(frame_bytes);
    try std.testing.expectEqual(protocol.frame.ControlType.auth_request, parsed.header.controlType().?);
    // 控制交换是一次性的，重编出来的帧必须仍然带 eof。
    try std.testing.expect(parsed.header.isLast());

    const decoded = try protocol.body.AuthContext.decode(parsed.body);
    try std.testing.expectEqual(context.realm, decoded.realm);
    try std.testing.expectEqual(context.conn_token, decoded.conn_token);
    // 客户端那段字节原样落在前缀之后。
    try std.testing.expectEqualStrings("opaque-token", parsed.body[protocol.body.AuthContext.SIZE..]);
}

test "an auth body that leaves no room for the prefix is refused" {
    // 唯一现实的失败原因：客户端的认证 body 已经贴着 64KB 上限，插不进 18 字节前缀。
    // 这里必须报错而不是截断——截断会把一个残缺的 token 交给认证服务。
    const allocator = std.testing.allocator;
    const scratch = try allocator.alloc(u8, protocol.frame.OPEN_HEADER_SIZE + protocol.frame.MAX_BODY_SIZE);
    defer allocator.free(scratch);
    const oversized = try allocator.alloc(u8, protocol.frame.MAX_BODY_SIZE);
    defer allocator.free(oversized);
    @memset(oversized, 'x');

    try std.testing.expectError(
        error.BodyTooLarge,
        buildAuthRequest(scratch, .{ .realm = 1, .conn_token = 1 }, oversized),
    );
}

test "classify accepts only whole auth control frames" {
    var buf: [256]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);

    var body_buf: [64]u8 = undefined;
    const grant_body = testGrantBody(&body_buf, .{ .dest_id = 0xABCD, .ttl_seconds = 900 }, "user-1");

    const ok_frame = try encoder.encodeControlFrame(.auth_success, grant_body);
    const ok = classify(ok_frame);
    try std.testing.expect(ok == .success);
    try std.testing.expectEqual(@as(u64, 0xABCD), ok.success.dest_id);
    try std.testing.expectEqual(@as(u32, 900), ok.success.ttl_seconds);

    const fail_frame = try encoder.encodeControlFrame(.auth_failure, "bad token");
    try std.testing.expect(classify(fail_frame) == .failure);

    // 认证之外的控制帧不能被当成认证结果。
    const heartbeat = try encoder.encodeControlFrame(.heartbeat, &.{});
    try std.testing.expect(classify(heartbeat) == .invalid);

    try std.testing.expect(classify("not a frame") == .invalid);
}

test "an auth_success without a complete grant prefix is invalid" {
    // 关键回归：截断的成功响应不能降级成"通过但不可寻址、永不过期"。
    var buf: [256]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);

    const truncated = try encoder.encodeControlFrame(.auth_success, "short");
    try std.testing.expect(classify(truncated) == .invalid);

    // 恰好等于前缀长度、没有 opaque 尾部是合法的。
    var body_buf: [protocol.body.AuthGrant.SIZE]u8 = undefined;
    const exact = testGrantBody(&body_buf, .{ .dest_id = 1, .ttl_seconds = 0 }, "");
    const frame_data = try encoder.encodeControlFrame(.auth_success, exact);
    const verdict = classify(frame_data);
    try std.testing.expect(verdict == .success);
    try std.testing.expectEqual(@as(u32, 0), verdict.success.ttl_seconds);
}

test "classify rejects a frame with trailing bytes" {
    var buf: [256]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);

    var body_buf: [64]u8 = undefined;
    const grant_body = testGrantBody(&body_buf, .{ .dest_id = 1, .ttl_seconds = 1 }, "user-1");
    const ok_frame = try encoder.encodeControlFrame(.auth_success, grant_body);

    var padded: [256]u8 = undefined;
    @memcpy(padded[0..ok_frame.len], ok_frame);
    padded[ok_frame.len] = 0xFF;

    // 长度不匹配必须判为 invalid：否则尾随字节里可以藏第二帧，
    // 而连接却按第一帧的结果被标记为已认证。
    try std.testing.expect(classify(padded[0 .. ok_frame.len + 1]) == .invalid);
}

test "admission expiry uses a single clock sample and saturates" {
    const now: u64 = 42;
    try std.testing.expectEqual(@as(u64, 0), expiryFrom(now, 0));
    try std.testing.expectEqual(now + 60 * std.time.us_per_s, expiryFrom(now, 60));
    try std.testing.expect(expiryFrom(now, std.math.maxInt(u32)) > now);
    try std.testing.expectEqual(std.math.maxInt(u64), expiryFrom(std.math.maxInt(u64) - 1, 1));
}

test "auth responses must be final one-way control frames" {
    var body: [protocol.body.AuthGrant.SIZE]u8 = undefined;
    const grant = testGrantBody(&body, .{ .dest_id = 42, .ttl_seconds = 10 }, "");
    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const route = protocol.frame.RouteId.init(0, @intFromEnum(protocol.frame.ControlType.auth_success));
    try std.testing.expect(classify(try encoder.encodeOpen(.gateway, route, .none, .{}, grant)) == .invalid);
    try std.testing.expect(classify(try encoder.encodeOpen(.gateway, route, .required, .last(), grant)) == .invalid);
}
