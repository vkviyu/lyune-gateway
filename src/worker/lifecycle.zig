//! 连接级生命周期事件
//!
//! Gateway 只报告它能权威观察到的事实：某个 `conn_token` 在认证后上线，或因连接关闭、
//! kick、准入过期而下线。`dest_id` 的多设备聚合、last_seen 与用户级在线状态全部属于
//! Reactor；本模块不保存 presence 表，也不判断“用户整体是否在线”。

const std = @import("std");

const foundation = @import("../foundation/mod.zig");
const protocol = @import("../protocol/mod.zig");
const Target = @import("exchange/submit.zig");
const streaming = @import("delivery/streaming.zig");
const connection = @import("connection.zig");
const ConnectionContext = connection.ConnectionContext;
const DataPlane = @import("data_plane.zig").DataPlane;

const Event = protocol.body.SessionLifecycle;
const EventKind = enum { online, offline };

/// 必须明显短于 Reactor 的 presence lease（默认 45 秒），给调度抖动与一次丢失留余量。
pub const refresh_interval_us: u64 = 15 * std.time.us_per_s;

/// Apply a verified grant only after placement accepts the connection.
pub fn admit(self: *DataPlane, ctx: *ConnectionContext, grant: protocol.body.AuthGrant) void {
    // 维护扫描可能还未收回过期准入。即使重新绑定同一身份，也不能沿用过期的成员关系。
    const now = self.nowUs();
    if (ctx.authenticated and !ctx.isAdmitted(now)) {
        revokeAdmission(self, ctx, .admission_expired);
    } else if (ctx.authenticated and ctx.dest_id != grant.dest_id) {
        revokeAdmission(self, ctx, .identity_replaced);
    }
    const announce_online = !ctx.authenticated;
    ctx.authenticated = true;
    ctx.auth_expires_at = expiryFrom(now, grant.ttl_seconds);
    // 绑定寻址标识：这一步之后 .peer 投递才能找到这条连接。
    // dest_id 只来自认证服务，客户端声明的任何字段都不参与；它只在本连接的
    // realm 内唯一，realm 由 ConnectionManager 从连接上下文自己取。
    self.conn_manager.bindDest(ctx.session_handle, grant.dest_id);
    if (announce_online) publish(self, ctx, .online, .authenticated);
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

pub fn publishOffline(self: *DataPlane, ctx: *ConnectionContext, reason: Event.Reason) void {
    if (!ctx.authenticated) return;
    publish(self, ctx, .offline, reason);
}

/// Expiry must win over renewals when both compete for the last event slot.
/// Revisit this batch only when a live session actually needs a renewal.
pub fn maintain(self: *DataPlane, batch: connection.ConnectionManager.ClientBatch, now: u64) void {
    var clients = batch;
    var renew = false;
    while (clients.next()) |ctx| {
        if (!ctx.authenticated) continue;
        if (!ctx.isAdmitted(now)) {
            revokeAdmission(self, ctx, .admission_expired);
        } else if (needsRefresh(ctx, now)) renew = true;
    }
    if (!renew) return;
    clients = batch;
    while (clients.next()) |ctx| {
        if (needsRefresh(ctx, now)) publish(self, ctx, .online, .lease_refresh);
    }
}

fn needsRefresh(ctx: *const ConnectionContext, now: u64) bool {
    return ctx.authenticated and ctx.auth_policy.lifecycle_route != null and
        now -| ctx.lifecycle_refreshed_at >= refresh_interval_us;
}

/// 发布下线事件并清除本地准入状态。重复调用是幂等的：第一次会把 authenticated 清零，
/// 后续调用不再产生重复 offline。
pub fn revokeAdmission(self: *DataPlane, ctx: *ConnectionContext, reason: Event.Reason) void {
    publishOffline(self, ctx, reason);
    streaming.detachLocal(self, ctx, .revoked);
    ctx.authenticated = false;
    ctx.auth_expires_at = 0;
    self.conn_manager.clearMemberships(ctx.session_handle);
    self.conn_manager.bindDest(ctx.session_handle, 0);
}

fn publish(self: *DataPlane, ctx: *ConnectionContext, kind: EventKind, reason: Event.Reason) void {
    const route = ctx.auth_policy.lifecycle_route orelse return;
    const now = self.nowUs();
    if (kind == .online) ctx.lifecycle_refreshed_at = now;
    ctx.lifecycle_sequence +%= 1;
    if (ctx.lifecycle_sequence == 0) ctx.lifecycle_sequence = 1;
    const token = self.conn_manager.tokenFor(ctx.session_handle) orelse {
        std.log.warn("[LIFECYCLE] connection has no token", .{});
        return;
    };
    const target = Target.resolve(&self.backends, ctx.realm, route) catch return;
    var body_buf: [Event.SIZE]u8 = undefined;
    (Event{
        .realm = ctx.realm,
        .conn_token = token.encode(),
        .dest_id = ctx.dest_id,
        .connected_at = ctx.connected_at,
        .occurred_at = foundation.time.timestampSeconds(),
        .sequence = ctx.lifecycle_sequence,
        .reason = reason,
    }).encode(&body_buf) catch unreachable;

    const control_type: protocol.frame.ControlType = switch (kind) {
        .online => .session_online,
        .offline => .session_offline,
    };
    var frame_buf: [protocol.frame.OPEN_HEADER_SIZE + Event.SIZE]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&frame_buf);
    const frame_bytes = encoder.encodeControlFrame(control_type, &body_buf) catch |err| {
        std.log.warn("[LIFECYCLE] cannot encode event: {}", .{err});
        return;
    };

    _ = target.open(&self.inflight, now, frame_bytes, .lifecycle) catch |err| {
        std.log.warn("[LIFECYCLE] cannot send event: realm={} error={}", .{ ctx.realm, err });
        return;
    };

    std.log.info("[LIFECYCLE] {s}: realm={} dest_id={} conn_token={} sequence={}", .{
        @tagName(kind),
        ctx.realm,
        ctx.dest_id,
        token.encode(),
        ctx.lifecycle_sequence,
    });
}

test "admission expiry uses a single clock sample and saturates" {
    const now: u64 = 42;
    try std.testing.expectEqual(@as(u64, 0), expiryFrom(now, 0));
    try std.testing.expectEqual(now + 60 * std.time.us_per_s, expiryFrom(now, 60));
    try std.testing.expect(expiryFrom(now, std.math.maxInt(u32)) > now);
    try std.testing.expectEqual(std.math.maxInt(u64), expiryFrom(std.math.maxInt(u64) - 1, 1));
}
