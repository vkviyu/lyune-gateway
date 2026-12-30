//! Bounded, worker-local housekeeping. Independent cursors prevent a busy
//! admission scan from starving lease refreshes or redirecting a whole node at once.
const std = @import("std");
const DataPlane = @import("data_plane.zig").DataPlane;
const auth = @import("auth.zig");
const lifecycle = @import("lifecycle.zig");

// Give every slot three opportunities per refresh interval. Even at the
// end of a sweep a lease can be renewed before the example Reactor's TTL.
const sweep_ms = lifecycle.refresh_interval_us / std.time.us_per_ms / 3;
const rehome_budget = 16;

pub const Maintenance = struct {
    interval_ms: u64,
    scan_budget: usize,
    rehome_cursor: usize = 0,
    drain_cursor: usize = 0,
    drain_scanned: bool = false,
    drain_hints: usize = 0,
    admission_cursor: usize = 0,
    lifecycle_cursor: usize = 0,

    pub fn init(slot_count: usize, requested_ms: u64) Maintenance {
        std.debug.assert(requested_ms > 0);
        const interval_ms = @min(requested_ms, sweep_ms);
        const ticks: usize = @intCast(sweep_ms / interval_ms);
        return .{
            .interval_ms = interval_ms,
            .scan_budget = std.math.divCeil(usize, slot_count, ticks) catch unreachable,
        };
    }

    pub fn tick(self: *Maintenance, plane: *DataPlane, now: u64) void {
        const nodes = plane.coordinator.nodeSnapshot(plane.placement.scratch);
        plane.placement.update(nodes, now);
        if (plane.conn_manager.clientCount() == 0) return;
        self.expireAdmissions(plane, now);
        self.refreshLifecycleLeases(plane, now);
        if (plane.coordinator.state() == .draining) {
            self.hintDrainingClients(plane);
        } else self.rehomeDrifted(plane);
    }

    // One bounded sweep. Do not let the previous placement snapshot or the
    // departing member win HRW, even while SWIM is still propagating leave.
    fn hintDrainingClients(self: *Maintenance, plane: *DataPlane) void {
        if (self.drain_scanned) return;
        const table = plane.coordinator.membershipView() orelse return;
        const view = plane.placement.view;
        const live = plane.placement.scratch;
        var n: usize = 0;
        for (view.nodes) |id| {
            if (id == view.self.node_id) continue;
            const member = table.lookup(id) orelse continue;
            if (member.status != .alive) continue;
            live[n] = id;
            n += 1;
        }
        if (n == 0) return;
        var clients = plane.conn_manager.clientBatch(&self.drain_cursor, self.scan_budget);
        while (clients.next()) |ctx| {
            if (auth.hintDrain(plane, ctx, live[0..n])) self.drain_hints += 1;
        }
        self.drain_scanned = self.drain_cursor == 0;
    }

    /// 把漂移到错位置的连接赶回它的 home（设计文档 §8.5 的第三道）。
    ///
    /// 认证时判一次不够：连接是长寿的（IM 客户端挂几小时很正常），而它的 home 会因为
    /// **别人**扩容而漂走。有时限的双查覆盖不了这种情况——窗口一过，这条连接就永久
    /// 收不到推送，而且没有任何报错提示。所以必须让函数与现实重新对齐。
    ///
    /// 只在亲和策略的稳定多节点视图中按预算重定向。
    /// - 广播策略下人人都是 home，"漂移"这个概念不存在；
    /// - 双查窗口内新旧两个位置都合法，此时赶人只会让客户端在两个节点之间来回弹；
    /// - 每轮限额，否则加一个节点会让 1/N 的连接同时重连，那是自己造的雪崩。
    fn rehomeDrifted(self: *Maintenance, plane: *DataPlane) void {
        const view = plane.placement.view;
        if (view.strategy != .affinity or view.prev_nodes.len != 0) return;
        if (view.nodes.len == 0 or (view.nodes.len == 1 and view.nodes[0] == view.self.node_id)) return;

        var clients = plane.conn_manager.clientBatch(&self.rehome_cursor, rehome_budget);
        var moved: usize = 0;
        while (clients.next()) |ctx| {
            if (auth.redirectToHome(plane, ctx, ctx.dest_id, null)) moved += 1;
        }

        if (moved != 0) {
            std.log.info("[PLACE] re-homed {} drifted connection(s)", .{moved});
        }
    }

    /// 分批吊销已经超过认证 TTL 的连接。QUIC 连接保持打开，客户端可以原地重新认证；
    /// 但过期以后不再可寻址，也不能继续发送业务流或 datagram。
    fn expireAdmissions(self: *Maintenance, plane: *DataPlane, now: u64) void {
        var clients = plane.conn_manager.clientBatch(&self.admission_cursor, self.scan_budget);
        while (clients.next()) |ctx| {
            if (!ctx.authenticated or ctx.auth_expires_at == 0) continue;
            if (now < ctx.auth_expires_at) continue;
            lifecycle.revokeAdmission(plane, ctx, .admission_expired);
        }
    }

    /// 分批刷新连接级在线租约。与 TTL 巡检使用独立游标，避免连接数很大时两类扫描
    /// 互相改变进度；每 tick 固定预算，刷新成本不会形成事件循环长尾。
    fn refreshLifecycleLeases(self: *Maintenance, plane: *DataPlane, now: u64) void {
        var clients = plane.conn_manager.clientBatch(&self.lifecycle_cursor, self.scan_budget);
        while (clients.next()) |ctx| lifecycle.refreshOnline(plane, ctx, now);
    }
};

test "maintenance covers the slot pool before lease refresh even with a slow timer" {
    const t = std.testing;
    for ([_]usize{ 1, 16, 10_000, 100_001 }) |capacity| {
        for ([_]u64{ 1, 10, 250, 333, 5_000, 60_000 }) |interval| {
            const schedule = Maintenance.init(capacity, interval);
            try t.expect(schedule.scan_budget > 0 and schedule.scan_budget <= capacity);
            const ticks = try std.math.divCeil(usize, capacity, schedule.scan_budget);
            try t.expect(ticks * schedule.interval_ms <= sweep_ms);
        }
    }
    try t.expectEqual(500, Maintenance.init(10_000, 250).scan_budget);
    try t.expectEqual(20, Maintenance.init(10_000, 10).scan_budget);
}
