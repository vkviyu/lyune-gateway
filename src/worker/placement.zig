//! Own the memory behind a placement view independently of the event loop.
//! The coordinator writes only to scratch. A no-op refresh must never overwrite
//! the previous membership still needed for delivery during convergence.

const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const placement = foundation.placement;
const cid = @import("../io/mod.zig").cid;
const RedirectHint = @import("../protocol/mod.zig").body.RedirectHint;
const Kind = @import("../session/mod.zig").transport.Kind;

/// 各节点按接入类型使用相同的监听端口。端口 0 是临时端口，不能作为拨号目标。
pub const RedirectPorts = struct {
    raw_quic: u16,
    wss: ?u16 = null,

    pub fn encode(self: RedirectPorts, kind: Kind, home: placement.Location, address: foundation.net.Address, buf: []u8) ?[]const u8 {
        const port = switch (kind) {
            .raw_quic => self.raw_quic,
            .wss => self.wss orelse return null,
        };
        if (port == 0) return null;
        var dial_buf: [64]u8 = undefined;
        const dial = foundation.net.writeDialString(foundation.net.withPort(address, port), &dial_buf) catch return null;
        const hint = cid.placementHint(home.node_id, home.worker_id);
        const len = RedirectHint.encode(buf, if (kind == .raw_quic) &hint else &.{}, dial) catch return null;
        return buf[0..len];
    }
};

test "redirect preserves the binding and only QUIC carries a CID hint" {
    const t = std.testing;
    const ports = RedirectPorts{ .raw_quic = 8443, .wss = 9443 };
    const address = foundation.net.initIp4(.{ 192, 0, 2, 1 }, 7946);
    const home = placement.Location{ .node_id = 2, .worker_id = 3 };
    var buf: [128]u8 = undefined;
    const raw = try RedirectHint.decode(ports.encode(.raw_quic, home, address, &buf).?);
    try t.expectEqualStrings("192.0.2.1:8443", raw.address);
    try t.expectEqualSlices(u8, &cid.placementHint(2, 3), raw.hint);
    const wss = try RedirectHint.decode(ports.encode(.wss, home, address, &buf).?);
    try t.expectEqualStrings("192.0.2.1:9443", wss.address);
    try t.expectEqual(0, wss.hint.len);
    const disabled = RedirectPorts{ .raw_quic = 0 };
    try t.expect(disabled.encode(.wss, home, address, &buf) == null);
    try t.expect(disabled.encode(.raw_quic, home, address, &buf) == null);
}

const grace_us = 30 * std.time.us_per_s;

pub const Snapshot = struct {
    view: placement.View,
    current: []u16,
    previous: []u16,
    scratch: []u16,
    grace_until: u64 = 0,

    pub fn init(allocator: std.mem.Allocator, view: placement.View, capacity: usize) !Snapshot {
        const current = try allocator.alloc(u16, @max(capacity, 1));
        errdefer allocator.free(current);
        const previous = try allocator.alloc(u16, current.len);
        errdefer allocator.free(previous);
        current[0] = view.self.node_id;
        var initial = view;
        initial.nodes = current[0..1];
        initial.prev_nodes = &.{};
        return .{
            .view = initial,
            .current = current,
            .previous = previous,
            .scratch = try allocator.alloc(u16, current.len),
        };
    }

    pub fn deinit(self: *Snapshot, allocator: std.mem.Allocator) void {
        allocator.free(self.scratch);
        allocator.free(self.previous);
        allocator.free(self.current);
    }

    /// Extend the window on consecutive changes, keeping the original view.
    pub fn update(self: *Snapshot, fresh: []const u16, now: u64) void {
        if (!std.mem.eql(u16, self.view.nodes, fresh)) {
            if (self.view.prev_nodes.len == 0) {
                const original = self.view.nodes;
                @memcpy(self.previous[0..original.len], original);
                self.view.prev_nodes = self.previous[0..original.len];
            }
            @memcpy(self.current[0..fresh.len], fresh);
            self.view.nodes = self.current[0..fresh.len];
            self.grace_until = now +| grace_us;
            std.log.info("[PLACE] membership changed: {} nodes, double-lookup window open", .{fresh.len});
            return;
        }
        if (self.view.prev_nodes.len != 0 and now >= self.grace_until) {
            self.view.prev_nodes = &.{};
            self.grace_until = 0;
            std.log.info("[PLACE] double-lookup window closed", .{});
        }
    }
};

test "a second membership change keeps the original view and extends the window" {
    const allocator = std.testing.allocator;
    var snapshot = try Snapshot.init(allocator, .{
        .strategy = .affinity,
        .self = .{ .node_id = 1, .worker_id = 0 },
        .worker_count = 2,
    }, 3);
    defer snapshot.deinit(allocator);
    snapshot.update(&.{ 1, 2 }, 10);
    snapshot.update(&.{ 1, 2, 3 }, 20);
    @memset(snapshot.scratch, 9);
    snapshot.update(&.{ 1, 2, 3 }, 10 + grace_us);
    try std.testing.expectEqualSlices(u16, &.{1}, snapshot.view.prev_nodes);
    try std.testing.expectEqualSlices(u16, &.{ 1, 2, 3 }, snapshot.view.nodes);
    snapshot.update(&.{ 1, 2, 3 }, 20 + grace_us);
    try std.testing.expectEqual(@as(usize, 0), snapshot.view.prev_nodes.len);
    snapshot.update(&.{1}, 20 + grace_us + 1);
    try std.testing.expectEqualSlices(u16, &.{ 1, 2, 3 }, snapshot.view.prev_nodes);
}
