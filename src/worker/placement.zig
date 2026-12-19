//! Own the memory behind a placement view independently of the event loop.
//! The coordinator writes only to scratch. A no-op refresh must never overwrite
//! the previous membership still needed for delivery during convergence.

const std = @import("std");
const placement = @import("../foundation/mod.zig").placement;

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
