//! Deterministic SWIM target selection and ping-req relay correlation.
//! The state machine supplies time, membership snapshots and seeded randomness.
const std = @import("std");
const membership = @import("table.zig");
const net = @import("../../foundation/mod.zig").net;
const NodeId = membership.NodeId;
const Table = membership.Table;
const relay_capacity = 16;

/// 在途直接探测的状态。每个协议周期至多一个。
pub const Probe = struct {
    target: NodeId,
    seq: u32,
    /// 直接 ping 的应答截止时刻；超时后转入间接探测。
    direct_deadline: u64,
    /// 协议周期结束时刻；到点仍无应答则本地断言 suspect。
    period_deadline: u64,
    indirect_sent: bool = false,
};

/// 间接探测的中转登记：收到 ping-req 后代发 ping，等 target 的 ack 回来再转发给请求方。
pub const Relay = struct {
    requester_address: net.Address,
    target: NodeId,
    /// 请求方原始探测序号（转发 ack 时原样带回）。
    original_seq: u32,
    /// 本节点代发 ping 使用的序号（用于匹配 target 的 ack）。
    relay_seq: u32,
    deadline: u64,
};

pub const Targets = struct {
    order: std.ArrayList(NodeId) = .empty,
    cursor: usize = 0,

    pub fn deinit(self: *Targets, allocator: std.mem.Allocator) void {
        self.order.deinit(allocator);
    }

    pub fn next(self: *Targets, allocator: std.mem.Allocator, table: *const Table, random: std.Random) !?membership.Member {
        if (self.advance(table)) |member| return member;
        self.order.clearRetainingCapacity();
        self.cursor = 0;
        var it = table.iterator();
        while (it.next()) |member| {
            if (member.isForwardable()) try self.order.append(allocator, member.node_id);
        }
        random.shuffle(NodeId, self.order.items);
        return self.advance(table);
    }

    fn advance(self: *Targets, table: *const Table) ?membership.Member {
        while (self.cursor < self.order.items.len) {
            const id = self.order.items[self.cursor];
            self.cursor += 1;
            const member = table.get(id) orelse continue;
            if (member.isForwardable()) return member;
        }
        return null;
    }
};

/// Reservoir sampling chooses distinct helpers without allocating per probe.
pub fn helpers(table: *const Table, target: NodeId, chosen: []membership.Member, random: std.Random) []const membership.Member {
    if (chosen.len == 0) return &.{};
    var seen: usize = 0;
    var it = table.iterator();
    while (it.next()) |member| {
        if (member.node_id == target or !member.isForwardable()) continue;
        const index = if (seen < chosen.len) seen else random.intRangeLessThan(usize, 0, seen + 1);
        if (index < chosen.len) chosen[index] = member;
        seen += 1;
    }
    return chosen[0..@min(seen, chosen.len)];
}

pub const Relays = struct {
    slots: [relay_capacity]?Relay = @splat(null),
    cursor: usize = 0,

    pub fn register(self: *Relays, now_ms: u64, relay: Relay) void {
        const index = self.selectSlot(now_ms);
        self.slots[index] = relay;
    }

    pub fn take(self: *Relays, now_ms: u64, seq: u32, target: NodeId) ?Relay {
        for (&self.slots) |*slot| {
            const relay = slot.* orelse continue;
            if (relay.relay_seq != seq or relay.target != target) continue;
            slot.* = null;
            return if (now_ms > relay.deadline) null else relay;
        }
        return null;
    }

    fn selectSlot(self: *Relays, now_ms: u64) usize {
        var expired_index: ?usize = null;
        for (0..relay_capacity) |offset| {
            const index = (self.cursor + offset) % relay_capacity;
            const relay = self.slots[index] orelse {
                self.cursor = (index + 1) % relay_capacity;
                return index;
            };
            if (expired_index == null and now_ms > relay.deadline) expired_index = index;
        }

        const index = expired_index orelse self.cursor;
        self.cursor = (index + 1) % relay_capacity;
        return index;
    }
};

const testing = std.testing;

test "relay slot selection reuses an empty slot before overwriting a live relay" {
    var relays = Relays{};
    relays.slots[0] = .{
        .requester_address = net.initIp4(.{ 10, 0, 0, 2 }, 7946),
        .target = 3,
        .original_seq = 10,
        .relay_seq = 11,
        .deadline = 100,
    };
    relays.cursor = 0;

    try testing.expectEqual(@as(usize, 1), relays.selectSlot(50));
    try testing.expectEqual(@as(NodeId, 3), relays.slots[0].?.target);
    try testing.expectEqual(@as(usize, 2), relays.cursor);
}

test "relay slot selection reclaims an expired slot before cyclic eviction" {
    var relays = Relays{};
    for (&relays.slots, 0..) |*slot, index| {
        slot.* = .{
            .requester_address = net.initIp4(.{ 10, 0, 0, 2 }, 7946),
            .target = @intCast(index + 1),
            .original_seq = @intCast(index),
            .relay_seq = @intCast(index + 100),
            .deadline = 100,
        };
    }
    relays.slots[5].?.deadline = 49;
    relays.cursor = 0;

    try testing.expectEqual(@as(usize, 5), relays.selectSlot(50));
    try testing.expectEqual(@as(u32, 100), relays.slots[0].?.relay_seq);
    try testing.expectEqual(@as(usize, 6), relays.cursor);
}
