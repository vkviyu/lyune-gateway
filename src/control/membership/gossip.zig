//! Event dissemination and datagram encoding. The owning SWIM instance supplies
//! addresses, sequence numbers and the transmission budget for each new event.
const std = @import("std");
const net = @import("../../foundation/mod.zig").net;
const codec = @import("codec.zig");
const NodeId = @import("table.zig").NodeId;

/// 一帧待发送的编码消息。定长内联存储，无堆分配，可按值放入 outbox。
pub const Outgoing = struct {
    to: net.Address,
    len: u16,
    data: [codec.max_message_size]u8 = undefined,

    /// 返回当前帧的有效字节；切片借用 Outgoing 的内联存储。
    pub fn bytes(self: *const Outgoing) []const u8 {
        return self.data[0..self.len];
    }
};

pub const Packet = struct {
    kind: codec.MessageType,
    sender: NodeId,
    seq: u32,
    target: NodeId,
    events: []const codec.Event,
    flags: u8 = 0,

    pub fn encode(self: Packet, to: net.Address, secret: []const u8) !Outgoing {
        var result: Outgoing = .{ .to = to, .len = 0 };
        const bytes = if (secret.len == 0)
            try codec.encodeWithFlags(self.kind, self.sender, self.seq, self.target, self.events, &result.data, self.flags)
        else
            try codec.encodeAuthenticatedWithFlags(self.kind, self.sender, self.seq, self.target, self.events, &result.data, secret, self.flags);
        result.len = @intCast(bytes.len);
        return result;
    }
};

/// 待传播的 gossip 事件及其剩余搭载次数。
const GossipEntry = struct {
    event: codec.Event,
    transmits_left: u32,
};

pub const Queue = struct {
    entries: std.ArrayList(GossipEntry) = .empty,

    pub fn deinit(self: *Queue, allocator: std.mem.Allocator) void {
        self.entries.deinit(allocator);
    }

    /// Only the latest event for each member is relevant.
    pub fn put(self: *Queue, allocator: std.mem.Allocator, event: codec.Event, transmits: u32) !void {
        const replacement: GossipEntry = .{ .event = event, .transmits_left = transmits };
        for (self.entries.items) |*entry| {
            if (entry.event.node_id != event.node_id) continue;
            entry.* = replacement;
            return;
        }
        try self.entries.append(allocator, replacement);
    }

    /// Stable top-k by remaining transmissions. Each entry is considered once
    /// and a datagram never includes the same node twice.
    pub fn pick(self: *Queue, out: []codec.Event) []const codec.Event {
        std.debug.assert(out.len <= codec.max_events);
        const entries = self.entries.items;
        var selected: [codec.max_events]usize = undefined;
        var count: usize = 0;
        for (entries, 0..) |entry, index| {
            var rank = count;
            while (rank > 0 and entries[selected[rank - 1]].transmits_left < entry.transmits_left) {
                if (rank < out.len) selected[rank] = selected[rank - 1];
                rank -= 1;
            }
            if (rank >= out.len) continue;
            selected[rank] = index;
            count = @min(count + 1, out.len);
        }
        for (selected[0..count], 0..) |index, i| {
            out[i] = entries[index].event;
            entries[index].transmits_left -= 1;
        }
        var index = entries.len;
        while (index > 0) {
            index -= 1;
            if (entries[index].transmits_left == 0) _ = self.entries.swapRemove(index);
        }
        return out[0..count];
    }
};

test "gossip replaces stale events and consumes one credit per selected node" {
    const t = std.testing;
    var queue = Queue{};
    defer queue.deinit(t.allocator);
    var event = codec.Event{ .node_id = 1, .status = .alive, .incarnation = 0, .address = net.initIp4(.{ 127, 0, 0, 1 }, 7946) };
    try queue.put(t.allocator, event, 40);
    event.incarnation = 1;
    try queue.put(t.allocator, event, 1);
    event.node_id = 2;
    try queue.put(t.allocator, event, 1);
    event.node_id = 3;
    try queue.put(t.allocator, event, 2);

    var buf: [2]codec.Event = undefined;
    const first = queue.pick(&buf);
    try t.expectEqual(2, first.len);
    try t.expectEqual(3, first[0].node_id);
    try t.expectEqual(1, first[1].node_id);
    try t.expectEqual(1, first[1].incarnation);
    try t.expectEqual(2, queue.pick(&buf).len);
    try t.expectEqual(0, queue.pick(&buf).len);
}
