//! Own unsent UDP segments until libxev completes the write. The queue is
//! normally empty. In particular, borrowed GSO storage is never kept here.
const std = @import("std");
const net = @import("../foundation/mod.zig").net;

pub const Packet = struct {
    data: []const u8,
    dest: net.Address,
};

pub const Queue = struct {
    packets: std.Deque(Packet) = .empty,
    peak: usize = 0,
    rejected: u64 = 0,

    pub const Stats = struct { pending: usize, peak: usize, rejected: u64 };

    pub fn stats(self: *const Queue) Stats {
        return .{ .pending = self.packets.len, .peak = self.peak, .rejected = self.rejected };
    }

    // The QUIC pump stops preparing trains on backpressure. Independent
    // forwarded UDP packets can still arrive, so also bound their backlog.
    const limit = 1024;

    pub fn deinit(self: *Queue, allocator: std.mem.Allocator) void {
        while (self.front() != null) self.complete(allocator);
        self.packets.deinit(allocator);
    }

    pub fn front(self: *const Queue) ?Packet {
        return self.packets.front();
    }

    pub fn append(self: *Queue, allocator: std.mem.Allocator, batch: []const Packet) !void {
        const previous = self.packets.len;
        if (batch.len > limit - previous) {
            self.rejected +|= batch.len;
            return error.SendQueueFull;
        }
        try self.packets.ensureUnusedCapacity(allocator, batch.len);
        errdefer while (self.packets.len > previous) allocator.free(self.packets.popBack().?.data);
        for (batch) |pkt| {
            const copy = try allocator.dupe(u8, pkt.data);
            self.packets.pushBackAssumeCapacity(.{ .data = copy, .dest = pkt.dest });
        }
        self.peak = @max(self.peak, self.packets.len);
    }

    pub fn complete(self: *Queue, allocator: std.mem.Allocator) void {
        allocator.free(self.packets.popFront().?.data);
    }
};

fn checkBatch(allocator: std.mem.Allocator) !void {
    var queue = Queue{};
    defer queue.deinit(allocator);
    const addr = net.initIp4(.{ 127, 0, 0, 1 }, 42);
    var bytes = [_]u8{ 'a', 'b' };
    try queue.append(allocator, &.{.{ .data = "first", .dest = addr }});
    queue.append(allocator, &.{
        .{ .data = bytes[0..1], .dest = addr },
        .{ .data = bytes[1..], .dest = addr },
    }) catch |err| {
        try std.testing.expectEqual(1, queue.packets.len);
        try std.testing.expectEqualStrings("first", queue.front().?.data);
        return err;
    };
    try std.testing.expectEqual(3, queue.stats().peak);
    @memset(&bytes, 'x');
    for ([_][]const u8{ "first", "a", "b" }) |expected| {
        try std.testing.expectEqualStrings(expected, queue.front().?.data);
        queue.complete(allocator);
    }
    try std.testing.expect(queue.front() == null);
}

test "queued segments own their bytes, preserve order and roll back on allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, checkBatch, .{});
}

test "an oversized UDP backlog is refused before any allocation" {
    var queue = Queue{};
    const batch: [Queue.limit + 1]Packet = undefined;
    try std.testing.expectError(error.SendQueueFull, queue.append(std.testing.allocator, &batch));
    try std.testing.expectEqual(batch.len, queue.stats().rejected);
    try std.testing.expect(queue.front() == null);
}
