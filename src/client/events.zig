//! Events cross an ownership boundary. The host borrows the head payload
//! until pop or destroy. Later inserts never move or overwrite that payload.
const std = @import("std");
const frame = @import("../protocol/mod.zig").frame;

// Keep the numeric values in sync with lyune_event_kind in lyune_client.h.
pub const Kind = enum(u32) { response = 1, push, rejected, reset, wire, accepted, ephemeral, chunk, stream_end, stopped, push_chunk, push_end, overflow };
pub const Message = struct {
    kind: Kind,
    id: u64,
    dest: frame.DestKind = .gateway,
    route: frame.RouteId = .{},
    dest_id: u64 = 0,
    ttl: u32 = 0,
    code: u64 = 0,
    data: []const u8 = &.{},
};

pub const Queue = struct {
    pub const capacity = 128;
    pub const byte_limit = 8 * 1024 * 1024;

    slots: [capacity]Message = undefined,
    head: usize = 0,
    count: usize = 0,
    bytes: usize = 0,

    pub fn deinit(self: *Queue, allocator: std.mem.Allocator) void {
        while (self.count != 0) self.pop(allocator);
    }

    pub fn peek(self: *const Queue) ?Message {
        if (self.count == 0) return null;
        return self.slots[self.head];
    }

    pub fn pop(self: *Queue, allocator: std.mem.Allocator) void {
        const message = self.peek() orelse return;
        self.head = (self.head + 1) % capacity;
        self.count -= 1;
        self.bytes -= message.data.len;
        allocator.free(message.data);
    }

    pub fn push(self: *Queue, allocator: std.mem.Allocator, message: Message) !void {
        try self.pushWithPrefix(allocator, message, &.{});
    }

    /// A cancellation needs two adjacent records. No observer can see this
    /// single-threaded queue between pushes, so roll back the tail on failure.
    pub fn pushPair(self: *Queue, allocator: std.mem.Allocator, first: Message, second: Message) !void {
        if (self.count > capacity - 2) return error.EventQueueFull;
        try self.push(allocator, first);
        errdefer {
            self.count -= 1;
            const tail = self.slots[(self.head + self.count) % capacity];
            self.bytes -= tail.data.len;
            allocator.free(tail.data);
        }
        try self.push(allocator, second);
    }

    // A transport header and its payload need just one owned allocation.
    pub fn pushWithPrefix(self: *Queue, allocator: std.mem.Allocator, message: Message, prefix: []const u8) !void {
        if (self.count == capacity or prefix.len > byte_limit - self.bytes or
            message.data.len > byte_limit - self.bytes - prefix.len) return error.EventQueueFull;

        const data = try allocator.alloc(u8, prefix.len + message.data.len);
        @memcpy(data[0..prefix.len], prefix);
        @memcpy(data[prefix.len..], message.data);
        const tail = (self.head + self.count) % capacity;
        self.slots[tail] = message;
        self.slots[tail].data = data;
        self.count += 1;
        self.bytes += data.len;
    }
};

test "the event queue owns its payload and wraps without invalidating peek" {
    const a = std.testing.allocator;
    var queue = Queue{};
    defer queue.deinit(a);
    var payload = [_]u8{42};
    try queue.pushWithPrefix(a, .{ .id = 0, .kind = .wire, .data = &payload }, "hi");
    const borrowed = queue.peek().?.data;
    payload[0] = 0;
    for (1..Queue.capacity) |id| try queue.push(a, .{ .id = id, .kind = .accepted });
    try std.testing.expectError(error.EventQueueFull, queue.push(a, .{ .id = 9, .kind = .reset }));
    try std.testing.expectEqualStrings("hi*", borrowed);
    try std.testing.expectEqual(3, queue.bytes);
    queue.pop(a);
    try queue.push(a, .{ .id = Queue.capacity, .kind = .accepted });
    for (1..Queue.capacity + 1) |id| {
        try std.testing.expectEqual(id, queue.peek().?.id);
        queue.pop(a);
    }
    queue.pop(a);
    try std.testing.expect(queue.peek() == null);
    try std.testing.expectEqual(0, queue.bytes);
}
