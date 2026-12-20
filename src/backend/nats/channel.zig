//! Worker-owned state shared by the scoped routes of one named backend.
const std = @import("std");
const wire = @import("wire.zig");
const queue = @import("queue.zig");
const Client = @import("client.zig").Client;
const Error = @import("../transport.zig").TransportError;
const Subject = wire.Subject;
const Channel = @This();

client: Client,
pending_routes: *usize,
session: ?wire.Token = null,
inbox: Subject = .{},
active: usize = 0,
waiting: queue.Budget = .{},
sequence: u64 = 0,
rejected: u64 = 0,
no_responders: u64 = 0,
connections: u64 = 0,

pub fn nextHandle(self: *Channel, peer: bool) u64 {
    self.sequence +%= 2;
    return self.sequence | @as(u64, @intFromBool(peer));
}

pub fn publish(self: *Channel, subject: Subject, reply: ?Subject, bytes: []const u8) Error!void {
    try self.client.send(self.session orelse return error.ConnectionFailed, subject, reply, bytes);
}

pub fn nowMs(self: *const Channel) i64 {
    return std.Io.Timestamp.now(self.client.io, .awake).toMilliseconds();
}

/// An OPEN goes through a queue group. Its DATA must go to the same replica,
/// even when the client's first upload burst precedes the replica's binding.
pub const Request = struct {
    const Part = struct { next: ?*Part = null, bytes: []u8 };

    one_way: bool,
    request_done: bool,
    response_started: bool = false,
    response_done: bool = false,
    target: ?Subject = null,
    parts: queue.Fifo(Part) = .{},

    pub fn append(self: *Request, channel: *Channel, reply: Subject, data: []const u8, fin: bool) Error!void {
        if (self.request_done) return error.Closed;
        if (self.target) |subject| {
            try channel.publish(subject, reply, data);
        } else {
            if (!channel.waiting.allows(channel.client.config, data.len)) {
                channel.rejected +|= 1;
                return error.SendFailed;
            }
            const allocator = channel.client.allocator;
            const part = try allocator.create(Part);
            errdefer allocator.destroy(part);
            part.* = .{ .bytes = try allocator.dupe(u8, data) };
            self.parts.push(part);
            channel.waiting.add(data.len);
        }
        self.request_done = fin;
    }

    pub fn bind(self: *Request, channel: *Channel, reply: Subject, target: Subject) Error!void {
        if (self.target != null) return error.SendFailed;
        self.target = target;
        while (self.parts.pop()) |part| {
            defer freePart(channel, part);
            try channel.publish(target, reply, part.bytes);
        }
    }

    pub fn clear(self: *Request, channel: *Channel) void {
        while (self.parts.pop()) |part| freePart(channel, part);
    }

    fn freePart(channel: *Channel, part: *Part) void {
        channel.waiting.remove(part.bytes.len);
        channel.client.allocator.free(part.bytes);
        channel.client.allocator.destroy(part);
    }
};
