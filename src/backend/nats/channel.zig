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

/// A handle is local to this backend. Bit zero distinguishes pushes so a
/// delivery report cannot be mistaken for a request continuation.
pub fn nextHandle(self: *Channel, kind: enum { request, push }) u64 {
    self.sequence +%= 2;
    return self.sequence | @as(u64, @intFromBool(kind == .push));
}

pub fn isPush(handle: u64) bool {
    return handle & 1 != 0;
}

/// All routes on the link compete for a single in-flight limit.
pub fn acquire(self: *Channel) Error!void {
    if (self.active >= self.client.config.max_inflight) {
        self.rejected +|= 1;
        return error.SendFailed;
    }
    self.active += 1;
}

pub fn release(self: *Channel) void {
    std.debug.assert(self.active != 0);
    self.active -= 1;
}

pub fn publish(self: *Channel, subject: Subject, reply: ?Subject, bytes: []const u8) Error!void {
    try self.client.send(self.session orelse return error.ConnectionFailed, subject, reply, bytes);
}

pub fn nowMs(self: *const Channel) i64 {
    return std.Io.Timestamp.now(self.client.io, .awake).toMilliseconds();
}
