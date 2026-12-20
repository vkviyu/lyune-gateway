//! A request has two independent directions. The service can finish its reply
//! before the client finishes uploading. Keep the binding until both are done.
const frame = @import("../../protocol/mod.zig").frame;
const api = @import("../transport.zig");
const Channel = @import("channel.zig");
const Subject = @import("wire.zig").Subject;
const queue = @import("queue.zig");
const Request = @This();

const Part = struct { next: ?*Part = null, bytes: []u8 };

upload_closed: bool,
response: enum { none, awaiting_open, streaming, finished },
target: ?Subject = null,
parts: queue.Fifo(Part) = .{},

pub fn init(open: frame.FrameHeader) Request {
    return .{
        .upload_closed = open.isLast(),
        .response = if (open.response_mode == .none) .none else .awaiting_open,
    };
}

fn uploaded(self: *const Request) bool {
    return self.upload_closed and self.parts.first == null;
}

pub fn completion(self: *const Request) enum { waiting, local_fin, retire } {
    if (!self.uploaded()) return .waiting;
    return switch (self.response) {
        .none => .local_fin,
        .awaiting_open, .streaming => .waiting,
        .finished => .retire,
    };
}

pub fn failureKind(self: *const Request) api.RecvKind {
    return switch (self.response) {
        .none, .awaiting_open => .unavailable,
        .streaming, .finished => .stream_reset,
    };
}

/// An OPEN goes through a queue group. Buffer early DATA and raw FIN only until
/// the selected replica supplies its private subject. Never rebalance a stream.
pub fn append(self: *Request, channel: *Channel, reply: Subject, data: []const u8, fin: bool) api.TransportError!void {
    if (self.upload_closed) return error.Closed;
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
    self.upload_closed = fin;
}

pub fn bind(self: *Request, channel: *Channel, reply: Subject, target: Subject) api.TransportError!void {
    if (self.target != null) return error.SendFailed;
    self.target = target;
    while (self.parts.pop()) |part| {
        defer freePart(channel, part);
        try channel.publish(target, reply, part.bytes);
    }
}

/// STOP affects the upload only. Late and duplicate signals are harmless.
pub fn stop(self: *Request, channel: *Channel) bool {
    if (self.uploaded()) return false;
    self.clear(channel);
    self.upload_closed = true;
    return true;
}

pub fn acceptResponse(self: *Request, h: frame.FrameHeader) api.TransportError!void {
    // Retiring a response while DATA is still waiting for a destination
    // would orphan the upload. A single-frame request needs no binding.
    if (self.target == null and !self.uploaded()) return error.SendFailed;
    switch (self.response) {
        .none, .finished => return error.SendFailed,
        .awaiting_open => {
            if (!h.isOpen() or h.response_mode != .none) return error.SendFailed;
            if (h.dest_kind != .service and h.dest_kind != .gateway) return error.SendFailed;
        },
        .streaming => if (h.isOpen()) return error.SendFailed,
    }
    self.response = if (h.isLast()) .finished else .streaming;
}

pub fn clear(self: *Request, channel: *Channel) void {
    while (self.parts.pop()) |part| freePart(channel, part);
}

fn freePart(channel: *Channel, part: *Part) void {
    channel.waiting.remove(part.bytes.len);
    channel.client.allocator.free(part.bytes);
    channel.client.allocator.destroy(part);
}

test "response order and terminal state are independent of upload completion" {
    const t = @import("std").testing;
    const Header = frame.FrameHeader;
    const reply = Header.initOpen(.service, .{}, .none, .{}, 0);
    const last = Header.initData(.last(), 0);
    var req = Request.init(Header.initOpen(.service, .{}, .required, .{}, 0));
    try t.expectEqual(.unavailable, req.failureKind());
    try t.expectError(error.SendFailed, req.acceptResponse(reply)); // No binding yet.
    req.target = Subject.init("private", .{});
    try t.expectError(error.SendFailed, req.acceptResponse(last)); // Missing OPEN.
    try t.expectError(error.SendFailed, req.acceptResponse(Header.initOpen(.peer, .{}, .none, .{}, 0)));
    try t.expectError(error.SendFailed, req.acceptResponse(Header.initOpen(.service, .{}, .required, .{}, 0)));
    try req.acceptResponse(reply);
    try t.expectEqual(.stream_reset, req.failureKind());
    try t.expectError(error.SendFailed, req.acceptResponse(reply));
    try req.acceptResponse(last);
    try t.expectEqual(.waiting, req.completion());
    try t.expectError(error.SendFailed, req.acceptResponse(last));
    req.upload_closed = true;
    try t.expectEqual(.retire, req.completion());
}

test "a one-way upload never accepts a business response" {
    const t = @import("std").testing;
    const open = frame.FrameHeader.initOpen(.service, .{}, .none, .last(), 0);
    var req = Request.init(open);
    try t.expectError(error.SendFailed, req.acceptResponse(open));
    try t.expectEqual(.local_fin, req.completion());
}
