//! One BackendTransport per ScopedRoute. All methods run on its owning Worker.
const std = @import("std");
const api = @import("../transport.zig");
const protocol = @import("../../protocol/mod.zig");
const Channel = @import("channel.zig");
const Message = @import("client.zig").Message;
const Pushes = @import("push.zig");
const wire = @import("wire.zig");
const Error = api.TransportError;
const Recv = api.TransportRecv;
const Request = @import("request.zig");
const Subject = wire.Subject;
const Transport = @This();

channel: *Channel,
token: wire.Token,
subject: Subject,
notification: api.ResolveSlot = .{},
requests: std.array_hash_map.Auto(u64, Request) = .empty,
pushes: Pushes = .{},
inbox: @import("queue.zig").Fifo(Message) = .{},
// A subset of live requests. Cancellation also removes the pending FIN.
completed: std.array_hash_map.Auto(u64, void) = .empty,
draining: bool = false,
pending: bool = false,

pub fn asTransport(self: *Transport) api.BackendTransport {
    return api.BackendTransport.init(Transport, self);
}

/// The new broker session and the old route's terminal events advance
/// independently. Announce readiness only when this route can accept a send.
pub fn isReady(self: *const Transport) bool {
    return self.channel.session != null and !self.draining;
}

pub fn resolveImpl(self: *Transport, callback: ?api.ResolveCallback) void {
    const on_ready = callback orelse return;
    if (self.isReady()) return on_ready.complete(null);
    self.notification.wait(on_ready);
}

pub fn notifyIfReady(self: *Transport) void {
    if (self.isReady()) self.notification.complete(null);
}

fn mark(self: *Transport, pending: bool) void {
    if (self.pending == pending) return;
    self.pending = pending;
    if (pending) self.channel.pending_routes.* += 1 else self.channel.pending_routes.* -= 1;
}

pub fn enqueue(self: *Transport, msg: *Message) void {
    self.inbox.push(msg);
    self.mark(true);
}

pub fn lost(self: *Transport) void {
    while (self.inbox.pop()) |msg| msg.release();
    self.completed.clearRetainingCapacity();
    self.draining = self.requests.count() != 0 or self.pushes.streams.count() != 0;
    self.mark(self.draining);
}

pub fn maintain(self: *Transport, now_ms: i64) void {
    if (self.pushes.scheduleSweep(now_ms)) self.mark(true);
}

pub fn congested(self: *Transport, _: api.StreamHandle, paused: bool) bool {
    const ch = self.channel;
    const divisor: u32 = if (paused) 4 else 2;
    return ch.waiting.messages > ch.client.config.max_pending_messages / divisor or
        ch.waiting.bytes > ch.client.config.max_pending_bytes / divisor or ch.client.congested(paused);
}

pub fn sendStreamImpl(self: *Transport, stream: ?api.StreamHandle, bytes: []const u8, fin: bool) Error!api.StreamHandle {
    if (!self.isReady()) return error.ConnectionFailed;
    // NATS subjects and the channel sequence retain their 64-bit IDs.
    const handle: ?u64 = if (stream) |value| std.math.cast(u64, value) orelse return error.Closed else null;
    if (bytes.len == 0) {
        // QUIC can half-close an upload without an application EOF.
        const id = handle orelse return error.SendFailed;
        if (!fin or Channel.isPush(id)) return error.SendFailed;
        return try self.append(id, bytes, true);
    }

    const frame = protocol.codec.parseExactFrame(bytes) catch return error.SendFailed;
    const header = frame.header;
    if (header.isLast() != fin or header.isOpen() != (handle == null)) return error.SendFailed;
    const id = handle orelse return try self.open(header, bytes);
    if (!Channel.isPush(id)) return try self.append(id, bytes, fin);
    if (!fin) return error.SendFailed;
    try self.pushes.sendReport(self.channel, id, bytes);
    return id;
}

fn open(self: *Transport, header: protocol.frame.FrameHeader, bytes: []const u8) Error!u64 {
    const ch = self.channel;
    const id = ch.nextHandle(.request);
    try ch.acquire();
    errdefer ch.release();
    const request = Request.init(header);
    try self.requests.putNoClobber(ch.client.allocator, id, request);
    errdefer _ = self.requests.swapRemove(id);
    if (header.response_mode == .none) {
        // At most one local FIN per live request. Publication is irreversible,
        // so completion must not need a fallible allocation afterwards.
        try self.completed.ensureTotalCapacity(ch.client.allocator, self.requests.count());
    }
    try ch.publish(self.subject, self.address(id), bytes);
    self.afterUpload(id, &request);
    return id;
}

fn append(self: *Transport, id: u64, bytes: []const u8, fin: bool) Error!u64 {
    const req = self.requests.getPtr(id) orelse return error.Closed;
    try req.append(self.channel, self.address(id), bytes, fin);
    self.afterUpload(id, req);
    return id;
}

fn address(self: *const Transport, handle: u64) Subject {
    return self.channel.inbox.response(self.token, handle);
}

/// The Worker installs its return mapping after sendStream returns, so even
/// local completion is reported through receive(). No business ACK is invented.
fn afterUpload(self: *Transport, id: u64, req: *const Request) void {
    switch (req.completion()) {
        .waiting => {},
        .retire => self.remove(id, .local),
        .local_fin => {
            self.completed.putAssumeCapacityNoClobber(id, {});
            self.mark(true);
        },
    }
}

/// Disconnects can affect every active stream. Pop one dense entry per event
/// without rescanning the hash table or replaying work on a new connection.
fn disconnectOne(self: *Transport) ?Recv {
    if (self.pushes.disconnectOne(self.channel)) |reset| return reset;
    const entry = self.requests.pop() orelse {
        self.draining = false;
        self.notifyIfReady();
        return null;
    };
    var req = entry.value;
    req.clear(self.channel);
    self.channel.release();
    return failure(entry.key, req.failureKind());
}

pub fn receiveImpl(self: *Transport) ?api.Receive {
    if (self.draining) {
        if (self.disconnectOne()) |failure_event| return .{ .event = failure_event };
    }
    while (true) {
        // A binding or STOP may have completed a one-way upload.
        if (self.completed.count() != 0) {
            const id = self.completed.keys()[self.completed.count() - 1];
            self.remove(id, .local);
            return .{ .event = .{ .stream_id = id, .data = &.{}, .is_fin = true } };
        }
        const msg = self.inbox.pop() orelse break;
        const result = switch (msg.address.destination) {
            .response => |r| self.response(msg, r.handle),
            .push => |id| self.pushes.accept(self.channel, id, msg),
        };
        if (result) |value| {
            var event = value;
            event.token = @intFromPtr(msg);
            return .{ .event = event };
        }
        msg.release();
    }
    // A maintenance timer and the inbox wakeup can run in either order in
    // one I/O turn. Consume queued DATA before expiring the push it belongs to.
    if (self.pushes.expireOne(self.channel)) |reset| return .{ .event = reset };
    self.mark(false);
    return null;
}

fn response(self: *Transport, msg: *Message, id: u64) ?Recv {
    const ch = self.channel;
    if (msg.payload.noResponders()) {
        ch.no_responders +|= 1;
        return if (self.requests.contains(id)) self.fail(id, .local) else null;
    }

    const data = msg.payload.data();
    const reply = msg.payload.reply();
    const signal = msg.address.destination.response.signal;
    const req = self.requests.getPtr(id) orelse {
        // Late binding after local cancellation. Only a validated private
        // subject may receive the empty cancellation message.
        if (signal == .frame and data.len == 0 and reply != null) {
            const target = Subject.private(ch.client.config.prefix, reply.?) orelse return null;
            ch.publish(target, null, &.{}) catch {};
        }
        return null;
    };

    switch (signal) {
        .reset => return self.fail(id, .local),
        .stop => {
            if (data.len != 0 or reply != null) return self.fail(id, .local);
            if (!req.stop(ch)) return null;
            self.afterUpload(id, req);
            return .{ .stream_id = id, .kind = .stop_sending, .data = &.{}, .is_fin = false };
        },
        .frame => {},
    }

    if (data.len == 0) {
        const raw = reply orelse return self.fail(id, .cancel);
        const dest = Subject.private(ch.client.config.prefix, raw) orelse return self.fail(id, .cancel);
        req.bind(ch, self.address(id), dest) catch return self.fail(id, .cancel);
        self.afterUpload(id, req);
        return null;
    }

    if (reply != null) return self.fail(id, .cancel);
    const frame = protocol.codec.parseExactFrame(data) catch return self.fail(id, .cancel);
    req.acceptResponse(frame.header) catch return self.fail(id, .cancel);
    if (req.completion() == .retire) self.remove(id, .local);
    return .{ .stream_id = id, .data = data, .is_fin = frame.header.isLast() };
}

const Removal = enum { local, cancel };

fn fail(self: *Transport, id: u64, removal: Removal) Recv {
    const kind = self.requests.getPtr(id).?.failureKind();
    self.remove(id, removal);
    return failure(id, kind);
}

fn failure(id: u64, kind: api.RecvKind) Recv {
    return .{ .stream_id = id, .is_fin = true, .data = &.{}, .kind = kind };
}

pub fn releaseRecvImpl(self: *Transport, recv: Recv) void {
    self.pushes.report = null;
    if (recv.token != 0) {
        const msg: *Message = @ptrFromInt(recv.token);
        msg.release();
    }
}

fn remove(self: *Transport, id: u64, removal: Removal) void {
    var removed = self.requests.fetchSwapRemove(id) orelse return;
    if (removed.value.response == .none) _ = self.completed.swapRemove(id);
    const ch = self.channel;
    ch.release();
    removed.value.clear(ch);
    if (removal == .cancel and !self.draining) {
        if (removed.value.target) |addr| ch.publish(addr, null, &.{}) catch {};
    }
}

pub fn invalidateStreamImpl(self: *Transport, stream: api.StreamHandle) void {
    const id = std.math.cast(u64, stream) orelse return;
    if (Channel.isPush(id)) return self.pushes.invalidate(self.channel, id);
    self.remove(id, .cancel);
}

pub fn deinit(self: *Transport) void {
    const ch = self.channel;
    const allocator = ch.client.allocator;
    self.lost();
    self.mark(false);
    self.pushes.deinit(ch);
    for (self.requests.values()) |*req| req.clear(ch);
    ch.active -= self.requests.count();
    self.requests.deinit(allocator);
    self.completed.deinit(allocator);
    self.* = .{ .channel = ch, .token = self.token, .subject = self.subject };
}
