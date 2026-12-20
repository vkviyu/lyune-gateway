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
const Request = Channel.Request;
const Subject = wire.Subject;
const Transport = @This();

channel: *Channel,
token: wire.Token,
subject: Subject,
ready: ?struct { cb: api.ResolveCallback, ctx: ?*anyopaque } = null,
requests: std.AutoHashMapUnmanaged(u64, Request) = .empty,
pushes: Pushes = .{},
inbox: @import("queue.zig").Fifo(Message) = .{},
completed: std.ArrayList(u64) = .empty,
sweep: ?i64 = null,
disconnected: bool = false,
pending: bool = false,

pub fn asTransport(self: *Transport) api.BackendTransport {
    return api.BackendTransport.init(Transport, self);
}

pub fn resolveImpl(self: *Transport, _: api.RouteId, cb: ?api.ResolveCallback, ctx: ?*anyopaque) void {
    const on_ready = cb orelse return;
    if (self.channel.session != null) return on_ready(ctx, null);
    self.ready = .{ .cb = on_ready, .ctx = ctx };
}

pub fn connected(self: *Transport) void {
    if (self.ready) |notify| {
        self.ready = null;
        notify.cb(notify.ctx, null);
    }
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
    self.disconnected = self.requests.count() != 0 or self.pushes.streams.count() != 0;
    self.mark(self.disconnected);
}

pub fn maintain(self: *Transport, now_ms: i64) void {
    if (self.pushes.streams.count() == 0) return;
    self.sweep = now_ms;
    self.mark(true);
}

pub fn sendStreamImpl(self: *Transport, _: api.RouteId, handle: ?u64, bytes: []const u8, fin: bool) Error!u64 {
    if (self.disconnected or self.channel.session == null) return error.ConnectionFailed;
    if (bytes.len == 0) {
        // Native QUIC may half-close without an application EOF. Preserve the
        // distinction from both cancellation and a successful empty DATA.
        const id = handle orelse return error.SendFailed;
        if (!fin or id & 1 != 0) return error.SendFailed;
        return self.append(id, bytes, true);
    }
    const frame = protocol.codec.parseExactFrame(bytes) catch return error.SendFailed;
    const header = frame.header;
    if (header.isLast() != fin or header.isOpen() != (handle == null)) return error.SendFailed;
    if (handle) |id| {
        if (id & 1 != 0) {
            const report = self.pushes.report orelse return error.Closed;
            if (report.handle != id or !fin) return error.SendFailed;
            try self.channel.publish(report.subject, null, bytes);
            self.pushes.report = null;
            return id;
        }
        return self.append(id, bytes, fin);
    }

    const ch = self.channel;
    if (ch.active >= ch.client.config.max_inflight) {
        ch.rejected +|= 1;
        return error.SendFailed;
    }
    const id = ch.nextHandle(false);
    try self.requests.putNoClobber(ch.client.allocator, id, .{
        .one_way = header.response_mode == .none,
        .request_done = fin,
    });
    ch.active += 1;
    errdefer self.remove(id, true);
    try ch.publish(self.subject, self.address(id), bytes);
    try self.afterUpload(id, self.requests.getPtr(id).?);
    return id;
}

fn append(self: *Transport, id: u64, bytes: []const u8, fin: bool) Error!u64 {
    const req = self.requests.getPtr(id) orelse return error.Closed;
    try req.append(self.channel, self.address(id), bytes, fin);
    try self.afterUpload(id, req);
    return id;
}

fn address(self: *const Transport, handle: u64) Subject {
    return self.channel.inbox.response(self.token, handle);
}

/// The Worker installs its return mapping after sendStream returns, so even
/// local completion is reported through receive(). No business ACK is invented.
fn afterUpload(self: *Transport, id: u64, req: *const Request) Error!void {
    if (!req.request_done or req.parts.first != null) return;
    if (req.response_done) return self.remove(id, false);
    if (req.one_way) {
        try self.completed.append(self.channel.client.allocator, id);
        self.mark(true);
    }
}

pub fn receiveImpl(self: *Transport) Error!?Recv {
    if (self.disconnected) {
        if (self.pushes.retireOne(self.channel, null)) |reset| return reset;
        var keys = self.requests.keyIterator();
        if (keys.next()) |key| return self.fail(key.*, false);
        self.disconnected = false;
    }
    if (self.sweep) |now| {
        if (self.pushes.retireOne(self.channel, now)) |reset| return reset;
        self.sweep = null;
    }
    while (true) {
        // A binding or STOP may have completed a one-way upload.
        while (self.completed.pop()) |id| {
            if (!self.requests.contains(id)) continue;
            self.remove(id, false);
            return .{ .stream_id = id, .data = &.{}, .is_fin = true };
        }
        const msg = self.inbox.pop() orelse break;
        const result = switch (msg.address.destination) {
            .response => |r| self.response(msg, r.handle),
            .push => |id| self.pushes.accept(self.channel, id, msg),
        };
        if (result) |value| {
            var event = value;
            event.token = @intFromPtr(msg);
            return event;
        }
        self.pushes.report = null;
        msg.release();
    }
    self.mark(false);
    return null;
}

fn response(self: *Transport, msg: *Message, id: u64) ?Recv {
    const ch = self.channel;
    const data = msg.data();
    const signal = msg.address.destination.response.signal;
    const target = if (msg.reply()) |raw| Subject.private(ch.client.config.prefix, raw) else null;
    if (msg.noResponders()) {
        ch.no_responders +|= 1;
        return if (self.requests.contains(id)) self.fail(id, false) else null;
    }
    const req = self.requests.getPtr(id) orelse {
        // A client may have left before the service accepted its OPEN.
        if (signal == .frame and data.len == 0 and target != null)
            ch.publish(target.?, null, &.{}) catch {};
        return null;
    };
    if (signal != .frame) {
        if (signal == .reset or data.len != 0 or msg.reply() != null) return self.fail(id, false);
        if (req.request_done and req.parts.first == null) return null;
        req.clear(ch);
        req.request_done = true;
        self.afterUpload(id, req) catch return self.fail(id, true);
        return .{ .stream_id = id, .kind = .stop_sending, .data = &.{}, .is_fin = false };
    }
    if (data.len == 0) {
        const dest = target orelse return self.fail(id, true);
        req.bind(ch, self.address(id), dest) catch return self.fail(id, true);
        self.afterUpload(id, req) catch return self.fail(id, true);
        return null;
    }
    // An unbound live upload cannot accept a response: that could retire
    // the Worker's mapping while DATA is still waiting for a destination.
    if (req.target == null and (!req.request_done or req.parts.first != null)) return self.fail(id, true);
    if (msg.reply() != null or req.one_way or req.response_done) return self.fail(id, true);
    const h = (protocol.codec.parseExactFrame(data) catch return self.fail(id, true)).header;
    if (h.isOpen() == req.response_started) return self.fail(id, true);
    if (h.isOpen() and (h.response_mode != .none or
        (h.dest_kind != .service and h.dest_kind != .gateway))) return self.fail(id, true);
    req.response_started = true;
    req.response_done = h.isLast();
    if (req.response_done and req.request_done and req.parts.first == null) self.remove(id, false);
    return .{ .stream_id = id, .data = data, .is_fin = h.isLast() };
}

fn fail(self: *Transport, id: u64, cancel: bool) Recv {
    const started = self.requests.getPtr(id).?.response_started;
    self.remove(id, cancel);
    return .{
        .stream_id = id,
        .is_fin = true,
        .data = &.{},
        .kind = if (started) .stream_reset else .unavailable,
    };
}

pub fn releaseRecvImpl(self: *Transport, recv: Recv) void {
    self.pushes.report = null;
    if (recv.token != 0) {
        const msg: *Message = @ptrFromInt(recv.token);
        msg.release();
    }
}

fn remove(self: *Transport, id: u64, cancel: bool) void {
    var removed = self.requests.fetchRemove(id) orelse return;
    const ch = self.channel;
    ch.active -= 1;
    removed.value.clear(ch);
    if (cancel and !self.disconnected) {
        if (removed.value.target) |addr| ch.publish(addr, null, &.{}) catch {};
    }
}

pub fn invalidateStreamImpl(self: *Transport, id: u64) void {
    self.remove(id, true);
}

pub fn closeImpl(self: *Transport) void {
    const ch = self.channel;
    const allocator = ch.client.allocator;
    self.lost();
    self.mark(false);
    self.pushes.deinit(ch);
    var it = self.requests.valueIterator();
    while (it.next()) |req| req.clear(ch);
    ch.active -= self.requests.count();
    self.requests.deinit(allocator);
    self.completed.deinit(allocator);
    self.* = .{ .channel = ch, .token = self.token, .subject = self.subject };
}

const test_session = "0123456789abcdef0123456789abcdef".*;

/// Hold the writer stopped so limits and FIFO ordering do not depend on scheduling.
fn testChannel(pending: *usize) Channel {
    return .{
        .client = .{
            .allocator = std.testing.allocator,
            .io = std.testing.io,
            .notify = undefined,
            .config = .{
                .name = "test",
                .servers = &.{"nats://localhost:4222"},
                .prefix = "test",
                .connect_timeout_ms = 100,
                .reconnect_wait_ms = 100,
                .idle_timeout_ms = 100,
                .max_pending_messages = 4,
                .max_pending_bytes = 256,
                .max_inflight = 2,
            },
            .inbound = .{ .session = test_session },
            .max_payload = protocol.frame.MAX_FRAME_SIZE,
        },
        .inbox = Subject.inbox("test", test_session),
        .session = test_session,
        .pending_routes = pending,
    };
}

fn testTransport(channel: *Channel) Transport {
    return .{ .channel = channel, .token = test_session, .subject = Subject.init("test.req.0.1.0", .{}) };
}

test "binding releases upload chunks exactly once and preserves FIFO and raw FIN" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.closeImpl();
    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .required, .{}, "head");
    const id = try tr.sendStreamImpl(.{}, null, open, false);
    for ([_][]const u8{ "one", "two" }) |chunk| {
        const part = try encoder.encodeData(.{}, chunk);
        _ = try tr.sendStreamImpl(.{}, id, part, false);
    }
    _ = try tr.sendStreamImpl(.{}, id, &.{}, true);
    try t.expectEqual(3, ch.waiting.messages);
    try t.expectEqual(1, ch.client.tx.messages);
    const req = tr.requests.getPtr(id).?;
    const dest = Subject.init("test.in.{s}.{s}", .{ test_session, test_session });
    try req.bind(&ch, tr.address(id), dest);
    try t.expectEqual(0, ch.waiting.messages);
    try t.expectEqual(0, ch.waiting.bytes);
    try t.expectEqual(4, ch.client.tx.messages);
    try t.expectError(error.SendFailed, req.bind(&ch, tr.address(id), dest));
    var item = ch.client.outbound.first.?;
    try t.expectEqualStrings(tr.subject.text(), item.subject.text());
    for ([_][]const u8{ "one", "two" }) |chunk| {
        item = item.next.?;
        try t.expectEqualStrings(dest.text(), item.subject.text());
        try t.expectEqualStrings(chunk, (try protocol.codec.parseExactFrame(item.bytes)).body);
    }
    try t.expectEqual(0, item.next.?.bytes.len);
    try t.expect(item.next.?.reply != null);
    // A full producer queue must still allow local invalidation and release.
    tr.invalidateStreamImpl(id);
    try t.expectEqual(0, ch.active);
}

test "separate routes share waiting limits and never send a stale generation" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var first = testTransport(&ch);
    defer first.closeImpl();
    var second = testTransport(&ch);
    defer second.closeImpl();
    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .required, .{}, "head");
    const a = try first.sendStreamImpl(.{}, null, open, false);
    const b = try second.sendStreamImpl(.{}, null, open, false);
    try t.expectError(error.SendFailed, first.sendStreamImpl(.{}, null, open, false));
    ch.client.config.max_pending_messages = 1;
    const part = try encoder.encodeData(.{}, "data");
    _ = try first.sendStreamImpl(.{}, a, part, false);
    try t.expectError(error.SendFailed, second.sendStreamImpl(.{}, b, part, false));
    first.invalidateStreamImpl(a);
    try t.expectEqual(0, ch.waiting.bytes);
    _ = try second.sendStreamImpl(.{}, b, part, false);
    second.lost();
    try t.expectEqual(1, pending);
    try t.expectEqual(.unavailable, (try second.receiveImpl()).?.kind);
    try t.expect(try second.receiveImpl() == null);
    try t.expectEqual(0, pending);
    try t.expectEqual(0, ch.waiting.messages);
    ch.client.inbound.session = "ffffffffffffffffffffffffffffffff".*;
    try t.expectError(error.ConnectionFailed, ch.publish(first.subject, null, "late"));
    ch.client.inbound.session = null;
    try t.expectError(error.ConnectionFailed, ch.publish(first.subject, null, "offline"));
}

test "one-way completion is local and an over-budget OPEN has no side effects" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.closeImpl();
    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .none, .{ .eof = true }, "presence");
    ch.client.config.max_pending_bytes = @intCast(open.len - 1);
    try t.expectError(error.SendFailed, tr.sendStreamImpl(.{}, null, open, true));
    try t.expectEqual(0, ch.active);
    try t.expectEqual(0, pending);
    ch.client.config.max_pending_bytes = @intCast(open.len);
    const id = try tr.sendStreamImpl(.{}, null, open, true);
    const event = (try tr.receiveImpl()).?;
    try t.expectEqual(id, event.stream_id);
    try t.expect(event.is_fin and event.data.len == 0);
    try t.expect(try tr.receiveImpl() == null);
    try t.expectEqual(0, ch.active);
    try t.expectEqual(0, pending);
}
