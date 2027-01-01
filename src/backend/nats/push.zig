//! Push identity and framing live separately from outbound requests. A delayed
//! response can never create a backend-originated push.
const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const api = @import("../transport.zig");
const Recv = api.TransportRecv;
const Channel = @import("channel.zig");
const Message = @import("client.zig").Message;
const wire = @import("wire.zig");
const Pushes = @This();

const Stream = struct { handle: u64, seen_ms: i64 };
const Report = struct { handle: u64, subject: wire.Subject };
streams: std.array_hash_map.Auto(wire.Token, Stream) = .empty,
sweep: ?struct { now_ms: i64, remaining: usize } = null,
// Valid only while the Worker borrows the corresponding OPEN.
report: ?Report = null,

pub fn deinit(self: *Pushes, channel: *Channel) void {
    channel.active -= self.streams.count();
    self.streams.deinit(channel.client.allocator);
    self.* = .{};
}

pub fn accept(self: *Pushes, channel: *Channel, id: wire.Token, msg: *Message) ?Recv {
    const frame = protocol.codec.parseExactFrame(msg.payload.data()) catch return self.abort(channel, id);
    const h = frame.header;
    const existing = self.streams.getPtr(id);
    if (h.isOpen() != (existing == null)) return self.abort(channel, id);

    const reply = msg.payload.reply();
    var handle: u64 = undefined;
    if (existing) |stream| {
        if (reply != null) return self.abort(channel, id);
        handle = stream.handle;
        if (h.isLast()) {
            _ = self.streams.swapRemove(id);
            channel.release();
        } else stream.seen_ms = channel.nowMs();
    } else {
        if (!h.isPushOpen()) return null;
        if (h.flags.report != (reply != null)) return null;
        var target: ?wire.Subject = null;
        if (reply) |raw| target = wire.Subject.private(channel.client.config.prefix, raw) orelse return null;
        handle = channel.nextHandle(.push);
        if (!h.isLast()) self.track(channel, id, handle) catch return null;
        if (target) |subject| self.report = .{ .handle = handle, .subject = subject };
    }
    return .{ .stream_id = handle, .peer_initiated = true, .data = frame.bytes, .is_fin = h.isLast() };
}

fn track(self: *Pushes, channel: *Channel, id: wire.Token, handle: u64) api.TransportError!void {
    try channel.acquire();
    errdefer channel.release();
    try self.streams.putNoClobber(channel.client.allocator, id, .{ .handle = handle, .seen_ms = channel.nowMs() });
}

pub fn sendReport(self: *Pushes, channel: *Channel, handle: u64, bytes: []const u8) api.TransportError!void {
    const report = self.report orelse return error.Closed;
    if (report.handle != handle) return error.SendFailed;
    try channel.publish(report.subject, null, bytes);
    self.report = null;
}

fn reset(channel: *Channel, handle: u64) Recv {
    channel.release();
    return .{ .stream_id = handle, .peer_initiated = true, .kind = .stream_reset, .data = &.{}, .is_fin = true };
}

fn abort(self: *Pushes, channel: *Channel, id: wire.Token) ?Recv {
    const entry = self.streams.fetchSwapRemove(id) orelse return null;
    return reset(channel, entry.value.handle);
}

/// Worker rejected a push or expired its delivery state. The handle is local
/// to this route, while incoming messages are keyed by the broker token.
/// A rejected OPEN is normally the last entry, so look there first.
pub fn invalidate(self: *Pushes, channel: *Channel, handle: u64) void {
    if (self.report) |report| {
        if (report.handle == handle) self.report = null;
    }
    var i = self.streams.count();
    while (i != 0) {
        i -= 1;
        if (self.streams.values()[i].handle != handle) continue;
        self.streams.swapRemoveAt(i);
        channel.release();
        return;
    }
}

pub fn disconnectOne(self: *Pushes, channel: *Channel) ?Recv {
    self.sweep = null;
    const entry = self.streams.pop() orelse return null;
    return reset(channel, entry.value.handle);
}

pub fn scheduleSweep(self: *Pushes, now_ms: i64) bool {
    if (self.streams.count() == 0) return false;
    if (self.sweep == null) self.sweep = .{ .now_ms = now_ms, .remaining = self.streams.count() };
    return true;
}

/// The inbox drains before the sweep. New OPENs have a fresh timestamp.
/// Walk backward so swapRemoveAt only moves entries already checked.
pub fn expireOne(self: *Pushes, channel: *Channel) ?Recv {
    const scan = if (self.sweep) |*scan| scan else return null;
    // Queued DATA or a local cancellation may have shortened the array since scheduling.
    scan.remaining = @min(scan.remaining, self.streams.count());
    while (scan.remaining != 0) {
        scan.remaining -= 1;
        const stream = self.streams.values()[scan.remaining];
        if (scan.now_ms -| stream.seen_ms < channel.client.config.idle_timeout_ms) continue;
        self.streams.swapRemoveAt(scan.remaining);
        return reset(channel, stream.handle);
    }
    self.sweep = null;
    return null;
}
