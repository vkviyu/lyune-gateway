//! Push identity and framing live separately from outbound requests. A delayed
//! response can never create a backend-originated push.
const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const Recv = @import("../transport.zig").TransportRecv;
const Channel = @import("channel.zig");
const Message = @import("client.zig").Message;
const wire = @import("wire.zig");
const Pushes = @This();

const Stream = struct { handle: u64, seen_ms: i64 };
streams: std.AutoHashMapUnmanaged(wire.Token, Stream) = .empty,
// The gateway writes the delivery report synchronously while borrowing OPEN.
report: ?struct { handle: u64, subject: wire.Subject } = null,

pub fn deinit(self: *Pushes, channel: *Channel) void {
    channel.active -= self.streams.count();
    self.streams.deinit(channel.client.allocator);
    self.* = .{};
}

pub fn accept(self: *Pushes, channel: *Channel, id: wire.Token, msg: *Message) ?Recv {
    const frame = protocol.codec.parseExactFrame(msg.data()) catch return self.abort(channel, id);
    const h = frame.header;
    const existing = self.streams.getPtr(id);
    if (h.isOpen() != (existing == null)) return self.abort(channel, id);
    const cfg = channel.client.config;
    const handle = if (existing) |stream| stream.handle else channel.nextHandle(true);
    if (h.isOpen()) {
        if (h.response_mode != .none or h.dest_kind == .service) return null;
        if (h.flags.report) {
            const target = wire.Subject.private(cfg.prefix, msg.reply() orelse return null) orelse return null;
            self.report = .{ .handle = handle, .subject = target };
        } else if (msg.reply() != null) return null;
    } else if (msg.reply() != null) return self.abort(channel, id);

    if (existing) |stream| {
        if (h.isLast()) {
            _ = self.streams.remove(id);
            channel.active -= 1;
        } else stream.seen_ms = channel.nowMs();
    } else if (!h.isLast()) {
        if (channel.active >= cfg.max_inflight) {
            channel.rejected +|= 1;
            return null;
        }
        self.streams.put(channel.client.allocator, id, .{ .handle = handle, .seen_ms = channel.nowMs() }) catch return null;
        channel.active += 1;
    }
    return .{ .stream_id = handle, .peer_initiated = true, .data = frame.bytes, .is_fin = h.isLast() };
}

fn abort(self: *Pushes, channel: *Channel, id: wire.Token) ?Recv {
    const entry = self.streams.fetchRemove(id) orelse return null;
    channel.active -= 1;
    return .{ .stream_id = entry.value.handle, .peer_initiated = true, .kind = .stream_reset, .data = &.{}, .is_fin = true };
}

/// A null time invalidates every stream from the lost connection.
pub fn retireOne(self: *Pushes, channel: *Channel, now: ?i64) ?Recv {
    var it = self.streams.iterator();
    while (it.next()) |entry| {
        if (now) |ms| {
            if (ms -| entry.value_ptr.seen_ms < channel.client.config.idle_timeout_ms) continue;
        }
        return self.abort(channel, entry.key_ptr.*);
    }
    return null;
}
