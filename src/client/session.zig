//! Transport-independent exchange assembly. A completed message is copied
//! into the event queue before releasing its stream buffer.
const std = @import("std");
const StreamType = @import("../session/mod.zig").StreamType;
const frame = @import("../protocol/mod.zig").frame;
const codec = @import("../protocol/mod.zig").codec;
const body = @import("../protocol/mod.zig").body;

pub const max_streams = 64;
pub const max_exchange_bytes = 256 * 1024;

const Queue = @import("events.zig").Queue;
const Message = @import("events.zig").Message;

pub const Action = enum { none, finish_push };
const State = union(enum) { connecting, ready, failed: anyerror };

const Stream = struct {
    mode: frame.ResponseMode,
    bytes: std.ArrayList(u8) = .empty,
    stopped: bool = false,
};

pub const Session = struct {
    allocator: std.mem.Allocator,
    events: Queue = .{},
    state: State = .connecting,
    streams: std.AutoHashMapUnmanaged(u64, Stream) = .empty,
    next_id: u64 = 0,

    pub fn deinit(self: *Session) void {
        self.events.deinit(self.allocator);
        var it = self.streams.valueIterator();
        while (it.next()) |s| s.bytes.deinit(self.allocator);
        self.streams.deinit(self.allocator);
    }

    pub fn fail(self: *Session, err: anyerror) void {
        if (self.state != .failed) self.state = .{ .failed = err };
    }

    pub fn ready(self: *const Session) !bool {
        return switch (self.state) {
            .connecting => false,
            .ready => true,
            .failed => |err| err,
        };
    }

    pub fn begin(self: *Session, mode: frame.ResponseMode) !u64 {
        const id = self.next_id;
        if (id >= StreamType.limit) return error.StreamIdExhausted;
        _ = try self.add(id, mode);
        self.next_id += 4;
        return id;
    }

    fn add(self: *Session, id: u64, mode: frame.ResponseMode) !*Stream {
        if (self.streams.count() >= max_streams) return error.TooManyStreams;
        const s = try self.streams.getOrPut(self.allocator, id);
        s.value_ptr.* = .{ .mode = mode };
        return s.value_ptr;
    }

    pub fn remove(self: *Session, id: u64) bool {
        var entry = self.streams.fetchRemove(id) orelse return false;
        entry.value.bytes.deinit(self.allocator);
        return true;
    }

    // STOP only closes the local write direction. The peer may still
    // complete a response, including an authentication rejection.
    pub fn stop(self: *Session, id: u64) void {
        if (self.streams.getPtr(id)) |stream| stream.stopped = true;
    }

    pub fn reset(self: *Session, id: u64, code: u64) !void {
        if (self.remove(id) and id & 3 == 0)
            try self.events.push(self.allocator, .{ .kind = .reset, .id = id, .code = code });
    }

    fn validateStreamId(id: u64) !void {
        if (!StreamType.validBidi(id)) return error.InvalidStreamId;
    }

    /// A frame carrying EOF and the transport FIN can arrive separately.
    pub fn receive(self: *Session, id: u64, data: []const u8, fin: bool) !Action {
        try validateStreamId(id);
        const push = id & 3 == 1;
        const s = self.streams.getPtr(id) orelse blk: {
            if (!push) {
                if (id < self.next_id) return .none; // Late bytes after cancellation.
                return error.UnknownStream;
            }
            break :blk try self.add(id, .none);
        };
        if (data.len > max_exchange_bytes - s.bytes.items.len) return error.ExchangeTooLarge;
        try s.bytes.appendSlice(self.allocator, data);
        if (!fin) return .none;
        defer _ = self.remove(id);

        if (!push and s.mode == .none and s.bytes.items.len == 0) {
            try self.events.push(self.allocator, .{ .kind = .accepted, .id = id });
            return .none;
        }
        const message = try decode(id, s.bytes.items, push);
        if (!push and s.mode == .none and message.kind != .rejected) return error.UnexpectedResponse;
        try self.events.push(self.allocator, message);
        return if (push and !s.stopped) .finish_push else .none;
    }
};

// FrameScanner checks boundaries while OPEN and DATA bodies are compacted in place.
fn decode(id: u64, bytes: []u8, push: bool) !Message {
    var scanner = codec.FrameScanner{ .data = bytes };
    const first = try scanner.next() orelse return error.MissingOpen;
    const h = first.header;
    if (h.frame_type != .open) return error.MissingOpen;
    var m = Message{ .kind = if (push) .push else .response, .id = id, .dest = h.dest_kind, .route = .init(h.group, h.route_key) };
    var payload = first.body;
    if (push) {
        if (h.response_mode != .none) return error.UnsupportedPushResponseMode;
        switch (h.dest_kind) {
            .peer => payload = payload[(try body.TargetList.decode(payload)).prefixLen()..],
            .multicast => {
                if (payload.len < body.GroupBinding.SIZE) return error.TruncatedGroupId;
                payload = payload[body.GroupBinding.SIZE..];
            },
            .gateway => {},
            .service => return error.InvalidPush,
        }
    } else if (h.controlType()) |ctrl| {
        switch (ctrl) {
            .auth_success => {
                const grant = try body.AuthGrant.decode(payload);
                m.dest_id = grant.dest_id;
                m.ttl = grant.ttl_seconds;
                payload = payload[body.AuthGrant.SIZE..];
            },
            .auth_failure, .gateway_error => m.kind = .rejected,
            else => {},
        }
    }
    var len = payload.len;
    std.mem.copyForwards(u8, bytes[0..len], payload);
    var eof = h.flags.eof;
    while (try scanner.next()) |next| {
        if (eof or next.header.frame_type != .data) return error.UnexpectedFrame;
        std.mem.copyForwards(u8, bytes[len..][0..next.body.len], next.body);
        len += next.body.len;
        eof = next.header.flags.eof;
    }
    if (!eof or scanner.remainder().len != 0) return error.TruncatedExchange;
    m.data = bytes[0..len];
    return m;
}
