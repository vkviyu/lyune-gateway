//! 客户端可靠交换。每条流独立组装，到 FIN 后交付完整业务消息。
const std = @import("std");
const frame = @import("../protocol/frame.zig");
const codec = @import("../protocol/codec.zig");
const body = @import("../protocol/body.zig");

pub const max_streams = 64;
pub const max_exchange_bytes = 256 * 1024;

pub const Kind = enum(u32) { response = 1, push, rejected, reset, wire, accepted, ephemeral };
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

const Stream = struct {
    mode: frame.ResponseMode,
    bytes: std.ArrayList(u8) = .empty,
    stopped: bool = false,
};

pub const Session = struct {
    allocator: std.mem.Allocator,
    streams: std.AutoHashMapUnmanaged(u64, Stream) = .empty,
    next_id: u64 = 0,

    pub fn deinit(self: *Session) void {
        var it = self.streams.valueIterator();
        while (it.next()) |s| s.bytes.deinit(self.allocator);
        self.streams.deinit(self.allocator);
    }

    pub fn begin(self: *Session, mode: frame.ResponseMode) !u64 {
        const id = self.next_id;
        if (id >= 1 << 62) return error.StreamIdExhausted;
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

    // Callback 使用的消息只在 receive 调用期间有效。FIN 与带 EOF 的帧可以分两次到。
    pub fn receive(self: *Session, id: u64, data: []const u8, fin: bool, sink: anytype) !void {
        if (id >= 1 << 62 or id & 3 > 1) return error.InvalidStreamId;
        const push = id & 3 == 1;
        const s = self.streams.getPtr(id) orelse blk: {
            if (!push) {
                if (id < self.next_id) return; // 已主动取消的请求可能仍有在途字节。
                return error.UnknownStream;
            }
            break :blk try self.add(id, .none);
        };
        if (data.len > max_exchange_bytes - s.bytes.items.len) return error.ExchangeTooLarge;
        try s.bytes.appendSlice(self.allocator, data);
        if (!fin) return;
        defer _ = self.remove(id);

        if (!push and s.mode == .none and s.bytes.items.len == 0) {
            return sink.deliver(.{ .kind = .accepted, .id = id });
        }
        const message = try decode(id, s.bytes.items, push);
        if (!push and s.mode == .none and message.kind != .rejected) return error.UnexpectedResponse;
        try sink.deliver(message);
        if (push and !s.stopped) try sink.finishPush(id);
    }
};

// FrameScanner 校验帧边界。把 OPEN 和后续 DATA 的 body 原地拼接，省去一份重组缓冲。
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
