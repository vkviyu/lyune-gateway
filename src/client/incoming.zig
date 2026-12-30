//! Consume OPEN and DATA frames as soon as the binding supplies them. Only
//! the trailing partial frame and, in buffered mode, the response body survive
//! a callback. EOF completes the application bytes. FIN commits the last event.
const std = @import("std");
const protocol = @import("../protocol/mod.zig");
const frame = protocol.frame;
const StreamType = @import("../session/mod.zig").StreamType;
const codec = protocol.codec;
const events = @import("events.zig");
const Allocator = std.mem.Allocator;
const Incoming = @This();

pub const max_exchange_bytes = 256 * 1024;

incremental: bool,
spill: protocol.framing.Spill = .empty,
body: std.ArrayList(u8) = .empty,
head: ?events.Message = null,
eof: bool = false,
size: usize = 0,

pub fn deinit(self: *Incoming, allocator: Allocator) void {
    self.spill.deinit(allocator);
    self.body.deinit(allocator);
}

pub fn feed(self: *Incoming, allocator: Allocator, queue: *events.Queue, id: u64, mode: frame.ResponseMode, bytes: []const u8, fin: bool) !void {
    if (!self.incremental) {
        if (bytes.len > max_exchange_bytes - self.size) return error.ExchangeTooLarge;
        self.size += bytes.len;
    }
    const one_way = mode == .none and StreamType.fromStreamId(id) == .client_bidi;
    var sink = Sink{ .incoming = self, .allocator = allocator, .queue = queue, .id = id, .one_way = one_way };
    try protocol.framing.drainFrames(Sink, &sink, Sink.receive, &self.spill, allocator, bytes, frame.MAX_FRAME_SIZE);
    if (sink.failure) |err| return err;
    if (!fin) return;
    if (self.spill.items.len != 0) return error.TruncatedExchange;
    var last = self.head orelse {
        if (one_way)
            return queue.push(allocator, .{ .kind = .accepted, .id = id });
        return error.MissingOpen;
    };
    if (!self.eof) return error.TruncatedExchange;
    last.data = self.body.items;
    if (self.incremental and last.kind != .rejected) {
        last.kind = if (last.kind == .push) .push_end else .stream_end;
    }
    if (self.incremental) try reserveEvent(queue, last.data.len);
    try queue.push(allocator, last);
}

// An overflowing exchange needs one error event and up to two WSS control records.
fn reserveEvent(queue: *const events.Queue, len: usize) !void {
    if (queue.count >= events.Queue.capacity - 3 or
        queue.bytes + len + 64 > events.Queue.byte_limit) return error.StreamBufferFull;
}

const Sink = struct {
    incoming: *Incoming,
    allocator: Allocator,
    queue: *events.Queue,
    id: u64,
    one_way: bool,
    failure: ?anyerror = null,

    fn receive(self: *Sink, parsed: codec.Frame) bool {
        self.accept(parsed) catch |err| {
            self.failure = err;
            return false;
        };
        return true;
    }

    fn accept(self: *Sink, parsed: codec.Frame) !void {
        const state = self.incoming;
        if (state.eof) return error.UnexpectedFrame;
        var payload = parsed.body;
        if (state.head == null) {
            if (!parsed.header.isOpen()) return error.MissingOpen;
            var head = try decodeOpen(self.id, parsed);
            if (self.one_way and head.kind != .rejected) return error.UnexpectedResponse;
            // Keep only owned state between callbacks, never a slice into the input.
            payload = head.data;
            head.data = &.{};
            state.head = head;
        } else if (parsed.header.frame_type != .data) return error.UnexpectedFrame;
        state.eof = parsed.header.isLast();
        var event = state.head.?;
        if (event.kind == .rejected and !state.eof) return error.UnexpectedFrame;
        if (state.incremental and !state.eof) {
            try reserveEvent(self.queue, payload.len);
            event.kind = if (event.kind == .push) .push_chunk else .chunk;
            event.data = payload;
            return self.queue.push(self.allocator, event);
        }
        try state.body.appendSlice(self.allocator, payload);
    }
};

fn decodeOpen(id: u64, parsed: codec.Frame) !events.Message {
    const h = parsed.header;
    const push = StreamType.fromStreamId(id) == .server_bidi;
    var m = events.Message{ .kind = if (push) .push else .response, .id = id, .dest = h.dest_kind, .route = .init(h.group, h.route_key), .data = parsed.body };
    if (push) {
        if (h.response_mode != .none) return error.UnsupportedPushResponseMode;
        switch (h.dest_kind) {
            .peer, .multicast => {
                const targets = try protocol.body.TargetList.decode(parsed.body);
                m.data = parsed.body[targets.prefixLen()..];
            },
            .gateway => if (!h.isLast() or h.group != 0) return error.InvalidPush,
            .service => return error.InvalidPush,
        }
    } else if (h.controlType()) |ctrl| {
        switch (ctrl) {
            .auth_success => {
                const grant = try protocol.body.AuthGrant.decode(parsed.body);
                m.dest_id = grant.dest_id;
                m.ttl = grant.ttl_seconds;
                m.data = parsed.body[protocol.body.AuthGrant.SIZE..];
            },
            .auth_failure, .gateway_error => m.kind = .rejected,
            else => {},
        }
    }
    return m;
}
