const std = @import("std");
const frame = @import("../protocol/frame.zig");
const codec = @import("../protocol/codec.zig");
const envelope = @import("../wss/envelope.zig");
const session = @import("session.zig");
const Raw = @import("raw.zig").Raw;

pub const Client = struct {
    session: session.Session,
    raw: ?*Raw = null,
    ready: bool = false,
    failure: ?anyerror = null,
    events: std.ArrayList(session.Message) = .empty,
    queued_bytes: usize = 0,
    scratch: [frame.MAX_FRAME_SIZE]u8 = undefined,

    pub fn init(allocator: std.mem.Allocator) Client {
        return .{ .session = .{ .allocator = allocator } };
    }

    pub fn connect(self: *Client, ip: []const u8, port: u16, sni: [:0]const u8, ca: [:0]const u8) !void {
        const a = self.session.allocator;
        const raw = try a.create(Raw);
        errdefer a.destroy(raw);
        self.raw = raw;
        errdefer self.raw = null;
        try raw.init(self, ip, port, sni, ca);
    }

    pub fn deinit(self: *Client) void {
        const a = self.session.allocator;
        if (self.raw) |raw| {
            raw.deinit();
            a.destroy(raw);
        }
        for (self.events.items) |event| a.free(event.data);
        self.events.deinit(a);
        self.session.deinit();
    }

    pub fn fail(self: *Client, err: anyerror) void {
        if (self.failure == null) self.failure = err;
    }

    pub fn request(self: *Client, dest: frame.DestKind, route: frame.RouteId, mode: frame.ResponseMode, data: []const u8) !u64 {
        if (self.failure) |err| return err;
        if (!self.ready) return error.NotConnected;
        if (dest != .gateway and dest != .service) return error.InvalidDestination;
        var enc = codec.FrameEncoder.init(&self.scratch);
        const encoded = try enc.encodeOpen(dest, route, mode, .last(), data);
        const id = try self.session.begin(mode);
        errdefer _ = self.session.remove(id);
        try self.write(id, encoded);
        if (self.raw) |raw| raw.io.flush();
        return id;
    }

    fn write(self: *Client, id: u64, data: []const u8) !void {
        if (self.raw) |raw| return raw.write(id, data);
        try self.queueRecord(.{ .record_type = .stream, .stream_id = id, .payload = data, .fin = true });
    }

    pub fn finishPush(self: *Client, id: u64) !void {
        try self.write(id, &.{});
    }

    pub fn cancel(self: *Client, id: u64) !void {
        if (id & 3 != 0 or !self.session.remove(id)) return;
        if (self.raw) |raw| {
            const handle = raw.handle orelse return;
            var conn = @import("../quic/connection.zig").Connection.fromRaw(handle);
            conn.discardStream(id);
            raw.io.flush();
        } else {
            // 本端已随一次性 OPEN 发 FIN，只需停止对端继续写响应。
            try self.queueRecord(.{ .record_type = .stop, .stream_id = id });
        }
    }

    pub fn reset(self: *Client, id: u64, code: u64) !void {
        if (self.session.remove(id) and id & 3 == 0)
            try self.deliver(.{ .kind = .reset, .id = id, .code = code });
    }

    pub fn feed(self: *Client, bytes: []const u8) !void {
        if (self.raw != null) return error.WrongTransport;
        if (self.failure) |err| return err;
        const record = try envelope.decode(bytes);
        const id = record.stream_id;
        if (id >= 1 << 62 or id & 3 > 1) return error.InvalidStreamId;
        switch (record.record_type) {
            .stream => try self.session.receive(id, record.payload, record.fin, self),
            .reset => try self.reset(id, record.app_error_code),
            .stop => {
                if (self.session.streams.getPtr(id)) |s| s.stopped = true;
                try self.queueRecord(.{ .record_type = .reset, .stream_id = id, .app_error_code = record.app_error_code });
            },
            .ephemeral => try self.deliver(.{ .kind = .ephemeral, .id = 0, .data = record.payload }),
        }
    }

    fn checkQueue(self: *Client, len: usize) !void {
        if (self.events.items.len >= 128 or len > 8 * 1024 * 1024 - self.queued_bytes) return error.EventQueueFull;
    }

    fn queueRecord(self: *Client, r: envelope.Record) !void {
        const a = self.session.allocator;
        const len = envelope.header_size + r.payload.len;
        try self.checkQueue(len);
        const owned = try a.alloc(u8, len);
        errdefer a.free(owned);
        _ = try envelope.encode(owned, r);
        try self.events.append(a, .{ .kind = .wire, .id = r.stream_id, .data = owned });
        self.queued_bytes += len;
    }

    pub fn deliver(self: *Client, m: session.Message) !void {
        const a = self.session.allocator;
        try self.checkQueue(m.data.len);
        var event = m;
        event.data = try a.dupe(u8, m.data);
        errdefer a.free(event.data);
        try self.events.append(a, event);
        self.queued_bytes += event.data.len;
    }
};
