//! The application-facing client encodes operations once. Each transport
//! owns its I/O and delivers events to the same logical session.
const std = @import("std");
const protocol = @import("../protocol/mod.zig");
const frame = protocol.frame;
const events = @import("events.zig");
const Session = @import("session.zig").Session;
const Raw = @import("raw.zig").Raw;
const wss = @import("wss.zig");

pub const Client = struct {
    session: Session,
    transport: union(enum) { raw: *Raw, wss: wss.State },
    scratch: [frame.MAX_FRAME_SIZE]u8 = undefined,

    pub fn initWss(allocator: std.mem.Allocator) Client {
        return .{ .session = .{ .allocator = allocator, .state = .ready }, .transport = .{ .wss = .{} } };
    }

    /// Raw callbacks borrow the session. The client must stay at this address.
    pub fn initRaw(self: *Client, allocator: std.mem.Allocator, ip: []const u8, port: u16, sni: [:0]const u8, ca: [:0]const u8) !void {
        const raw = try allocator.create(Raw);
        errdefer allocator.destroy(raw);
        self.* = .{ .session = .{ .allocator = allocator }, .transport = .{ .raw = raw } };
        errdefer self.session.deinit();
        try raw.init(&self.session, ip, port, sni, ca);
    }

    pub fn deinit(self: *Client) void {
        if (self.transport == .raw) {
            const raw = self.transport.raw;
            raw.deinit();
            self.session.allocator.destroy(raw);
        }
        self.session.deinit();
    }

    pub fn poll(self: *Client) !bool {
        if (self.session.state != .failed and self.transport == .raw) {
            self.transport.raw.poll() catch |err| self.fail(err);
        }
        return self.session.ready();
    }

    pub fn fail(self: *Client, err: anyerror) void {
        self.session.fail(err);
    }

    /// A single OPEN request with an aggregated response.
    pub fn request(self: *Client, dest: frame.DestKind, route: frame.RouteId, mode: frame.ResponseMode, data: []const u8) !u64 {
        if (dest != .gateway and dest != .service) return error.InvalidDestination;
        return self.open(dest, route, mode, data, true, false);
    }

    /// The protocol owns the response mode for gateway controls.
    pub fn control(self: *Client, kind: frame.ControlType, data: []const u8) !u64 {
        const mode = kind.clientRequestMode() orelse return error.InvalidClientControl;
        return self.request(.gateway, .init(0, @intFromEnum(kind)), mode, data);
    }

    pub fn authenticate(self: *Client, credentials: []const u8) !u64 {
        return self.control(.auth_request, credentials);
    }

    pub fn ping(self: *Client, payload: []const u8) !u64 {
        return self.control(.ping, payload);
    }

    /// Incremental response events. Set final on OPEN for server streaming.
    pub fn openStream(self: *Client, route: frame.RouteId, mode: frame.ResponseMode, first: []const u8, final: bool) !u64 {
        return self.open(.service, route, mode, first, final, true);
    }

    fn open(self: *Client, dest: frame.DestKind, route: frame.RouteId, mode: frame.ResponseMode, first: []const u8, final: bool, incremental: bool) !u64 {
        if (!try self.session.ready()) return error.NotConnected;
        var encoder = protocol.codec.FrameEncoder.init(&self.scratch);
        const bytes = try encoder.encodeOpen(dest, route, mode, .{ .eof = final }, first);
        const id = try self.session.begin(mode, incremental, final);
        errdefer _ = self.session.remove(id);
        try self.write(id, bytes, final);
        return id;
    }

    pub fn writeStream(self: *Client, id: u64, data: []const u8, final: bool) !void {
        if (!try self.session.ready()) return error.NotConnected;
        try self.session.checkWrite(id);
        var encoder = protocol.codec.FrameEncoder.init(&self.scratch);
        const bytes = try encoder.encodeData(.{ .eof = final }, data);
        try self.write(id, bytes, final);
        if (final) self.session.finishUpload(id);
    }

    fn write(self: *Client, id: u64, bytes: []const u8, final: bool) !void {
        switch (self.transport) {
            .raw => |raw| try raw.write(id, bytes, final),
            .wss => try wss.write(&self.session, id, bytes, final),
        }
    }

    pub fn streamPushes(self: *Client, enabled: bool) void {
        self.session.stream_pushes = enabled;
    }

    pub fn bindChannel(self: *Client, channel: u8, group: u64) !u64 {
        var buf: [protocol.body.ChannelBinding.SIZE]u8 = undefined;
        _ = try protocol.body.ChannelBinding.encode(&buf, channel, group);
        return self.control(.bind_channel, &buf);
    }

    pub fn unbindChannel(self: *Client, channel: u8) !u64 {
        _ = try protocol.body.decodeChannel(&.{channel});
        return self.control(.unbind_channel, &.{channel});
    }

    pub fn sendDatagram(self: *Client, channel: u8, data: []const u8) !void {
        if (!try self.session.ready()) return error.NotConnected;
        if (data.len > Raw.max_datagram_bytes - protocol.datagram.header_size) return error.DatagramTooLarge;
        const bytes = try protocol.datagram.encode(&self.scratch, channel, data);
        switch (self.transport) {
            .raw => |raw| try raw.datagram(bytes),
            .wss => try wss.datagram(&self.session, bytes),
        }
    }

    pub fn cancel(self: *Client, id: u64) !void {
        const action = self.session.cancelAction(id);
        if (action == .none) return;
        switch (self.transport) {
            .raw => |raw| raw.cancel(id),
            .wss => try wss.apply(&self.session, id, action),
        }
        _ = self.session.remove(id);
    }

    pub fn feed(self: *Client, bytes: []const u8) !void {
        if (self.transport != .wss) return error.WrongTransport;
        _ = try self.session.ready();
        try wss.feed(&self.transport.wss, &self.session, bytes);
    }

    pub fn peek(self: *const Client) ?events.Message {
        return self.session.events.peek();
    }

    pub fn pop(self: *Client) void {
        self.session.events.pop(self.session.allocator);
    }
};
