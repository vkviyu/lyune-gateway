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
    transport: union(enum) { raw: *Raw, wss },
    scratch: [frame.MAX_FRAME_SIZE]u8 = undefined,

    pub fn initWss(allocator: std.mem.Allocator) Client {
        return .{ .session = .{ .allocator = allocator, .state = .ready }, .transport = .wss };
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

    pub fn request(self: *Client, dest: frame.DestKind, route: frame.RouteId, mode: frame.ResponseMode, data: []const u8) !u64 {
        if (!try self.session.ready()) return error.NotConnected;
        if (dest != .gateway and dest != .service) return error.InvalidDestination;
        var encoder = protocol.codec.FrameEncoder.init(&self.scratch);
        const encoded = try encoder.encodeOpen(dest, route, mode, .last(), data);
        const id = try self.session.begin(mode);
        errdefer _ = self.session.remove(id);
        switch (self.transport) {
            .raw => |raw| try raw.request(id, encoded),
            .wss => try wss.write(&self.session, id, encoded),
        }
        return id;
    }

    pub fn cancel(self: *Client, id: u64) !void {
        if (id & 3 != 0 or !self.session.remove(id)) return;
        switch (self.transport) {
            .raw => |raw| raw.cancel(id),
            .wss => try wss.cancel(&self.session, id),
        }
    }

    pub fn feed(self: *Client, bytes: []const u8) !void {
        if (self.transport != .wss) return error.WrongTransport;
        _ = try self.session.ready();
        try wss.feed(&self.session, bytes);
    }

    pub fn peek(self: *const Client) ?events.Message {
        return self.session.events.peek();
    }

    pub fn pop(self: *Client) void {
        self.session.events.pop(self.session.allocator);
    }
};
