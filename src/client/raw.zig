//! Raw QUIC adapter. No callback depends on the C facade or the WebSocket adapter.
const std = @import("std");
const xev = @import("xev");
const quic = @import("../quic/mod.zig");
const AsyncClient = @import("../reactor/mod.zig").client.AsyncClient;
const Session = @import("session.zig").Session;
const Connection = quic.connection.Connection;
const Event = quic.c.CallbackEvent;
extern fn lyune_init_tls_providers() c_int;

pub const Raw = struct {
    session: *Session,
    loop: xev.Loop,
    io: AsyncClient,
    handle: ?quic.c.QuicCnx = null,
    ca_path: [:0]u8,

    // Both the event loop and the session have stable callback addresses.
    pub fn init(self: *Raw, session: *Session, ip: []const u8, port: u16, sni: [:0]const u8, ca: [:0]const u8) !void {
        if (sni.len == 0 or ca.len == 0 or port == 0) return error.InvalidEndpoint;
        const addr = try std.Io.net.IpAddress.parseIp4(ip, port);
        if (lyune_init_tls_providers() != 0) return error.TlsInitFailed;
        self.loop = try xev.Loop.init(.{});
        errdefer self.loop.deinit();
        self.session = session;
        const allocator = session.allocator;
        self.ca_path = try allocator.dupeSentinel(u8, ca, 0);
        errdefer allocator.free(self.ca_path);
        self.io = try AsyncClient.init(allocator, .{ .base = .{
            .max_connections = 1,
            .root_cert_file = self.ca_path,
            .verify_cert = true,
        } }, &self.loop);
        errdefer self.io.deinit();
        quic.c.c.picoquic_set_client_cert_verification_policy(self.io.endpoint.getContext(), 1);
        self.handle = null;
        self.io.setCallbacks(self, onReady, onData, onClose);
        self.io.setStreamControlCallback(onControl);
        self.io.start();
        self.handle = try self.io.connectAddress(addr, sni, null);
    }

    pub fn deinit(self: *Raw) void {
        if (self.handle) |handle| {
            var conn = Connection.fromRaw(handle);
            conn.close();
            self.io.flush();
        }
        const allocator = self.io.allocator;
        self.io.deinit();
        self.loop.deinit();
        allocator.free(self.ca_path);
    }

    pub fn poll(self: *Raw) !void {
        try self.loop.run(.no_wait);
    }

    pub fn request(self: *Raw, id: u64, data: []const u8) !void {
        var conn = Connection.fromRaw(self.handle orelse return error.ConnectionClosed);
        try conn.streamWrite(id, data, true);
        self.io.flush();
    }

    pub fn cancel(self: *Raw, id: u64) void {
        var conn = Connection.fromRaw(self.handle orelse return);
        conn.discardStream(id);
        self.io.flush();
    }

    fn fromContext(ctx: ?*anyopaque) *Raw {
        return @ptrCast(@alignCast(ctx.?));
    }

    fn onReady(ctx: ?*anyopaque, _: *Connection) void {
        const session = fromContext(ctx).session;
        if (session.state == .connecting) session.state = .ready;
    }

    fn onData(ctx: ?*anyopaque, conn: *Connection, id: u64, data: []const u8, fin: bool) void {
        const session = fromContext(ctx).session;
        if (session.state == .failed) return;
        const action = session.receive(id, data, fin) catch |err| return session.fail(err);
        if (action == .finish_push) conn.streamWrite(id, &.{}, true) catch |err| session.fail(err);
    }

    fn onControl(ctx: ?*anyopaque, conn: *Connection, id: u64, event: Event) void {
        const session = fromContext(ctx).session;
        if (session.state == .failed) return;
        switch (event) {
            .stream_reset => {
                const code = quic.c.c.picoquic_get_remote_stream_error(conn.inner, id);
                session.reset(id, code) catch |err| session.fail(err);
            },
            .stop_sending => {
                session.stop(id);
                conn.closeStream(id);
            },
            else => {},
        }
    }

    fn onClose(ctx: ?*anyopaque, conn: *Connection, _: Event) void {
        const self = fromContext(ctx);
        self.handle = null;
        const local = quic.c.c.picoquic_get_local_error(conn.inner);
        const remote = quic.c.c.picoquic_get_remote_error(conn.inner);
        self.session.fail(if (self.session.state == .ready) error.ConnectionClosed else handshakeError(local, remote));
    }
};

fn handshakeError(local: u64, remote: u64) anyerror {
    if ((local >= 0x100 and local <= 0x1ff) or (remote >= 0x100 and remote <= 0x1ff))
        return error.TlsHandshakeFailed;
    if (local == quic.c.c.PICOQUIC_ERROR_HANDSHAKE_TIMEOUT) return error.QuicConnectTimeout;
    return error.HandshakeFailed;
}
