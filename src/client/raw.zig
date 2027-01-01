//! Raw QUIC adapter. No callback depends on the C facade or the WebSocket adapter.
const std = @import("std");
const xev = @import("xev");
const quic = @import("../quic/mod.zig");
const AsyncClient = @import("../reactor/mod.zig").client.AsyncClient;
const Session = @import("session.zig").Session;
const Connection = quic.connection.Connection;
const Event = quic.c.CallbackEvent;

pub const Raw = struct {
    pub const max_datagram_bytes = 1200;

    session: *Session,
    loop: xev.Loop,
    io: AsyncClient,
    handle: ?quic.c.QuicCnx = null,
    ca_path: [:0]u8,

    // Both the event loop and the session have stable callback addresses.
    pub fn init(self: *Raw, session: *Session, ip: []const u8, port: u16, sni: [:0]const u8, ca: [:0]const u8) !void {
        if (sni.len == 0 or ca.len == 0 or port == 0) return error.InvalidEndpoint;
        const addr = try std.Io.net.IpAddress.parseIp4(ip, port);
        self.loop = try xev.Loop.init(.{});
        errdefer self.loop.deinit();
        self.session = session;
        const allocator = session.allocator;
        self.ca_path = try allocator.dupeSentinel(u8, ca, 0);
        errdefer allocator.free(self.ca_path);
        self.io = try AsyncClient.init(allocator, .{
            .max_connections = 1,
            .max_datagram_frame_size = max_datagram_bytes,
            .root_cert_file = self.ca_path,
            .verify_cert = true,
        }, &self.loop);
        errdefer self.io.deinit();
        self.handle = null;
        self.io.start(.{
            .context = self,
            .on_ready = onReady,
            .on_stream_data = onData,
            .on_stream_control = onControl,
            .on_datagram = onDatagram,
            .on_close = onClose,
        });
        self.handle = try self.io.connectAddress(addr, sni, null);
    }

    pub fn deinit(self: *Raw) void {
        if (self.handle) |handle| self.io.closeConnection(handle);
        const allocator = self.session.allocator;
        self.io.deinit();
        self.loop.deinit();
        allocator.free(self.ca_path);
    }

    pub fn poll(self: *Raw) !void {
        try self.loop.run(.no_wait);
    }

    pub fn write(self: *Raw, id: u64, data: []const u8, final: bool) !void {
        self.io.flushIfDue(self.handle);
        var conn = Connection.fromRaw(self.handle orelse return error.ConnectionClosed);
        try conn.streamWrite(id, data, final);
        self.io.flush();
    }

    pub fn datagram(self: *Raw, data: []const u8) !void {
        self.io.flushIfDue(self.handle);
        var conn = Connection.fromRaw(self.handle orelse return error.ConnectionClosed);
        const remote = quic.c.c.picoquic_get_transport_parameters(conn.inner, 0);
        if (remote == null or remote.*.max_datagram_frame_size == 0) return error.DatagramUnavailable;
        if (data.len > remote.*.max_datagram_frame_size) return error.DatagramTooLarge;
        try conn.sendDatagram(data);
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
        switch (action) {
            .none => {},
            .finish_push => _ = conn.finishSendIfOpen(id, .fin),
            .abort_upload => conn.closeStream(id),
            .abort_read, .abort_both => conn.discardStream(id),
        }
    }

    fn onDatagram(ctx: ?*anyopaque, _: *Connection, data: []const u8) void {
        const session = fromContext(ctx).session;
        // A lossy update cannot consume the last reliable queue slots.
        session.datagram(data);
    }

    fn onControl(ctx: ?*anyopaque, conn: *Connection, id: u64, event: Event) void {
        const session = fromContext(ctx).session;
        if (session.state == .failed) return;
        switch (event) {
            .stream_reset => {
                const code = quic.c.c.picoquic_get_remote_stream_error(conn.inner, id);
                const action = session.reset(id, code) catch |err| return session.fail(err);
                // RESET may be the first event for a push. QUIC still owns
                // a return half even when no application stream was created.
                if (action == .abort_upload or quic.StreamType.fromStreamId(id) == .server_bidi) {
                    _ = conn.finishSendIfOpen(id, .reset);
                }
            },
            .stop_sending => {
                session.stop(id, 0) catch |err| return session.fail(err);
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
