const std = @import("std");
const xev = @import("xev");
const quic = @import("../quic/mod.zig");
const AsyncClient = @import("../reactor/client.zig").AsyncClient;
const Client = @import("client.zig").Client;
const Connection = quic.connection.Connection;
const Event = quic.c.CallbackEvent;
extern fn lyune_init_tls_providers() c_int;

pub const Raw = struct {
    loop: xev.Loop,
    io: AsyncClient,
    handle: ?quic.c.QuicCnx = null,
    ca_path: [:0]u8,

    // loop 与 io 的回调地址在整个连接生命周期内保持稳定。
    pub fn init(self: *Raw, owner: *Client, ip: []const u8, port: u16, sni: [:0]const u8, ca: [:0]const u8) !void {
        if (sni.len == 0 or ca.len == 0 or port == 0) return error.InvalidEndpoint;
        const addr = try std.Io.net.IpAddress.parseIp4(ip, port);
        if (lyune_init_tls_providers() != 0) return error.TlsInitFailed;
        self.loop = try xev.Loop.init(.{});
        errdefer self.loop.deinit();
        const allocator = owner.session.allocator;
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
        self.io.setCallbacks(owner, onReady, onData, onClose);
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

    pub fn write(self: *Raw, id: u64, data: []const u8) !void {
        var conn = Connection.fromRaw(self.handle orelse return error.ConnectionClosed);
        try conn.streamWrite(id, data, true);
    }

    fn fromContext(ctx: ?*anyopaque) *Client {
        return @ptrCast(@alignCast(ctx.?));
    }

    fn onReady(ctx: ?*anyopaque, _: *Connection) void {
        fromContext(ctx).ready = true;
    }

    fn onData(ctx: ?*anyopaque, _: *Connection, id: u64, data: []const u8, fin: bool) void {
        const client = fromContext(ctx);
        if (client.failure == null) client.session.receive(id, data, fin, client) catch |err| client.fail(err);
    }

    fn onControl(ctx: ?*anyopaque, conn: *Connection, id: u64, event: Event) void {
        const client = fromContext(ctx);
        if (client.failure != null) return;
        switch (event) {
            .stream_reset => {
                const code = quic.c.c.picoquic_get_remote_stream_error(conn.inner, id);
                client.reset(id, code) catch |err| client.fail(err);
            },
            .stop_sending => {
                // RESET 只结束本端写方向，保留仍在接收的响应。
                if (client.session.streams.getPtr(id)) |s| s.stopped = true;
                conn.closeStream(id);
            },
            else => {},
        }
    }

    fn onClose(ctx: ?*anyopaque, conn: *Connection, _: Event) void {
        const client = fromContext(ctx);
        if (client.raw) |raw| raw.handle = null;
        const local = quic.c.c.picoquic_get_local_error(conn.inner);
        const remote = quic.c.c.picoquic_get_remote_error(conn.inner);
        client.fail(if (client.ready) error.ConnectionClosed else if ((local >= 0x100 and local <= 0x1ff) or (remote >= 0x100 and remote <= 0x1ff)) error.TlsHandshakeFailed else if (local == quic.c.c.PICOQUIC_ERROR_HANDSHAKE_TIMEOUT)
            error.QuicConnectTimeout
        else
            error.HandshakeFailed);
    }
};
