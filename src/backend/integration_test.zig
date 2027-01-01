//! 本机 picoquic 回归和可选的独立 Reactor 联调。
const std = @import("std");
const xev = @import("xev");
const build_options = @import("build_options");
const foundation = @import("../foundation/mod.zig");
const quic = @import("../quic/mod.zig");
const reactor = @import("../reactor/mod.zig");

const backend_mod = @import("transport.zig");
const protocol = @import("../protocol/mod.zig");
const RouteId = protocol.frame.RouteId;

const QUICConnection = quic.connection.Connection;

const DirectTransport = @import("direct.zig").DirectTransport;
const Endpoint = @import("config.zig").Endpoint;
const Handle = @import("replica.zig").Handle;

const StaticResolver = @import("testing.zig").StaticResolver;
const testPool = @import("testing.zig").testPool;

/// The resolver, pool and event loop must stay at stable addresses until the
/// transport has detached its callbacks. Each case supplies its own peer.
const Loopback = struct {
    const t = std.testing;
    loop: xev.Loop,
    server_loop: xev.Loop,
    router: @import("../io/mod.zig").handoff.LocalPacketRouter,
    server: reactor.server.ServerDriver,
    pool: @import("pool.zig").BackendPool,
    resolver: StaticResolver,
    endpoints: [1]Endpoint,
    transport: DirectTransport,

    fn init(self: *Loopback, callbacks: quic.endpoint.Callbacks, client: quic.Config) !void {
        self.loop = try xev.Loop.init(.{});
        errdefer self.loop.deinit();
        self.server_loop = try xev.Loop.init(.{});
        errdefer self.server_loop.deinit();
        self.router = try .init(t.io, t.allocator, 1, 4);
        errdefer self.router.deinit();
        self.server = try .init(t.allocator, .{
            .cert_file = "server.crt",
            .key_file = "server.key",
            .bind_address = .{ 127, 0, 0, 1 },
        }, 1, 0, &self.server_loop, null, &self.router, .{ .client = null });
        errdefer self.server.deinit();
        self.server.start(callbacks);
        self.pool = try testPool(&self.loop);
        errdefer self.pool.deinit();
        const addr = self.server.io_loop.getLocalAddr();
        self.resolver = .{ .address = addr };
        self.endpoints = .{.{ .host = "127.0.0.1", .port = addr.getPort() }};
        self.transport = .init(t.allocator, .{
            .unique_endpoints = &self.endpoints,
            .client = client,
        }, self.resolver.asResolver(), foundation.realm.default_realm, &self.pool);
        errdefer self.transport.deinit();
        self.transport.asTransport().resolve(null);
        try self.waitReady();
    }

    fn deinit(self: *Loopback) void {
        self.transport.deinit();
        self.pool.deinit();
        self.server.deinit();
        self.router.deinit();
        self.server_loop.deinit();
        self.loop.deinit();
    }

    fn tick(self: *Loopback) !void {
        try self.loop.run(.no_wait);
        try self.server_loop.run(.no_wait);
    }

    fn waitReady(self: *Loopback) !void {
        for (0..2000) |_| {
            try self.tick();
            if (self.transport.isReady()) return;
            try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
        }
        return error.ConnectionTimeout;
    }
};

test "real picoquic STOP rejects append and empty FIN before Worker polls without affecting siblings" {
    const Probe = struct {
        raw: ?quic.c.QuicCnx = null,
        stop_result: ?c_int = null,

        fn onData(ctx: ?*anyopaque, conn: *QUICConnection, sid: u64, _: []const u8, _: bool) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            if (sid == 0 and self.stop_result == null) {
                self.raw = conn.inner;
                self.stop_result = quic.c.c.picoquic_stop_sending(conn.inner, sid, 0);
            }
        }
    };
    var probe: Probe = .{};
    var pair: Loopback = undefined;
    try pair.init(.{ .context = &probe, .on_stream_data = Probe.onData }, .{ .verify_cert = false });
    defer pair.deinit();
    const api = pair.transport.asTransport();
    const conn = &pair.transport.conns[0];
    var attempts: usize = 0;
    const raw = conn.cnx.?;
    const client_conn = QUICConnection.fromRaw(raw);
    const stopped = try api.sendStream(null, "request", false);
    const sibling = try api.sendStream(null, "sibling", false);
    const finished = try api.sendStream(null, "done", true);
    // Put data ahead of STOP to prove classification does not drain/reorder it.
    pair.pool.receive.max_per_conn = 1;
    try std.testing.expect(conn.enqueueRecv(0, "prior response", false));
    while (!pair.pool.receive.hasQueuedStop(&conn.queue, stopped) and attempts < 5000) : (attempts += 1) {
        try pair.tick();
        try std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(?c_int, 0), probe.stop_result);
    try std.testing.expect(pair.pool.receive.hasQueuedStop(&conn.queue, stopped));
    try std.testing.expectEqual(1, pair.pool.stats().recv_control_used);

    // Exercise the actual linked C API as well as the transport vtable.
    try std.testing.expectEqual(@as(c_int, -1), quic.c.c.picoquic_add_to_stream(raw, 0, "late", 4, 0));
    try std.testing.expectEqual(@as(c_int, -1), quic.c.c.picoquic_add_to_stream(raw, 0, null, 0, 1));
    try std.testing.expectError(error.RequestStopped, api.sendStream(stopped, "late", false));
    try std.testing.expectError(error.RequestStopped, api.sendStream(stopped, &.{}, true));
    try std.testing.expectEqual(@as(usize, 2), conn.queue.count);
    // A new stream cannot consume an out-of-range QUIC ID. The pending STOP
    // and sibling exchange remain live on the original connection.
    conn.next_bidi_stream_id = 1 << 62;
    try std.testing.expectError(error.StreamIdExhausted, api.sendStream(null, "exhausted", true));
    try std.testing.expectEqual(1 << 62, conn.next_bidi_stream_id);
    try std.testing.expectEqual(sibling, try api.sendStream(sibling, "more", false));
    // An unrelated failed write must not inherit the sibling's STOP.
    try std.testing.expectError(error.SendFailed, api.sendStream(finished, "late", true));
    const old = Handle.encode(conn.id, conn.generation - 1, Handle.decode(finished).stream);
    try std.testing.expect(pair.pool.receive.enqueueControl(&conn.queue, old, .stop_sending));
    try std.testing.expectError(error.SendFailed, api.sendStream(finished, "late", true));
    try std.testing.expectError(error.Closed, api.sendStream(old, "late", false));
    try std.testing.expect(conn.isReady());
    try std.testing.expect(client_conn.isConnected());
    try std.testing.expectEqual(raw, conn.cnx.?);
    try std.testing.expectEqual(@as(usize, 0), pair.pool.stats().pending_failures);

    const data = api.receive().?.event;
    try std.testing.expectEqualStrings("prior response", data.data);
    try std.testing.expectEqual(stopped, data.stream_id);
    api.releaseRecv(data);
    try std.testing.expectEqual(0, pair.pool.receive.used());
    try std.testing.expect(!pair.pool.idle());
    const stop = api.receive().?.event;
    try std.testing.expectEqual(backend_mod.RecvKind.stop_sending, stop.kind);
    try std.testing.expectEqual(stopped, stop.stream_id);
    // Once polled, even a borrowed STOP slot must no longer classify a failure.
    try std.testing.expectError(error.SendFailed, api.sendStream(stopped, &.{}, true));
    api.releaseRecv(stop);
    const old_stop = api.receive().?.event;
    try std.testing.expectEqual(old, old_stop.stream_id);
    api.releaseRecv(old_stop);
    try std.testing.expect(api.receive() == null);
    try std.testing.expect(pair.pool.idle());
    pair.pool.receive.max_per_conn = pair.pool.receive.capacity();

    // STOP only shuts the request direction; the real response still arrives.
    var server_conn = QUICConnection.fromRaw(probe.raw.?);
    try server_conn.streamWrite(0, "response after STOP", true);
    pair.server.flushApplicationWrites();
    attempts = 0;
    while (conn.queue.count == 0 and attempts < 5000) : (attempts += 1) {
        try pair.tick();
        try std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1), .awake);
    }
    const response = (api.receive() orelse return error.TestExpectedResponse).event;
    defer api.releaseRecv(response);
    try std.testing.expectEqual(backend_mod.RecvKind.data, response.kind);
    try std.testing.expectEqual(stopped, response.stream_id);
    try std.testing.expectEqualStrings("response after STOP", response.data);
    try std.testing.expect(response.is_fin);
}

test "an existing stream detects a closing connection and consumes its failure only once" {
    const t = std.testing;
    var pair: Loopback = undefined;
    try pair.init(.{}, .{ .verify_cert = false });
    defer pair.deinit();
    const api = pair.transport.asTransport();
    const handle = try api.sendStream(null, "start", false);
    const replica = &pair.transport.conns[0];
    var conn = QUICConnection.fromRaw(replica.cnx.?);
    conn.close();
    try t.expectError(error.ConnectionFailed, api.sendStream(handle, "tail", true));
    try t.expect(!replica.isReady());
    try t.expectEqual(1, replica.failure_count);
    const failure = (api.receive() orelse return error.MissingFailure).failure;
    try t.expect(failure.selector.matches(handle));
    try t.expect(api.receive() == null);
    try t.expect(pair.pool.idle());
}

test "real picoquic receive overload discards a single stream and keeps its sibling writable" {
    const t = std.testing;
    const Probe = struct {
        raw: ?quic.c.QuicCnx = null,
        stopped: bool = false,

        fn onData(ctx: ?*anyopaque, conn: *QUICConnection, sid: u64, _: []const u8, _: bool) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            if (sid == 4) self.raw = conn.inner;
        }

        fn onControl(ctx: ?*anyopaque, _: *QUICConnection, sid: u64, event: quic.c.CallbackEvent) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            if (sid == 0 and event == .stop_sending) self.stopped = true;
        }
    };
    var probe: Probe = .{};
    var pair: Loopback = undefined;
    try pair.init(.{ .context = &probe, .on_stream_data = Probe.onData, .on_stream_control = Probe.onControl }, .{ .verify_cert = false });
    defer pair.deinit();
    const api = pair.transport.asTransport();
    const replica = &pair.transport.conns[0];
    const raw = replica.cnx.?;
    const oversized = try api.sendStream(null, "large", true);
    const sibling = try api.sendStream(null, "small", false);
    for (0..2000) |_| {
        try pair.tick();
        if (probe.raw != null) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.RequestTimeout;

    // Hold off Worker consumption so the receive callbacks exhaust the data pool.
    var remote = QUICConnection.fromRaw(probe.raw.?);
    const payload = [_]u8{'!'} ** (32 * 1024);
    try remote.streamWrite(0, &payload, false);
    pair.server.flushApplicationWrites();
    for (0..2000) |_| {
        try pair.tick();
        if (probe.stopped) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.StopTimeout;
    try t.expect(!pair.pool.idle());
    try t.expectEqual(0, pair.pool.receive.used());
    try t.expectEqual(1, pair.pool.stats().recv_rejected_streams);
    try t.expectEqual(0, pair.pool.stats().recv_terminal_overflows);
    const failed = (api.receive() orelse return error.MissingFailure).event;
    try t.expectEqual(backend_mod.RecvKind.unavailable, failed.kind);
    try t.expectEqual(oversized, failed.stream_id);
    api.releaseRecv(failed);
    try t.expect(pair.pool.idle());
    try t.expectEqual(raw, replica.cnx.?);
    try t.expectEqual(sibling, try api.sendStream(sibling, "done", true));
    try remote.streamWrite(4, "ok", true);
    pair.server.flushApplicationWrites();
    for (0..2000) |_| {
        try pair.tick();
        if (api.receive()) |result| {
            const reply = result.event;
            defer api.releaseRecv(reply);
            try t.expectEqual(sibling, reply.stream_id);
            try t.expectEqualStrings("ok", reply.data);
            try t.expect(reply.is_fin);
            break;
        }
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.ResponseTimeout;
    try t.expect(pair.pool.idle());

    // Freeze packet pumping to exercise the actual picoquic queue thresholds.
    // Even at the hard byte limit, FIN and a different stream remain writable.
    for (0..8) |_| try remote.writeBounded(1, &payload, false);
    try t.expect(!remote.congested(1, false));
    try t.expect(remote.congested(1, true));
    for (8..64) |_| try remote.writeBounded(1, &payload, false);
    try t.expect(remote.congested(1, false));
    try t.expectError(error.StreamBackpressure, remote.writeBounded(1, "x", false));
    try remote.writeBounded(1, &.{}, true);
    try remote.writeBounded(5, "sibling", true);
    for (0..2048) |_| try remote.writeBounded(9, ".", false);
    try t.expectError(error.StreamBackpressure, remote.writeBounded(9, ".", false));
}

test "resuming backend response credit wakes an idle sender without another Gateway tick" {
    const t = std.testing;
    const Probe = struct {
        peer: ?QUICConnection = null,

        fn request(ctx: ?*anyopaque, conn: *QUICConnection, _: u64, _: []const u8, _: bool) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.peer = conn.*;
        }
    };
    var probe = Probe{};
    var pair: Loopback = undefined;
    try pair.init(.{ .context = &probe, .on_stream_data = Probe.request }, .{ .verify_cert = false });
    defer pair.deinit();
    const window = pair.pool.receive.max_per_conn * @import("receive.zig").slot_bytes;
    const api = pair.transport.asTransport();
    const handle = try api.sendStream(null, "request", true);
    try t.expect(api.updateCredit(handle, true));
    for (0..1000) |_| {
        try pair.tick();
        if (probe.peer != null) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.RequestTimeout;
    // Leave one byte beyond the refill so an oversized window is observable.
    const payload = try t.allocator.alloc(u8, window * 2 + 1);
    defer t.allocator.free(payload);
    @memset(payload, '!');
    var peer = probe.peer.?;
    try peer.streamWrite(0, payload, true);
    pair.server.flushApplicationWrites();
    var received: usize = 0;
    for (0..1000) |_| {
        try pair.tick();
        while (api.receive()) |result| {
            const event = result.event;
            defer api.releaseRecv(event);
            try t.expect(!event.is_fin);
            received += event.data.len;
        }
        if (received >= window) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expectEqual(window, received);
    try t.expectEqual(window, quic.c.c.picoquic_get_data_sent(peer.inner));
    try t.expect(!api.updateCredit(handle, false));
    // Only the server runs now. Its queued tail needs MAX_STREAM_DATA.
    for (0..500) |_| {
        try pair.server_loop.run(.no_wait);
        if (quic.c.c.picoquic_get_data_sent(peer.inner) >= window * 2) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expectEqual(window * 2, quic.c.c.picoquic_get_data_sent(peer.inner));
}

test "Direct push replies close on FIN or RESET without replacing an earlier report" {
    const t = std.testing;
    const Probe = struct {
        raw: ?quic.c.QuicCnx = null,
        empty_fin: bool = false,
        report: bool = false,
        remaining: []const u8 = "report",
        reset: bool = false,
        early_reset: bool = false,
        declined: bool = false,
        unexpected: bool = false,

        fn ready(ctx: ?*anyopaque, conn: *QUICConnection) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.raw = conn.inner;
        }

        fn data(ctx: ?*anyopaque, _: *QUICConnection, id: u64, bytes: []const u8, fin: bool) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            if (id == 17 and bytes.len == 0 and fin and !self.empty_fin) {
                self.empty_fin = true;
            } else if (id == 5 and !self.report and std.mem.startsWith(u8, self.remaining, bytes)) {
                self.remaining = self.remaining[bytes.len..];
                if (fin) {
                    self.report = true;
                    if (self.remaining.len != 0) self.unexpected = true;
                }
            } else self.unexpected = true;
        }

        fn control(ctx: ?*anyopaque, _: *QUICConnection, id: u64, event: quic.c.CallbackEvent) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            if (event != .stream_reset) return;
            switch (id) {
                1 => self.declined = true,
                9 => self.reset = true,
                13 => self.early_reset = true,
                else => self.unexpected = true,
            }
        }
    };
    var probe = Probe{};
    var pair: Loopback = undefined;
    try pair.init(.{
        .context = &probe,
        .on_ready = Probe.ready,
        .on_stream_data = Probe.data,
        .on_stream_control = Probe.control,
    }, .{ .verify_cert = false });
    defer pair.deinit();
    const api = pair.transport.asTransport();
    for (0..2000) |_| {
        try pair.tick();
        if (probe.raw != null) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.PeerTimeout;
    var peer = QUICConnection.fromRaw(probe.raw.?);
    // Hold the entire first window in the receive FIFO. A push has no
    // request submission to pause it, and must resume when slots are returned.
    const window = pair.pool.receive.max_per_conn * @import("receive.zig").slot_bytes;
    const payload = try t.allocator.alloc(u8, window * 3 + 1);
    defer t.allocator.free(payload);
    @memset(payload, 'a');
    try peer.streamWrite(1, payload, true);
    // The backend declines only the report. STOP must not split the queued payload.
    try t.expectEqual(0, quic.c.c.picoquic_stop_sending(peer.inner, 1, 0));
    pair.server.flushApplicationWrites();
    for (0..1000) |_| {
        try pair.tick();
        if (quic.c.c.picoquic_get_data_sent(peer.inner) >= window) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expectEqual(window, quic.c.c.picoquic_get_data_sent(peer.inner));
    var received: usize = 0;
    push: for (0..1000) |_| {
        try pair.tick();
        while (api.receive()) |result| {
            const event = result.event;
            defer api.releaseRecv(event);
            try t.expect(event.peer_initiated and event.kind == .data);
            received += event.data.len;
            if (event.is_fin) break :push;
        }
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.PushTimeout;
    try t.expectEqual(payload.len, received);
    try peer.streamWrite(5, "b", false);
    try peer.streamWrite(9, "c", false);
    // Cancel before pumping the OPEN. The first callback is a RESET.
    try peer.streamWrite(13, "never sent", false);
    peer.closeStream(13);
    try peer.streamWrite(17, "a", true);
    pair.server.flushApplicationWrites();
    var ended = false;
    for (0..1000) |_| {
        try pair.tick();
        while (api.receive()) |result| {
            const event = result.event;
            defer api.releaseRecv(event);
            try t.expect(event.peer_initiated);
            switch (Handle.decode(event.stream_id).stream) {
                5 => if (!event.is_fin) {
                    _ = try api.sendStream(event.stream_id, "report", true);
                    try peer.streamWrite(5, &.{}, true);
                    pair.server.flushApplicationWrites();
                } else {
                    ended = true;
                },
                9 => if (event.kind == .data) {
                    peer.closeStream(9);
                    pair.server.flushApplicationWrites();
                },
                13 => try t.expectEqual(backend_mod.RecvKind.stream_reset, event.kind),
                17 => try t.expectEqual(backend_mod.RecvKind.data, event.kind),
                else => return error.UnexpectedStream,
            }
        }
        if (ended and probe.empty_fin and probe.report and probe.reset and probe.early_reset and probe.declined) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expect(ended and probe.report);
    try t.expect(probe.empty_fin);
    try t.expect(probe.reset and probe.early_reset and probe.declined);
    try t.expect(!probe.unexpected);
    try t.expect(pair.pool.idle());
}

test "DirectTransport sends a complete exchange to an external Reactor" {
    if (!build_options.enable_integration_tests) return error.SkipZigTest;

    const t = std.testing;
    // The standalone check keeps its historical default. The regression runner
    // starts an isolated Reactor on a port assigned by the OS.
    const port = if (t.environ.getPosix("LYUNE_REACTOR_TEST_PORT")) |value|
        try std.fmt.parseInt(u16, value, 10)
    else
        8443;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var shared = try testPool(&loop);
    defer shared.deinit();
    var resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, port) };
    const endpoints = [_]Endpoint{.{ .host = "127.0.0.1", .port = port }};
    var transport = DirectTransport.init(t.allocator, .{
        .unique_endpoints = &endpoints,
        .client = .{ .alpn = "lyune/2", .verify_cert = false },
    }, resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    const api = transport.asTransport();
    const route = RouteId.init(1, 0);
    var resolution = @import("testing.zig").ResolveProbe{};
    api.resolve(resolution.callback());
    for (0..600) |_| {
        try loop.run(.no_wait);
        if (resolution.count != 0) break;
        try std.Io.sleep(t.io, .fromMilliseconds(10), .awake);
    } else return error.ConnectionTimeout;
    try t.expectEqual(1, resolution.count);
    if (resolution.err) |err| return err;

    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const request = try encoder.encodeOpen(.service, route, .required, protocol.frame.Flags.last(), "Hello from Zig Client!");
    const stream = try api.sendStream(null, request, true);

    // A complete frame and the remote FIN may arrive separately. Collect only
    // this stream's bytes, release every borrow, then assert the entire response.
    var inbound: std.ArrayList(u8) = .empty;
    defer inbound.deinit(t.allocator);
    for (0..200) |_| {
        try loop.run(.no_wait);
        if (api.receive()) |result| {
            const event = result.event;
            defer api.releaseRecv(event);
            try t.expectEqual(backend_mod.RecvKind.data, event.kind);
            try t.expectEqual(stream, event.stream_id);
            try inbound.appendSlice(t.allocator, event.data);
            if (event.is_fin) break;
        } else {
            try std.Io.sleep(t.io, .fromMilliseconds(10), .awake);
        }
    } else return error.ResponseTimeout;

    var scanner = protocol.codec.FrameScanner{ .data = inbound.items };
    const frame = try scanner.next() orelse return error.TruncatedResponse;
    try t.expect(frame.header.isOpen() and frame.header.isLast());
    try t.expectEqual(protocol.frame.DestKind.service, frame.header.dest_kind);
    try t.expectEqual(@as(?RouteId, route), frame.header.routeId());
    try t.expectEqualStrings("echo: Hello from Zig Client!", frame.body);
    try t.expectEqual(0, scanner.remainder().len);
}

test "an idle Direct return path survives while polling and expires after both loops stall" {
    const t = std.testing;
    var pair: Loopback = undefined;
    try pair.init(.{}, .{ .verify_cert = false, .idle_timeout_ms = 150 });
    defer pair.deinit();
    const api = pair.transport.asTransport();
    const replica = &pair.transport.conns[0];
    const generation = replica.generation;
    // No service requests while the backend retains the return path for pushes.
    for (0..60) |_| {
        try pair.tick();
        try std.Io.sleep(t.io, .fromMilliseconds(5), .awake);
    }
    try t.expect(replica.isReady());
    try t.expectEqual(generation, replica.generation);

    // Both loops were suspended. A new client callback may run before the
    // backend's overdue timer, for example on wake from system sleep.
    try std.Io.sleep(t.io, .fromMilliseconds(500), .awake);
    try t.expectError(error.ConnectionFailed, api.sendStream(null, "not replayable", true));
    try t.expect(!replica.isReady());
    try t.expectEqual(0, replica.next_bidi_stream_id);
    try t.expectEqual(1, replica.failure_count);
    try t.expectEqual(error.ReceiveFailed, api.receive().?.failure.err);
    try t.expect(api.receive() == null);

    // Reconnect explicitly when the retry deadline arrives. A later request
    // gets stream zero on the replacement, never the old exchange's handle.
    replica.ensureConnecting(replica.retry_at);
    try pair.waitReady();
    try t.expectEqual(0, replica.failure_count);
    try t.expectEqual(0, replica.retry_at);
    const fresh = Handle.decode(try api.sendStream(null, "new request", true));
    try t.expectEqual(0, fresh.stream);
    try t.expect(fresh.generation != generation);
}
