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

test "real picoquic STOP rejects append and empty FIN before Worker polls without affecting siblings" {
    const allocator = std.testing.allocator;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var router = try @import("../io/mod.zig").handoff.LocalPacketRouter.init(std.testing.io, allocator, 1, 4);
    defer router.deinit();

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
    var server = try reactor.server.ServerDriver.init(allocator, .{
        .cert_file = "server.crt",
        .key_file = "server.key",
        .bind_address = .{ 127, 0, 0, 1 },
        .bind_port = 0,
    }, 1, 0, &loop, null, &router, .{ .client = null });
    defer server.deinit();
    server.start(.{ .context = &probe, .on_stream_data = Probe.onData });

    var shared = try testPool(&loop);
    defer shared.deinit();
    const port = server.io_loop.getLocalAddr().getPort();
    const endpoints = [_]Endpoint{.{ .host = "127.0.0.1", .port = port }};
    var resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, port) };
    var transport = DirectTransport.init(allocator, .{
        .endpoints = &endpoints,
        .client = .{ .verify_cert = false },
    }, resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();
    const api = transport.asTransport();
    api.resolve(null);
    const conn = transport.conns.items[0];
    var attempts: usize = 0;
    while (!conn.isReady() and attempts < 5000) : (attempts += 1) {
        try loop.run(.no_wait);
        try std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(conn.isReady());
    const raw = conn.cnx.?;
    const client_conn = QUICConnection.fromRaw(raw);
    const stopped = try api.sendStream(null, "request", false);
    const sibling = try api.sendStream(null, "sibling", false);
    const finished = try api.sendStream(null, "done", true);
    // Put data ahead of STOP to prove classification does not drain/reorder it.
    shared.receive.max_per_conn = 1;
    try std.testing.expect(conn.enqueueRecv(0, "prior response", false));
    attempts = 0;
    while (!shared.receive.hasQueuedStop(&conn.queue, stopped) and attempts < 5000) : (attempts += 1) {
        try loop.run(.no_wait);
        try std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(?c_int, 0), probe.stop_result);
    try std.testing.expect(shared.receive.hasQueuedStop(&conn.queue, stopped));
    try std.testing.expectEqual(1, shared.stats().recv_control_used);

    // Exercise the actual linked C API as well as the transport vtable.
    try std.testing.expectEqual(@as(c_int, -1), quic.c.c.picoquic_add_to_stream(raw, 0, "late", 4, 0));
    try std.testing.expectEqual(@as(c_int, -1), quic.c.c.picoquic_add_to_stream(raw, 0, null, 0, 1));
    try std.testing.expectError(error.RequestStopped, api.sendStream(stopped, "late", false));
    try std.testing.expectError(error.RequestStopped, api.sendStream(stopped, &.{}, true));
    try std.testing.expectEqual(@as(usize, 2), conn.queue.count);
    // A new stream cannot consume an out-of-range QUIC ID. The pending STOP
    // and sibling exchange remain live on the original connection.
    conn.next_bidi_stream_id = 1 << 62;
    try std.testing.expectError(error.StreamIdExhausted, api.send("exhausted"));
    try std.testing.expectEqual(1 << 62, conn.next_bidi_stream_id);
    try std.testing.expectEqual(sibling, try api.sendStream(sibling, "more", false));
    // An unrelated failed write must not inherit the sibling's STOP.
    try std.testing.expectError(error.SendFailed, api.sendStream(finished, "late", true));
    const old = Handle.encode(conn.id, conn.generation - 1, Handle.decode(finished).stream);
    try std.testing.expect(shared.receive.enqueueControl(&conn.queue, old, .stop_sending));
    try std.testing.expectError(error.SendFailed, api.sendStream(finished, "late", true));
    try std.testing.expectError(error.Closed, api.sendStream(old, "late", false));
    try std.testing.expect(conn.isReady());
    try std.testing.expect(client_conn.isConnected());
    try std.testing.expectEqual(raw, conn.cnx.?);
    try std.testing.expectEqual(@as(usize, 0), shared.stats().pending_failures);

    const data = (try api.receive()).?;
    try std.testing.expectEqualStrings("prior response", data.data);
    try std.testing.expectEqual(stopped, data.stream_id);
    api.releaseRecv(data);
    try std.testing.expectEqual(0, shared.receive.used());
    try std.testing.expect(!shared.idle());
    const stop = (try api.receive()).?;
    try std.testing.expectEqual(backend_mod.RecvKind.stop_sending, stop.kind);
    try std.testing.expectEqual(stopped, stop.stream_id);
    // Once polled, even a borrowed STOP slot must no longer classify a failure.
    try std.testing.expectError(error.SendFailed, api.sendStream(stopped, &.{}, true));
    api.releaseRecv(stop);
    const old_stop = (try api.receive()).?;
    try std.testing.expectEqual(old, old_stop.stream_id);
    api.releaseRecv(old_stop);
    try std.testing.expect((try api.receive()) == null);
    try std.testing.expect(shared.idle());
    shared.receive.max_per_conn = shared.receive.capacity();

    // STOP only shuts the request direction; the real response still arrives.
    var server_conn = QUICConnection.fromRaw(probe.raw.?);
    try server_conn.streamWrite(0, "response after STOP", true);
    server.flushApplicationWrites();
    attempts = 0;
    while (conn.queue.count == 0 and attempts < 5000) : (attempts += 1) {
        try loop.run(.no_wait);
        try std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1), .awake);
    }
    const response = (try api.receive()) orelse return error.TestExpectedResponse;
    defer api.releaseRecv(response);
    try std.testing.expectEqual(backend_mod.RecvKind.data, response.kind);
    try std.testing.expectEqual(stopped, response.stream_id);
    try std.testing.expectEqualStrings("response after STOP", response.data);
    try std.testing.expect(response.is_fin);
}

test "real picoquic receive overload discards a single stream and keeps its sibling writable" {
    const t = std.testing;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var router = try @import("../io/mod.zig").handoff.LocalPacketRouter.init(t.io, t.allocator, 1, 4);
    defer router.deinit();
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
    var server = try reactor.server.ServerDriver.init(t.allocator, .{
        .cert_file = "server.crt",
        .key_file = "server.key",
        .bind_address = .{ 127, 0, 0, 1 },
    }, 1, 0, &loop, null, &router, .{ .client = null });
    defer server.deinit();
    server.start(.{ .context = &probe, .on_stream_data = Probe.onData, .on_stream_control = Probe.onControl });
    var pool = try testPool(&loop);
    defer pool.deinit();
    const addr = server.io_loop.getLocalAddr();
    var resolver = StaticResolver{ .address = addr };
    const endpoints = [_]Endpoint{.{ .host = "127.0.0.1", .port = addr.getPort() }};
    var transport = DirectTransport.init(t.allocator, .{
        .endpoints = &endpoints,
        .client = .{ .verify_cert = false },
    }, resolver.asResolver(), foundation.realm.default_realm, &pool);
    defer transport.deinit();
    const api = transport.asTransport();
    api.resolve(null);
    const replica = transport.conns.items[0];
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (replica.isReady()) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.ConnectionTimeout;

    const raw = replica.cnx.?;
    const oversized = try api.send("large");
    const sibling = try api.sendStream(null, "small", false);
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (probe.raw != null) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.RequestTimeout;

    // Hold off Worker consumption so the receive callbacks exhaust the data pool.
    var remote = QUICConnection.fromRaw(probe.raw.?);
    const payload = [_]u8{'!'} ** (32 * 1024);
    try remote.streamWrite(0, &payload, false);
    server.flushApplicationWrites();
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (probe.stopped) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.StopTimeout;
    try t.expect(!pool.idle());
    try t.expectEqual(0, pool.receive.used());
    try t.expectEqual(1, pool.stats().recv_rejected_streams);
    try t.expectEqual(0, pool.stats().recv_terminal_overflows);
    const failed = (try api.receive()) orelse return error.MissingFailure;
    try t.expectEqual(backend_mod.RecvKind.unavailable, failed.kind);
    try t.expectEqual(oversized, failed.stream_id);
    api.releaseRecv(failed);
    try t.expect(pool.idle());
    try t.expectEqual(raw, replica.cnx.?);
    try t.expectEqual(sibling, try api.sendStream(sibling, "done", true));
    try remote.streamWrite(4, "ok", true);
    server.flushApplicationWrites();
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (try api.receive()) |reply| {
            defer api.releaseRecv(reply);
            try t.expectEqual(sibling, reply.stream_id);
            try t.expectEqualStrings("ok", reply.data);
            try t.expect(reply.is_fin);
            break;
        }
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.ResponseTimeout;
    try t.expect(pool.idle());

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
        .endpoints = &endpoints,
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
    const stream = try api.send(request);

    // A complete frame and the remote FIN may arrive separately. Collect only
    // this stream's bytes, release every borrow, then assert the entire response.
    var inbound: std.ArrayList(u8) = .empty;
    defer inbound.deinit(t.allocator);
    for (0..200) |_| {
        try loop.run(.no_wait);
        if (try api.receive()) |event| {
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

test "the first request after an idle pause must not open a stream on an expired replica" {
    const t = std.testing;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var router = try @import("../io/mod.zig").handoff.LocalPacketRouter.init(t.io, t.allocator, 1, 4);
    defer router.deinit();
    var server = try reactor.server.ServerDriver.init(t.allocator, .{
        .cert_file = "server.crt",
        .key_file = "server.key",
        .bind_address = .{ 127, 0, 0, 1 },
    }, 1, 0, &loop, null, &router, .{ .client = null });
    defer server.deinit();
    server.start(.{});

    var pool = try testPool(&loop);
    defer pool.deinit();
    const addr = server.io_loop.getLocalAddr();
    var resolver = StaticResolver{ .address = addr };
    const endpoints = [_]Endpoint{.{ .host = "127.0.0.1", .port = addr.getPort() }};
    var transport = DirectTransport.init(t.allocator, .{
        .endpoints = &endpoints,
        .client = .{ .verify_cert = false, .idle_timeout_ms = 150 },
    }, resolver.asResolver(), foundation.realm.default_realm, &pool);
    defer transport.deinit();
    const api = transport.asTransport();
    api.resolve(null);
    const replica = transport.conns.items[0];
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (replica.isReady()) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expect(replica.isReady());
    const generation = replica.generation;
    // Both loops were suspended. A new client callback may run before the
    // backend's overdue timer, for example on wake from system sleep.
    try std.Io.sleep(t.io, .fromMilliseconds(500), .awake);
    try t.expectError(error.ConnectionFailed, api.sendStream(null, "not replayable", true));
    try t.expect(!replica.isReady());
    try t.expectEqual(0, replica.next_bidi_stream_id);
    try t.expectEqual(1, replica.failure_count);
    try t.expectError(error.ReceiveFailed, api.receive());
    try t.expect(try api.receive() == null);

    // Reconnect explicitly when the retry deadline arrives. A later request
    // gets stream zero on the replacement, never the old exchange's handle.
    replica.ensureConnecting(replica.retry_at);
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (replica.isReady()) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expect(replica.isReady());
    try t.expectEqual(0, replica.failure_count);
    try t.expectEqual(0, replica.retry_at);
    const fresh = Handle.decode(try api.sendStream(null, "new request", true));
    try t.expectEqual(0, fresh.stream);
    try t.expect(fresh.generation != generation);
}
