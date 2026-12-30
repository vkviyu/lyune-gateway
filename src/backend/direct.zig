//! 一个 ScopedRoute 对应一个直连实例，按 host 和 port 管理副本。
//! 新开流轮询就绪副本，后续写入和取消始终按句柄回到原连接、原代际。
//! 连接的创建与退避在 replica.zig，路由就绪通知在 readiness.zig。

const std = @import("std");
const xev = @import("xev");
const foundation = @import("../foundation/mod.zig");
const quic = @import("../quic/mod.zig");

const backend_mod = @import("transport.zig");
const receive = @import("receive.zig");
const pool_mod = @import("pool.zig");
const BackendPool = pool_mod.BackendPool;
const BackendTransport = backend_mod.BackendTransport;
const StreamHandle = backend_mod.StreamHandle;
const TransportError = backend_mod.TransportError;
const ResolveCallback = backend_mod.ResolveCallback;
const TransportRecv = backend_mod.TransportRecv;

const Resolver = foundation.resolver.Resolver;

const replica = @import("replica.zig");
const Replica = replica.Replica;
const Handle = replica.Handle;
pub const DirectConfig = @import("config.zig").DirectConfig;
pub const Endpoint = @import("config.zig").Endpoint;

pub const DirectTransport = struct {
    const Self = @This();

    allocator: std.mem.Allocator,
    context: replica.Context,
    /// 只在首次 resolve 或分配失败后处理尚未建好副本的端点。
    pending_endpoints: []const Endpoint,
    /// 拥有各个副本，按 host 和 port 去重。指针在所有异步回调结束前保持稳定。
    conns: std.ArrayList(*Replica) = .empty,
    next_conn: usize = 0,
    last_failure_conn: u32 = 0,

    pub fn init(
        allocator: std.mem.Allocator,
        config: DirectConfig,
        resolver: Resolver,
        realm: foundation.realm.RealmId,
        pool: *BackendPool,
    ) Self {
        return .{
            .allocator = allocator,
            .pending_endpoints = config.endpoints,
            .context = .{
                .client_config = config.client,
                .resolver = resolver,
                .realm = realm,
                .pool = pool,
            },
        };
    }

    pub fn deinit(self: *Self) void {
        if (self.context.closed) return;
        self.context.closed = true;
        for (self.conns.items) |conn| {
            conn.deinit();
            self.allocator.destroy(conn);
        }
        self.conns.deinit(self.allocator);
    }

    fn getOrCreateConn(self: *Self, endpoint: Endpoint) TransportError!*Replica {
        for (self.conns.items) |existing| {
            if (endpoint.matches(existing.host, existing.port)) return existing;
        }

        self.conns.ensureUnusedCapacity(self.allocator, 1) catch return TransportError.OutOfMemory;
        const created = self.allocator.create(Replica) catch return TransportError.OutOfMemory;
        errdefer self.allocator.destroy(created);
        const id = self.context.pool.allocConnId() catch return TransportError.ConnectionFailed;
        created.* = Replica.init(&self.context, endpoint.host, endpoint.port, id);
        self.conns.appendAssumeCapacity(created);
        return created;
    }

    /// 按连接 id 找回池中的连接；已被移除时返回 null。
    fn connById(self: *Self, conn_id: u16) ?*Replica {
        for (self.conns.items) |conn| {
            if (conn.id == conn_id) return conn;
        }
        return null;
    }

    /// 建立到本服务后端的连接（异步，通过回调通知结果）
    ///
    /// 发起连接但不等待，连接结果通过 on_ready 回调通知。
    /// 如果连接已就绪，立即调用回调返回成功。
    pub fn resolveImpl(self: *Self, on_ready: ?ResolveCallback) void {
        if (self.context.closed) {
            if (on_ready) |cb| cb.complete(TransportError.Closed);
            return;
        }

        var last_error: TransportError = TransportError.RouteNotFound;
        while (self.pending_endpoints.len != 0) {
            _ = self.getOrCreateConn(self.pending_endpoints[0]) catch |err| {
                last_error = err;
                break;
            };
            self.pending_endpoints = self.pending_endpoints[1..];
        }
        const now = quic.c.currentTime();
        for (self.conns.items) |conn| conn.ensureConnecting(now);

        const callback = on_ready orelse return;
        if (self.conns.items.len == 0) return callback.complete(last_error);
        if (self.isReady()) return callback.complete(null);
        self.context.readiness.wait(callback);
    }

    pub fn isReady(self: *const Self) bool {
        if (self.context.closed) return false;
        for (self.conns.items) |conn| {
            if (conn.isReady()) return true;
        }
        return false;
    }

    /// 在后端流上发送数据，返回跨连接唯一的 stream 句柄。
    ///
    /// handle 为 null 时新开一条流：从轮询游标开始遍历，让请求在多个就绪副本间
    /// 分散；单条发送失败时标记该副本并继续尝试下一条。全部不可用时顺手唤醒建连，
    /// 使连接在后续请求到来前有机会按退避节奏恢复。
    ///
    /// handle 非 null 时必须回到当初开流的那条连接——句柄的高 16 位就是连接 id。
    /// 换连接会让 stream id 落到另一条 QUIC 连接上，语义完全错位，因此这里
    /// 不做任何副本选择，也不做故障转移：连接已断则报错，由上层终止这条流式请求。
    pub fn sendStreamImpl(
        self: *Self,
        handle: ?StreamHandle,
        data: []const u8,
        is_fin: bool,
    ) TransportError!StreamHandle {
        if (self.context.closed) return TransportError.Closed;
        if (self.conns.items.len == 0) return TransportError.RouteNotFound;

        if (handle) |value| {
            const conn = self.connById(Handle.decode(value).connection) orelse return TransportError.Closed;
            if (!conn.readyForWrite()) return TransportError.ConnectionFailed;
            return conn.sendOn(value, data, is_fin) catch |err| {
                // 已存在流上的 SendFailed/Closed 可以只表示该流已被 RESET、STOP 或
                // deadline discard；共享 QUIC 连接仍然健康。只有 sendOn 明确观察到
                // 连接状态失效时才放大到连接故障，真正的异步关闭仍由 hookClose 兜底。
                if (existingStreamFailureBreaksConnection(err)) {
                    conn.failConnection(err);
                }
                return err;
            };
        }

        const count = self.conns.items.len;
        var last_error: TransportError = TransportError.ConnectionFailed;
        var offset: usize = 0;
        while (offset < count) : (offset += 1) {
            const index = (self.next_conn + offset) % count;
            const conn = self.conns.items[index];
            if (!conn.readyForWrite()) continue;
            const new_handle = conn.sendOn(null, data, is_fin) catch |err| {
                last_error = err;
                // 流号耗尽发生在写入前，可以尝试下一副本，原连接继续服务已有流。
                if (err != error.StreamIdExhausted) conn.failConnection(err);
                continue;
            };
            self.next_conn = (index + 1) % count;
            return new_handle;
        }

        const now = quic.c.currentTime();
        for (self.conns.items) |conn| conn.ensureConnecting(now);
        return last_error;
    }

    /// 已有流的发送错误是否足以判定整条共享连接失效。
    ///
    /// `SendFailed` 是 picoquic 对已 reset/discard 流的正常拒绝；`Closed` 也可能只是
    /// 上层拿着旧代际句柄。两者都不能影响同连接的其他流。`ConnectionFailed` 来自
    /// sendOn 写前的真实连接状态检查，才需要触发副本退避与精确故障传播。
    fn existingStreamFailureBreaksConnection(err: TransportError) bool {
        return err == TransportError.ConnectionFailed;
    }

    /// 接收后端返回的 stream-aware 事件（轮询池中所有连接）。
    ///
    /// data 是接收池槽位的借用，调用方处理完必须调 releaseRecvImpl 归还。
    pub fn receiveImpl(self: *Self) TransportError!?TransportRecv {
        if (self.context.closed) return TransportError.Closed;

        // 已排队的完整数据优先。故障由副本自身记录，每次只消费一个代际。
        var failed: ?*Replica = null;
        for (self.conns.items) |conn| {
            if (conn.pending_failure != null) failed = conn;
            const ready = self.context.pool.receive.pop(&conn.queue) orelse continue;
            return .{
                .stream_id = ready.stream_id,
                .data = ready.data,
                .is_fin = ready.is_fin,
                .kind = ready.kind,
                .token = ready.index,
                .peer_initiated = isPeerInitiated(ready.stream_id),
            };
        }
        if (failed) |conn| {
            self.last_failure_conn = conn.takeFailure().?;
            return TransportError.ReceiveFailed;
        }
        return null;
    }

    /// 最近一次 receive 错误的精确故障域。句柄高 32 位是连接 id + generation。
    pub fn failureSelectorImpl(self: *const Self) backend_mod.StreamSelector {
        return Handle.selector(self.last_failure_conn);
    }

    fn flowConnection(self: *Self, id: Handle) ?quic.connection.Connection {
        const target = self.connById(id.connection) orelse return null;
        if (target.generation != id.generation) return null;
        return .fromRaw(target.cnx orelse return null);
    }

    pub fn congested(self: *Self, handle: StreamHandle, paused: bool) bool {
        const id = Handle.decode(handle);
        const conn = self.flowConnection(id) orelse return false;
        return conn.congested(id.stream, paused);
    }

    pub fn updateCredit(self: *Self, handle: StreamHandle, paused: bool) bool {
        const id = Handle.decode(handle);
        const conn = self.flowConnection(id) orelse return false;
        return conn.updateCredit(id.stream, paused);
    }

    /// 一个应用请求达到 Gateway deadline 后，只取消它自己的 QUIC 流。
    ///
    /// 多个交换会复用同一条后端连接；在这里关闭连接会把正常的兄弟流一并杀死。
    /// 句柄中的 connection id + generation 防止旧 deadline 误伤重连后复用编号的新流。
    pub fn invalidateStreamImpl(self: *Self, handle: StreamHandle) void {
        const decoded = Handle.decode(handle);
        const conn = self.connById(decoded.connection) orelse return;
        conn.discard(decoded);
        // 被拒绝的推送已经没有上层状态。清掉已排队的后续数据，防止再被识别为 OPEN。
        // 普通响应由 inflight 拦截迟到事件，取消大量请求时无需逐条扫描队列。
        if (isPeerInitiated(handle)) self.context.pool.receive.dropStream(&conn.queue, handle);
    }

    /// 这条 QUIC 流是后端开的还是网关开的。
    ///
    /// 网关在这条连接上是 QUIC **客户端**，按 RFC 9000 客户端发起的流 id 满足
    /// `id % 4 == 0`（双向）或 `== 2`（单向）；服务端发起的是 `== 1` / `== 3`。
    /// 因此最低位就是"谁开的"：0 = 客户端（网关），1 = 服务端（后端）。
    fn isPeerInitiated(stream_id: StreamHandle) bool {
        return stream_id & 0x1 == 1;
    }

    /// 已出队的槽位由调用方独占，即使所属连接已断开也必须归还。
    pub fn releaseRecvImpl(self: *Self, recv: TransportRecv) void {
        self.context.pool.receive.release(@intCast(recv.token));
    }

    /// 转换为接口
    pub fn asTransport(self: *Self) BackendTransport {
        return BackendTransport.init(Self, self);
    }
};

// ============================================================================
// 测试
// ============================================================================

const StaticResolver = @import("testing.zig").StaticResolver;
const ResolveProbe = @import("testing.zig").ResolveProbe;
const testPool = @import("testing.zig").testPool;

test "DirectTransport init and state check" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var shared = try testPool(&loop);
    defer shared.deinit();

    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var transport = DirectTransport.init(allocator, .{
        .endpoints = &.{},
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    try std.testing.expectEqual(false, transport.context.closed);
    try std.testing.expectEqual(@as(usize, 0), transport.conns.items.len);
}

test "DirectTransport pools one connection per service replica" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var shared = try testPool(&loop);
    defer shared.deinit();

    const endpoints = [_]Endpoint{
        .{ .host = "replica-a.internal", .port = 9001 },
        .{ .host = "replica-b.internal", .port = 9002 },
    };
    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var transport = DirectTransport.init(allocator, .{
        .endpoints = &endpoints,
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    const conn_a = try transport.getOrCreateConn(endpoints[0]);
    const conn_b = try transport.getOrCreateConn(endpoints[1]);
    const conn_a_again = try transport.getOrCreateConn(endpoints[0]);

    // 同一副本复用连接，不同副本各自建连
    try std.testing.expect(conn_a == conn_a_again);
    try std.testing.expect(conn_a != conn_b);
    try std.testing.expectEqual(@as(usize, 2), transport.conns.items.len);

    // stream 句柄跨连接唯一。连接 id 现在由**共享池**发号，因此跨 transport 也唯一
    // ——早先靠一个进程级 atomic u16 来保证，那是 (realm × 路由 × 副本 × Worker) 的硬上限。
    try std.testing.expect(conn_a.id != conn_b.id);
    try std.testing.expect(Handle.encode(conn_a.id, conn_a.generation, 0) != Handle.encode(conn_b.id, conn_b.generation, 0));
}

test "simultaneous replica failures keep independent failure selectors" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var shared = try testPool(&loop);
    defer shared.deinit();

    const endpoints = [_]Endpoint{
        .{ .host = "replica-a.internal", .port = 9001 },
        .{ .host = "replica-b.internal", .port = 9002 },
    };
    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var transport = DirectTransport.init(allocator, .{
        .endpoints = &endpoints,
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    const conn_a = try transport.getOrCreateConn(endpoints[0]);
    const conn_b = try transport.getOrCreateConn(endpoints[1]);
    const handle_a = Handle.encode(conn_a.id, conn_a.generation, 0);
    const handle_b = Handle.encode(conn_b.id, conn_b.generation, 0);

    conn_a.signalFailure();
    conn_b.signalFailure();
    // 同一故障域重复上报只能产生一次通知。
    conn_a.signalFailure();
    try std.testing.expectEqual(@as(usize, 2), shared.stats().pending_failures);

    try std.testing.expectError(TransportError.ReceiveFailed, transport.receiveImpl());
    const first = transport.failureSelectorImpl();
    try std.testing.expect(first.mask != 0);
    try std.testing.expect(first.matches(handle_a) != first.matches(handle_b));
    try std.testing.expectEqual(@as(usize, 1), shared.stats().pending_failures);

    try std.testing.expectError(TransportError.ReceiveFailed, transport.receiveImpl());
    const second = transport.failureSelectorImpl();
    try std.testing.expect(second.mask != 0);
    try std.testing.expect(second.matches(handle_a) != second.matches(handle_b));
    try std.testing.expect(first.value != second.value);
    try std.testing.expectEqual(@as(usize, 0), shared.stats().pending_failures);
    try std.testing.expectEqual(@as(?TransportRecv, null), try transport.receiveImpl());
}

test "a reconnected endpoint resets QUIC streams without reusing backend handles" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var shared = try testPool(&loop);
    defer shared.deinit();

    const endpoints = [_]Endpoint{.{ .host = "127.0.0.1", .port = 8443 }};
    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var transport = DirectTransport.init(allocator, .{
        .endpoints = &endpoints,
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    const conn = try transport.getOrCreateConn(endpoints[0]);

    conn.connected();
    const first = Handle.encode(conn.id, conn.generation, try conn.nextBidiStreamId());
    conn.next_bidi_stream_id = 4096;

    conn.connected();
    const second = Handle.encode(conn.id, conn.generation, try conn.nextBidiStreamId());

    try std.testing.expectEqual(@as(u64, 0), Handle.decode(first).stream);
    try std.testing.expectEqual(@as(u64, 0), Handle.decode(second).stream);
    try std.testing.expect(Handle.decode(first).generation != Handle.decode(second).generation);
    try std.testing.expect(first != second);

    conn.next_bidi_stream_id = 0xffff_fffc;
    try std.testing.expectEqual(0xffff_fffc, try conn.nextBidiStreamId());
    const wide = try conn.nextBidiStreamId();
    try std.testing.expectEqual(0x1_0000_0000, wide);
    try std.testing.expect(conn.enqueueRecv(wide, "response", true));
    const response = (try transport.receiveImpl()).?;
    defer transport.releaseRecvImpl(response);
    try std.testing.expectEqual(wide, Handle.decode(response.stream_id).stream);
    try std.testing.expect(response.stream_id != second);
    try std.testing.expect(!response.peer_initiated);

    conn.next_bidi_stream_id = (1 << 62) - 4;
    try std.testing.expectEqual((1 << 62) - 4, try conn.nextBidiStreamId());
    try std.testing.expectError(error.StreamIdExhausted, conn.nextBidiStreamId());
    try std.testing.expectEqual(1 << 62, conn.next_bidi_stream_id);
}

test "invalidating a push drains only the queued events for that full handle" {
    const t = std.testing;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var shared = try testPool(&loop);
    defer shared.deinit();
    var resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var transport = DirectTransport.init(t.allocator, .{ .endpoints = &.{} }, resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();
    const api = transport.asTransport();
    const conn = try transport.getOrCreateConn(.{ .host = "replica", .port = 8443 });
    conn.connected();
    const stream = 0x1_0000_0001;
    try t.expect(conn.enqueueRecv(stream, "borrowed", false));
    const event = (try api.receive()).?;
    defer api.releaseRecv(event);
    try t.expect(event.peer_initiated);
    try t.expect(conn.enqueueRecv(stream, "late", false));
    try t.expect(conn.enqueueRecv(1, "sibling", false));
    try t.expect(shared.receive.enqueueControl(&conn.queue, event.stream_id, .stream_reset));
    try t.expect(conn.enqueueRecv(1, "end", true));
    try t.expect(conn.enqueueRecv(stream, "late", true));
    api.invalidateStream(Handle.encode(conn.id, conn.generation - 1, stream));
    try t.expectEqual(5, conn.queue.count);
    api.invalidateStream(event.stream_id);
    try t.expectEqual(2, conn.queue.count);
    try t.expectEqual(3, shared.receive.used());
    try t.expect(conn.enqueueRecv(5, "next", true));
    try t.expectEqualStrings("borrowed", event.data);
    for ([_][]const u8{ "sibling", "end", "next" }, 0..) |expected, i| {
        const recv = (try api.receive()).?;
        defer api.releaseRecv(recv);
        try t.expectEqualStrings(expected, recv.data);
        try t.expectEqual(i != 0, recv.is_fin);
    }
    try t.expect(try api.receive() == null);
    try t.expectEqual(1, shared.receive.used());
}

test "DirectTransport prepares every configured replica" {
    const allocator = std.testing.allocator;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var shared = try testPool(&loop);
    defer shared.deinit();

    const endpoints = [_]Endpoint{
        .{ .host = "svc-a.internal", .port = 9002 },
        .{ .host = "svc-b.internal", .port = 9003 },
        .{ .host = "svc-a.internal", .port = 9002 },
    };
    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
    var transport = DirectTransport.init(failing.allocator(), .{
        .endpoints = &endpoints,
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    var failed = ResolveProbe{};
    transport.resolveImpl(failed.callback());
    try std.testing.expectEqual(TransportError.OutOfMemory, failed.err.?);
    try std.testing.expectEqual(endpoints.len, transport.pending_endpoints.len);
    failing.fail_index = std.math.maxInt(usize);

    // 全部副本都要进入连接池：只连第一个会让 endpoints[1..] 成为死配置。
    transport.resolveImpl(null);
    try std.testing.expectEqual(0, transport.pending_endpoints.len);
    try std.testing.expectEqual(@as(usize, 2), transport.conns.items.len);
    try std.testing.expectEqualStrings("svc-a.internal", transport.conns.items[0].host);
    try std.testing.expectEqualStrings("svc-b.internal", transport.conns.items[1].host);

    // 维护时只推进已生成的副本。
    const first = transport.conns.items[0];
    transport.resolveImpl(null);
    try std.testing.expectEqual(@as(usize, 2), transport.conns.items.len);
    try std.testing.expectEqual(first, transport.conns.items[0]);

    // 没有配置任何副本的服务无法建连，resolve 直接报错。
    var probe = ResolveProbe{};
    var empty_transport = DirectTransport.init(allocator, .{
        .endpoints = &.{},
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer empty_transport.deinit();
    empty_transport.resolveImpl(probe.callback());
    try std.testing.expectEqual(1, probe.count);
    try std.testing.expectEqual(TransportError.RouteNotFound, probe.err.?);
    try std.testing.expectEqual(@as(usize, 0), empty_transport.conns.items.len);
}

test "DirectTransport closed state logic" {
    const allocator = std.testing.allocator;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var shared = try testPool(&loop);
    defer shared.deinit();

    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var transport = DirectTransport.init(allocator, .{
        .endpoints = &.{},
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);

    transport.deinit();

    var probe = ResolveProbe{};
    transport.resolveImpl(probe.callback());
    try std.testing.expectEqual(1, probe.count);
    try std.testing.expectEqual(TransportError.Closed, probe.err.?);

    try std.testing.expectError(TransportError.Closed, transport.sendStreamImpl(null, "test", true));
    try std.testing.expectError(TransportError.Closed, transport.receiveImpl());
}

test "existing stream-local send failures do not poison a shared connection" {
    try std.testing.expect(!DirectTransport.existingStreamFailureBreaksConnection(TransportError.SendFailed));
    try std.testing.expect(!DirectTransport.existingStreamFailureBreaksConnection(TransportError.RequestStopped));
    try std.testing.expect(!DirectTransport.existingStreamFailureBreaksConnection(TransportError.Closed));
    try std.testing.expect(DirectTransport.existingStreamFailureBreaksConnection(TransportError.ConnectionFailed));
}

// receive.zig checks fragmentation in isolation. Verify ownership across the
// transport boundary too, including release of the exact borrowed token.
test "a connection enqueues into the shared pool and drains in order" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var shared = try BackendPool.init(allocator, &loop, .{ .recv_slots = 4, .max_slots_per_conn = 4 });
    defer shared.deinit();

    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    const endpoints = [_]Endpoint{.{ .host = "127.0.0.1", .port = 8443 }};
    var transport = DirectTransport.init(allocator, .{
        .endpoints = &endpoints,
    }, static_resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    const conn = try transport.getOrCreateConn(endpoints[0]);

    var payload: [receive.slot_bytes + 100]u8 = undefined;
    for (&payload, 0..) |*byte, i| byte.* = @truncate(i);

    try std.testing.expect(conn.enqueueRecv(7, &payload, true));
    // 一个分片跨两个槽位，都记在这条连接自己的队列上。
    try std.testing.expectEqual(@as(usize, 2), conn.queue.count);

    const first = shared.receive.pop(&conn.queue).?;
    try std.testing.expectEqual(@as(usize, receive.slot_bytes), first.data.len);
    try std.testing.expect(!first.is_fin);
    try std.testing.expectEqualSlices(u8, payload[0..receive.slot_bytes], first.data);

    const second = shared.receive.pop(&conn.queue).?;
    try std.testing.expectEqual(@as(usize, 100), second.data.len);
    try std.testing.expect(second.is_fin);
    try std.testing.expectEqualSlices(u8, payload[receive.slot_bytes..], second.data);

    try std.testing.expect(shared.receive.pop(&conn.queue) == null);

    // token 就是共享池槽位下标；流的连接/代际编码与归还内存无关。
    transport.releaseRecvImpl(.{ .stream_id = 7, .data = first.data, .is_fin = false, .token = first.index });
    transport.releaseRecvImpl(.{ .stream_id = 7, .data = second.data, .is_fin = true, .token = second.index });

    // 四个槽位全部回到共享池，容量没有单向流失。
    var probe: receive.SlotList = .{};
    var i: usize = 0;
    while (i < 4) : (i += 1) try std.testing.expect(shared.receive.enqueue(&probe, 0, "x", false));
    shared.receive.drop(&probe);
}

test "simultaneous replica failures each drain once and teardown balances the pool" {
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var shared = try testPool(&loop);
    defer shared.deinit();
    var resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var transport = DirectTransport.init(std.testing.allocator, .{
        .endpoints = &.{},
    }, resolver.asResolver(), foundation.realm.default_realm, &shared);
    defer transport.deinit();

    const n = 96;
    var handles: [n]StreamHandle = undefined;
    for (&handles, 0..) |*handle, i| {
        const conn = try transport.getOrCreateConn(.{ .host = "replica", .port = @intCast(10000 + i) });
        handle.* = Handle.encode(conn.id, conn.generation, 0);
    }
    const first = transport.conns.items[0];
    try std.testing.expect(first.enqueueRecv(0, "complete", true));
    for (transport.conns.items) |conn| {
        conn.signalFailure();
        conn.signalFailure();
    }
    try std.testing.expectEqual(n, shared.stats().pending_failures);
    // 断开前已经入队的数据必须可读。旧代际的通知消费前不能重连。
    first.ensureConnecting(std.math.maxInt(u64));
    try std.testing.expectEqual(0, transport.context.readiness.connecting);
    const data = (try transport.receiveImpl()).?;
    try std.testing.expectEqualStrings("complete", data.data);
    transport.releaseRecvImpl(data);
    try std.testing.expectEqual(n, shared.stats().pending_failures);
    var drained = [_]bool{false} ** n;
    for (0..n) |_| {
        try std.testing.expectError(TransportError.ReceiveFailed, transport.receiveImpl());
        const selector = transport.failureSelectorImpl();
        for (handles, 0..) |handle, i| {
            if (!selector.matches(handle)) continue;
            try std.testing.expect(!drained[i]);
            drained[i] = true;
            break;
        } else return error.UnknownFailedReplica;
    }
    try std.testing.expect(shared.idle());
    for (transport.conns.items) |conn| conn.signalFailure();
    transport.deinit();
    try std.testing.expect(shared.idle());
}
