//! 单个直连副本的状态机、回程句柄与池回调。
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const quic = @import("../quic/mod.zig");
const reactor = @import("../reactor/mod.zig");

const backend_mod = @import("transport.zig");
const receive = @import("receive.zig");
const pool_mod = @import("pool.zig");
const BackendPool = pool_mod.BackendPool;
const TransportError = backend_mod.TransportError;

const Resolver = foundation.resolver.Resolver;
const ResolveHandle = foundation.resolver.ResolveHandle;
const ResolveResult = foundation.resolver.ResolveResult;
const QUICConnection = quic.connection.Connection;

const DirectConfig = @import("config.zig").DirectConfig;
const Readiness = @import("readiness.zig").Readiness;

/// 所有副本借用同一路由的依赖。池由 Worker 持有，必须晚于路由销毁。
pub const Context = struct {
    config: DirectConfig,
    resolver: Resolver,
    realm: foundation.realm.RealmId,
    pool: *BackendPool,
    readiness: Readiness,
    closed: bool = false,
};

/// Worker 用高 32 位区分副本及其代际，低 32 位定位 QUIC 流。此句柄不出网关。
pub const Handle = packed struct(u64) {
    stream: u32,
    generation: u16,
    connection: u16,

    pub fn encode(connection: u16, generation: u16, stream: u64) u64 {
        return @bitCast(Handle{ .connection = connection, .generation = generation, .stream = @intCast(stream) });
    }

    pub fn decode(raw: u64) Handle {
        return @bitCast(raw);
    }

    pub fn selector(key: u32) backend_mod.StreamSelector {
        return .{ .mask = @as(u64, std.math.maxInt(u32)) << 32, .value = @as(u64, key) << 32 };
    }
};

test "handle retains the complete connection, generation and stream" {
    const bits = Handle.encode(0xabcd, 0x1234, 0xffff_ffff);
    try std.testing.expectEqual(0xabcd_1234_ffff_ffff, bits);
    const handle = Handle.decode(bits);
    try std.testing.expectEqual(0xabcd, handle.connection);
    try std.testing.expectEqual(0x1234, handle.generation);
    try std.testing.expectEqual(0xffff_ffff, handle.stream);
    try std.testing.expect(Handle.selector(0xabcd_1234).matches(bits));
    try std.testing.expect(!Handle.selector(0xabcd_1233).matches(bits));
}

const ConnState = enum {
    /// 从未建连，或上次失败后已可立即重试。
    idle,
    /// DNS 解析或 QUIC 握手进行中。
    connecting,
    /// 已就绪，可发送数据。
    ready,
    /// 建连或连接失败，需等到 retry_at 之后才允许再次尝试。
    backoff,
};

/// 重连退避的起始间隔（微秒）。
const backoff_base_us: u64 = 100 * std.time.us_per_ms;
/// 重连退避的上限间隔（微秒）。
const backoff_max_us: u64 = 30 * std.time.us_per_s;

/// 地址稳定的单副本状态。DNS、QUIC 回调只依赖该对象，路由选择由 DirectTransport 负责。
pub const Replica = struct {
    route: *Context,
    client: ?*reactor.client.AsyncClient = null,
    /// 连接 id，用于合成跨连接唯一的 stream 句柄
    id: u16,
    /// 这条 endpoint 连接的当前代际。
    ///
    /// 同一个 Replica 会在断线后建立新的 QUIC 连接，而 QUIC stream id 必须从 0
    /// 重新开始。把代际并入上层句柄后，新旧连接即使都有 stream 0 也不会发生 ABA。
    generation: u16,
    /// 本连接对应的后端 endpoint（引用配置内存，不拥有所有权）
    host: [:0]const u8,
    port: u16,

    /// 本连接的 QUIC 句柄；null 表示尚未建连或已断开。
    ///
    /// 由本结构自己持有，而不是回头问 `AsyncClient`：一个客户端上有多条连接，
    /// 它不替调用方记住"当前那条"（那个设计会让第二条连接把第一个指针变成别名，
    /// 见 `reactor/client.zig` 的 connectAddress 注释）。
    cnx: ?quic.c.QuicCnx,
    resolve_handle: ?ResolveHandle,

    /// 本连接在共享接收池上的待取队列。
    ///
    /// 存储共享、**队列不共享**：字节序与归属仍然按连接算，因此
    /// `BackendTransport.receive()` 的语义、`inflight` 的键、Worker 的 drain 循环都不用改。
    queue: receive.SlotList,

    /// 当前生命周期状态。
    state: ConnState,
    /// 连续失败次数，用于指数退避。
    failure_count: u32,
    /// backoff 状态下允许再次建连的时刻（微秒）。
    retry_at: u64,

    /// 尚未交给 Worker 的故障。消费之前禁止进入下一代，回调不需要临时分配。
    pending_failure: ?u32 = null,
    /// 下一个由客户端发起的后端双向 stream id。
    /// QUIC 客户端发起的 bidi stream id 从 0 开始，每次递增 4。
    next_bidi_stream_id: u64,

    /// 池回调的转交表。
    ///
    /// 共享客户端只有一个 user_context，所以池按 cnx 指针查到本结构再经这张表转交。
    const hooks: pool_mod.ConnHooks = .{
        .on_connected = hookConnected,
        .on_stream_data = hookStreamData,
        .on_stream_control = hookStreamControl,
        .on_close = hookClose,
    };

    pub fn init(route: *Context, host: [:0]const u8, port: u16, id: u16) Replica {
        // 不再分配任何接收缓冲：槽位存储在每 Worker 一份的共享池里。
        return .{
            .route = route,
            .id = id,
            .generation = 0,
            .host = host,
            .port = port,
            .cnx = null,
            .resolve_handle = null,
            // 队列的 realm 在这里定死：它决定这条连接占用的槽位算在谁头上。
            .queue = .{ .realm = route.realm },
            .state = .idle,
            .failure_count = 0,
            .retry_at = 0,
            .next_bidi_stream_id = 0,
        };
    }

    pub fn deinit(self: *Replica) void {
        if (self.resolve_handle) |handle| {
            self.route.resolver.cancel(handle);
            self.resolve_handle = null;
        }
        // 优雅关闭这一条连接。
        //
        // 不能指望 `AsyncClient.deinit` 代劳：客户端是**共享**的，它不持有连接列表
        // （见 reactor/client.zig）。少了这一步，后端只会看到空闲超时，而不是一个
        // 明确的 CONNECTION_CLOSE。
        self.detach();
        // 队列里没被取走的槽位要还给共享池，否则整个 Worker 的接收容量会随
        // 连接的建立/销毁单向减少。
        self.route.pool.receive.drop(&self.queue);

        _ = self.takeFailure();
        self.state = .idle;
    }

    /// 把一次回调带来的分片放进共享接收池。
    ///
    /// 容量不足时整段拒绝并返回 false：只入一半会让上层拿到被截断的字节流，
    /// 那是静默数据损坏，比明确失败糟得多。拒绝的判据有三条——共享池的剩余量、
    /// 本连接自己的公平上限（一个卡住不取的后端不能把整个 Worker 的接收容量吃干）、
    /// 以及本 realm 在争用时的公平份额（一个租户不能靠多开连接绕过前一条）。
    pub fn enqueueRecv(self: *Replica, stream_id: u64, data: []const u8, is_fin: bool) bool {
        return self.route.pool.receive.enqueue(
            &self.queue,
            Handle.encode(self.id, self.generation, stream_id),
            data,
            is_fin,
        );
    }

    /// 断开并从池的索引上摘掉自己。
    ///
    /// 只清连接，不动共享客户端——它归池所有，本连接只是它上面的一条 cnx。
    fn detach(self: *Replica) void {
        const cnx_handle = self.cnx orelse return;
        self.cnx = null;
        self.route.pool.unregister(cnx_handle);
        self.client.?.closeConnection(cnx_handle);
    }

    /// 当前是否可以发送数据。
    pub fn isReady(self: *const Replica) bool {
        return self.state == .ready;
    }

    /// The due timer may retire this replica and schedule its backoff.
    /// Do this before allocating a stream or deciding to retry on a sibling.
    pub fn readyForWrite(self: *Replica) bool {
        if (!self.isReady()) return false;
        if (self.client) |client| client.flushIfDue(self.cnx);
        return self.isReady();
    }

    /// 在状态机允许时发起建连。
    ///
    /// 这是唯一的建连入口：resolve 与 send 路径都经由它，因此断开后只要
    /// 还有流量或 resolve 请求，连接就会按退避节奏自行恢复，不需要额外定时器。
    pub fn ensureConnecting(self: *Replica, now: u64) void {
        if (self.pending_failure != null) return;
        switch (self.state) {
            .ready, .connecting => return,
            .backoff => if (now < self.retry_at) return,
            .idle => {},
        }

        self.state = .connecting;
        self.route.readiness.started();
        self.startConnect() catch |err| self.markFailed(err);
    }

    /// 标记本次建连/连接失败：安排指数退避并通知所有等待方。
    fn markFailed(self: *Replica, err: TransportError) void {
        const was_connecting = self.state == .connecting;
        self.failure_count +|= 1;
        const shift: u6 = @intCast(@min(self.failure_count - 1, 8));
        const delay = @min(backoff_base_us << shift, backoff_max_us);
        self.retry_at = quic.c.currentTime() + delay;
        self.state = .backoff;

        if (was_connecting) self.route.readiness.finished(err);
    }

    /// 清除旧的池索引后再关闭，迟到的 QUIC 回调不能触及重连后的副本。
    pub fn failConnection(self: *Replica, err: TransportError) void {
        self.detach();
        self.signalFailure();
        self.markFailed(err);
    }

    pub fn signalFailure(self: *Replica) void {
        if (self.pending_failure != null) return;
        self.pending_failure = @intCast(Handle.encode(self.id, self.generation, 0) >> 32);
        self.route.pool.signalFailure();
    }

    pub fn takeFailure(self: *Replica) ?u32 {
        const key = self.pending_failure orelse return null;
        self.pending_failure = null;
        self.route.pool.acknowledgeFailure();
        return key;
    }

    /// 启动异步连接（内部使用）
    fn startConnect(self: *Replica) TransportError!void {
        const route = self.route;

        self.client = route.pool.acquireClient(.{
            .base = .{
                .alpn = route.config.alpn,
                .root_cert_file = route.config.root_cert_file,
                .verify_cert = route.config.verify_cert,
                .idle_timeout_ms = route.config.idle_timeout_ms,
                .congestion_algorithm = route.config.congestion_algorithm,
            },
            .cert_file = route.config.cert_file,
            .key_file = route.config.key_file,
            .bind_port = 0,
        }) catch |err| {
            return switch (err) {
                error.OutOfMemory => TransportError.OutOfMemory,
                else => TransportError.ConnectionFailed,
            };
        };

        // DNS 完成后再建立 QUIC 连接。
        const handle = route.resolver.resolve(
            self.host,
            self.port,
            onResolved,
            self,
        ) catch |err| {
            return switch (err) {
                error.OutOfMemory => TransportError.OutOfMemory,
                error.Timeout => TransportError.Timeout,
                else => TransportError.ConnectionFailed,
            };
        };
        // 静态或缓存解析器可能同步完成，回调已经接管了建连。
        if (self.state == .connecting and self.cnx == null) self.resolve_handle = handle;
    }

    /// 在本连接上发送数据，返回跨连接唯一的 stream 句柄。
    ///
    /// handle 为 null 时新开一条流；否则在该句柄指向的既有流上追加。
    /// is_fin 为 true 时结束这条流，后端由此知道请求已完整。
    pub fn sendOn(self: *Replica, handle: ?u64, data: []const u8, is_fin: bool) TransportError!u64 {
        const cnx_handle = self.cnx orelse return TransportError.ConnectionFailed;

        var conn = QUICConnection.fromRaw(cnx_handle);
        if (!conn.isConnected()) return TransportError.ConnectionFailed;

        const stream_id = if (handle) |value| blk: {
            if (Handle.decode(value).connection != self.id or
                Handle.decode(value).generation != self.generation)
            {
                return TransportError.Closed;
            }
            break :blk Handle.decode(value).stream;
        } else self.nextBidiStreamId();

        conn.streamWrite(stream_id, data, is_fin) catch {
            // picoquic rejects even an empty FIN after STOP. Until Worker polls
            // the event, classify this exact handle without consuming its STOP.
            if (handle) |value| {
                if (self.route.pool.receive.hasQueuedStop(&self.queue, value)) return TransportError.RequestStopped;
            }
            return TransportError.SendFailed;
        };
        // add_to_stream 只入 picoquic 队列；不主动驱动共享客户端的话，空闲连接上的
        // 应用数据会一直等到最远 10 秒后的 QUIC timer 才真正发出。
        if (self.client) |client| client.flush();
        return Handle.encode(self.id, self.generation, stream_id);
    }

    pub fn nextBidiStreamId(self: *Replica) u64 {
        const stream_id = self.next_bidi_stream_id;
        self.next_bidi_stream_id += 4;
        return stream_id;
    }

    pub fn discard(self: *Replica, handle: Handle) void {
        if (self.generation != handle.generation or !self.isReady()) return;
        const raw = self.cnx orelse return;
        var conn = QUICConnection.fromRaw(raw);
        conn.discardStream(handle.stream);
        if (self.client) |client| client.flush();
    }

    fn onResolved(ctx: ?*anyopaque, result: ResolveResult) void {
        const self: *Replica = @ptrCast(@alignCast(ctx.?));
        self.resolve_handle = null;
        if (self.route.closed) return;

        const address = switch (result) {
            .address => |addr| addr,
            .err => |err| {
                self.markFailed(switch (err) {
                    error.OutOfMemory => TransportError.OutOfMemory,
                    error.Timeout => TransportError.Timeout,
                    else => TransportError.ConnectionFailed,
                });
                return;
            },
        };

        const client = self.client.?;
        const cnx_handle = client.connectAddress(address, self.host, null) catch {
            self.markFailed(TransportError.ConnectionFailed);
            return;
        };

        // 登记到池的索引上，共享客户端的回调才能按 cnx 找回本结构。
        // 登记不上就没人能消费这条连接的事件，因此当场作废而不是留一条黑洞连接。
        self.route.pool.register(cnx_handle, self, &hooks) catch {
            client.closeConnection(cnx_handle);
            self.markFailed(TransportError.ConnectionFailed);
            return;
        };
        self.cnx = cnx_handle;
    }

    fn hookConnected(ctx: *anyopaque, conn: *QUICConnection) void {
        _ = conn;
        const self: *Replica = @ptrCast(@alignCast(ctx));
        if (self.state != .connecting) return;
        self.connected();
        self.route.readiness.finished(null);
    }

    pub fn connected(self: *Replica) void {
        // 每条 QUIC 连接都有独立的流编号空间，新连接必须从客户端 bidi stream 0
        // 重新开始。代际先递增再进入 ready，使新请求的上层句柄与旧连接彻底隔离。
        // u16 回绕需要同一 endpoint 在 60 秒 inflight 窗口内完成 65536 次重连才会 ABA，
        // 远高于 100ms 起步的退避状态机在物理上可能达到的速度。
        self.generation +%= 1;
        self.next_bidi_stream_id = 0;
        self.state = .ready;
        self.failure_count = 0;
        self.retry_at = 0;
        std.log.info("[DirectTransport] connected to {s}:{}", .{ self.host, self.port });
    }

    fn hookStreamData(ctx: *anyopaque, conn: *QUICConnection, stream_id: u64, data: []const u8, is_fin: bool) void {
        _ = conn;
        const self: *Replica = @ptrCast(@alignCast(ctx));

        // 同一个 UDP 包可能连续派发多个流回调。第一段把连接废弃后，其余回调必须
        // 直接丢弃，否则会重复记录同一故障、重复关闭连接并刷屏。
        if (self.state != .ready) return;
        if (data.len == 0 and !is_fin) return;

        // 丢弃可靠流上的字节会让后续帧的长度与内容错位，属于静默数据损坏，
        // 而不只是"丢一个包"。接收池放不下时主动废弃这条连接，
        // 让上层看到明确失败，而不是继续投递残缺字节流。
        if (!self.enqueueRecv(stream_id, data, is_fin)) {
            std.log.err(
                "[DirectTransport] recv pool full for {s}:{}, dropping connection",
                .{ self.host, self.port },
            );
            self.failConnection(TransportError.ReceiveFailed);
        }
    }

    fn hookStreamControl(ctx: *anyopaque, conn: *QUICConnection, stream_id: u64, event: quic.c.CallbackEvent) void {
        const self: *Replica = @ptrCast(@alignCast(ctx));
        if (self.state != .ready) return;

        const kind: backend_mod.RecvKind = switch (event) {
            .stream_reset => .stream_reset,
            .stop_sending => .stop_sending,
            else => unreachable,
        };
        if (!self.route.pool.receive.enqueueControl(
            &self.queue,
            Handle.encode(self.id, self.generation, stream_id),
            kind,
        )) {
            std.log.err(
                "[DirectTransport] recv pool full for {s}:{}, dropping connection",
                .{ self.host, self.port },
            );
            self.failConnection(TransportError.ReceiveFailed);
            return;
        }

        // 后端用 STOP_SENDING 终止网关→后端这一方向；按 QUIC 约定立即 RESET_STREAM，
        // 同时仍把事件排给 Worker，让对应客户端交换得到明确失败而非等待超时。
        if (event == .stop_sending) conn.closeStream(stream_id);
    }

    fn hookClose(ctx: *anyopaque, conn: *QUICConnection, event: quic.c.CallbackEvent) void {
        _ = conn;
        _ = event;
        const self: *Replica = @ptrCast(@alignCast(ctx));

        const was_ready = self.state == .ready;
        std.log.info("[DirectTransport] connection to {s}:{} closed", .{ self.host, self.port });

        // 句柄必须就地作废：picoquic 即将释放这个 cnx，任何后续 sendOn 都是
        // use-after-free。摘索引由池在本回调返回后做。
        self.cnx = null;

        // 无论此前是否就绪，都必须离开 ready/connecting 并安排退避，
        // 否则状态会永久停滞、此后所有建连尝试都被误判为"已在进行中"。
        if (was_ready) self.signalFailure();
        self.markFailed(if (was_ready) TransportError.Closed else TransportError.ConnectionFailed);
    }
};
