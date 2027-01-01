//! One event loop per worker. Own the drivers, wakeups and the shutdown order.
//! Business callbacks borrow DataPlane only. The runtime never parses a frame.
const std = @import("std");
const xev = @import("xev");
const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const control = @import("../control/mod.zig");
const reactor = @import("../reactor/mod.zig");
const ServerDriver = reactor.server.ServerDriver;
const backend = @import("../backend/mod.zig");
const quic = @import("../quic/mod.zig");
const client_session = @import("../session/mod.zig");
const peer_link = @import("peer_link.zig");
const egress = @import("egress.zig");
const bindings = @import("bindings.zig");
const exchanges = @import("exchange/completion.zig");
const responses = @import("responses.zig");
const DataPlane = @import("data_plane.zig").DataPlane;
const Maintenance = @import("maintenance.zig").Maintenance;

const max_drain_timeout_us = 60 * std.time.us_per_s;

/// 集群监听器的装配参数（设计文档 §8.5）。
///
/// 它与面向客户端的监听器**必须是两个 socket、两个 picoquic 上下文**，因为
/// `require_client_auth` 是上下文级开关：合成一个就意味着要么所有客户端都得带证书，
/// 要么对等节点根本不被要求出示证书。分开之后"对等节点"这个身份的判据变成结构性的
/// ——它是从哪个 socket 进来的。
const PeerListener = struct {
    /// 集群监听器的 QUIC 配置；必须已开 `require_client_auth` 与 `verify_cert`。
    config: quic.Config,
    /// 本 Worker 独占的集群 reuseport socket；null 表示由 IoLoop 自建（单 Worker）。
    socket_fd: ?std.posix.socket_t = null,
};

/// Finish the I/O turn outside transport callbacks. Drain queued bytes before
/// comparing deadlines, including push DATA and the last FIN of a response.
pub fn finishTurn(plane: *DataPlane, maintenance_due: bool) void {
    responses.drainReady(plane);
    if (!maintenance_due) return;
    const now = plane.nowUs();
    _ = exchanges.expire(plane, now);
    egress.purgeExpiredSessions(plane, now);
    @import("flow.zig").resumePaused(plane);
}

pub const GatewayWorker = struct {
    const Self = @This();

    allocator: std.mem.Allocator,
    event_loop: *xev.Loop,

    plane: DataPlane,
    maintenance: Maintenance,
    handoff_async: xev.Async,
    handoff_completion: xev.Completion = undefined,
    message_async: xev.Async,
    message_completion: xev.Completion = undefined,
    server_driver: ServerDriver,
    peer_driver: ?ServerDriver,
    peer_links: ?peer_link.PeerLinks,
    session_acceptor: ?client_session.Acceptor = null,

    // Periodic maintenance is independent of socket readiness.
    maintenance_due: bool = false,
    maintenance_timer: xev.Timer,
    maintenance_timer_completion: xev.Completion = undefined,
    /// drain 截止时刻（微秒）；0 表示尚未进入 drain。
    drain_deadline_us: u64 = 0,
    /// drain 等待上限（微秒）。
    ///
    /// 取 QUIC 空闲超时：存量连接最多再存活这么久，等满一个空闲超时即可
    /// 认为存量已自然收敛，因此不需要额外的配置项。上限见 max_drain_timeout_us。
    drain_timeout_us: u64,
    metrics: @import("metrics.zig") = .{},

    pub const Options = struct {
        config: quic.Config,
        wss_port: ?u16 = null,
        worker_id: u8,
        realms: *const foundation.realm.Table,
        backend_poll_interval_ms: u64,
        coordinator: *control.Coordinator,
        socket_fd: ?std.posix.socket_t = null,
        peer_listener: ?PeerListener = null,
    };

    /// Both sockets transfer on entry. Each driver consumes its descriptor even
    /// when it fails to initialize. Keep the other one guarded until then.
    pub fn init(allocator: std.mem.Allocator, options: Options) !Self {
        const config = options.config;
        const thread_id = options.worker_id;
        const coordinator = options.coordinator;
        const peer_listener = options.peer_listener;
        var client_fd = options.socket_fd;
        var peer_fd = if (peer_listener) |listener| listener.socket_fd else null;
        errdefer closeSocket(client_fd);
        errdefer closeSocket(peer_fd);

        const event_loop = try allocator.create(xev.Loop);
        errdefer allocator.destroy(event_loop);
        event_loop.* = xev.Loop.init(.{}) catch return error.LoopInitFailed;
        errdefer event_loop.deinit();

        client_fd = null;
        var server_driver = try ServerDriver.init(
            allocator,
            config,
            coordinator.nodeId(),
            thread_id,
            event_loop,
            options.socket_fd,
            coordinator.packetRouter(),
            .{ .client = coordinator.forwardSender() },
        );
        errdefer server_driver.deinit();

        // 集群监听器：socket 的所有权与客户端那条一样交给 ServerDriver，
        // 失败时的处置也一致（见上面 server_driver 那段）。
        var peer_driver: ?reactor.server.ServerDriver = null;
        if (peer_listener) |listener| {
            peer_fd = null;
            peer_driver = try ServerDriver.init(
                allocator,
                listener.config,
                coordinator.nodeId(),
                thread_id,
                event_loop,
                listener.socket_fd,
                coordinator.packetRouter(),
                .peer,
            );
        }
        errdefer if (peer_driver) |*driver| driver.deinit();

        // 出站链路与集群监听器共用同一份证书配置：两个方向证明的是同一个身份。
        // 拨号端口取监听端口（集群同构，全集群同一个端口）。
        var peer_links: ?peer_link.PeerLinks = if (peer_listener) |listener|
            try peer_link.PeerLinks.init(allocator, event_loop, coordinator, thread_id, listener.config)
        else
            null;
        errdefer if (peer_links) |*links| links.deinit();

        var handoff_async = try xev.Async.init();
        errdefer handoff_async.deinit();

        var message_async = try xev.Async.init();
        errdefer message_async.deinit();

        const maintenance_timer = xev.Timer.init() catch return error.TimerInitFailed;
        errdefer maintenance_timer.deinit();

        return .{
            .allocator = allocator,
            .event_loop = event_loop,
            .handoff_async = handoff_async,
            .message_async = message_async,
            .server_driver = server_driver,
            .peer_driver = peer_driver,
            .peer_links = peer_links,
            .maintenance_timer = maintenance_timer,
            .maintenance = Maintenance.init(config.max_connections, options.backend_poll_interval_ms),
            .drain_timeout_us = @min(config.idle_timeout_ms *| std.time.us_per_ms, max_drain_timeout_us),
            .plane = try DataPlane.init(allocator, .{
                .now_us = quic.c.currentTime,
                .coordinator = coordinator,
                .worker_id = thread_id,
                .realms = options.realms,
                .peer_listener_enabled = peer_listener != null,
                .redirect_ports = .{ .raw_quic = config.bind_port, .wss = options.wss_port },
                .max_connections = config.max_connections,
                .max_datagram_frame_size = config.max_datagram_frame_size,
            }, backend.TransportRegistry.init(allocator)),
        };
    }

    /// run 返回前已解除所有跨线程通知。先销毁驱动，再释放承载 completion 的 loop。
    pub fn deinit(self: *Self) void {
        self.plane.deinit();
        self.maintenance_timer.deinit();
        self.message_async.deinit();
        self.handoff_async.deinit();
        if (self.peer_links) |*links| links.deinit();
        if (self.peer_driver) |*driver| driver.deinit();
        self.server_driver.deinit();
        self.event_loop.deinit();
        self.allocator.destroy(self.event_loop);
    }

    /// 启动工作循环，阻塞直到事件循环被停掉（见 pollShutdown）。
    ///
    /// 启动顺序有约束：
    /// - notifier 与 handoff_async.wait 必须早于 workerStarted：一旦对外宣告本
    ///   Worker 在跑，别的线程随时可能往交接队列 push 并调 notify。
    pub fn run(self: *Self) !void {
        const packets = self.plane.coordinator.packetRouter();
        const messages = self.plane.coordinator.messageRouter();
        const id = self.plane.worker_id;
        try packets.setNotifier(id, &self.handoff_async);
        defer packets.setNotifier(id, null) catch unreachable;
        self.handoff_async.wait(self.event_loop, &self.handoff_completion, Self, self, notificationCallback);
        try messages.setNotifier(id, &self.message_async);
        defer messages.setNotifier(id, null) catch unreachable;
        self.message_async.wait(self.event_loop, &self.message_completion, Self, self, notificationCallback);

        try self.plane.coordinator.workerStarted(self.plane.worker_id);
        defer self.plane.coordinator.workerStopped(self.plane.worker_id);

        // The runtime has reached its final address. No callback captures a
        // pointer to a temporary worker returned by init.
        if (self.peer_links) |*links| self.plane.peer_links = links;
        self.server_driver.start(.{
            .context = &self.plane,
            .on_ready = bindings.handleNewConnection,
            .on_stream_data = bindings.handleStreamData,
            .on_stream_control = bindings.handleStreamControl,
            .on_datagram = bindings.handleDatagram,
            .on_close = bindings.handleConnectionClose,
        });
        if (self.session_acceptor) |acceptor| try acceptor.start();
        if (self.peer_driver) |*driver| {
            driver.start(.{
                .context = &self.plane,
                .on_ready = bindings.handlePeerConnection,
                .on_stream_data = bindings.handleStreamData,
                .on_stream_control = bindings.handleStreamControl,
                .on_close = bindings.handleConnectionClose,
            });
            std.log.info("[CLUSTER] peer listener started on worker {}", .{self.plane.worker_id});
        }
        self.plane.backends.start();
        self.scheduleMaintenance(self.maintenance.interval_ms);

        std.log.info("GatewayWorker loop running...", .{});

        // Wait for I/O, then consume all completed backend events *outside*
        // picoquic callbacks. Multiple responses share one client-side flush.
        while (!self.event_loop.stopped()) {
            try self.event_loop.run(.once);
            if (self.event_loop.stopped()) break;
            if (self.maintenance_due) {
                self.maintenance_due = false;
                self.pollShutdown();
                if (self.event_loop.stopped()) break;
                self.runMaintenance();
                // Peer 推送超时在收包回调外发送 STOP / RESET，独立监听器需要主动发包。
                if (self.peer_driver) |*driver| driver.flushApplicationWrites();
            } else finishTurn(&self.plane, false);
            // Also covers peer deliveries, cross-worker handoffs and rehome.
            self.server_driver.flushApplicationWrites();
        }
    }

    /// Catalog and factories remain alive until the Worker stops.
    pub fn attachRoutes(self: *Self, routes: backend.Routes) !void {
        try self.plane.backends.attach(routes);
    }

    /// 挂上与本 Worker 同线程的外部客户端监听器。所有权仍在 app；必须在 run 前调用。
    pub fn attachSessionAcceptor(self: *Self, acceptor: client_session.Acceptor) void {
        std.debug.assert(self.session_acceptor == null);
        self.session_acceptor = acceptor;
    }

    /// 生成具体客户端 binding 所需的传输无关事件端口。
    pub fn sessionHandler(self: *Self) client_session.Handler {
        return bindings.handler(&self.plane);
    }

    /// 观察停机请求并推进 drain。
    ///
    /// 由维护循环在本 Worker 线程内调用，因此整套停机序列都发生在
    /// 拥有这些状态的线程里——信号处理器只负责翻转一个原子标志。
    ///
    /// 顺序上先广播 left 并停止接受新连接，再等存量连接自然结束，最后才退出
    /// 事件循环；反过来会让节点在集群仍认为它健康时就停止服务。
    fn pollShutdown(self: *Self) void {
        if (!self.plane.coordinator.shutdownRequested()) return;

        if (self.drain_deadline_us == 0) {
            if (!self.plane.coordinator.pollDrain()) return;
            self.drain_deadline_us = quic.c.currentTime() +| self.drain_timeout_us;
            std.log.info("[SHUTDOWN] worker {} draining, up to {}ms", .{
                self.plane.worker_id,
                self.drain_timeout_us / std.time.us_per_ms,
            });
            return;
        }

        const remaining = self.plane.conn_manager.clientCount();
        if (remaining > 0 and quic.c.currentTime() < self.drain_deadline_us) return;

        std.log.info("[SHUTDOWN] worker {} stopping with {} connection(s) left", .{ self.plane.worker_id, remaining });
        // 只有所属线程操作监听器和事件循环。其他线程只向 Coordinator 请求停机。
        if (self.session_acceptor) |acceptor| acceptor.stopAccepting();
        self.server_driver.stop();
        if (self.peer_driver) |*driver| driver.stop();
        self.event_loop.stop();
    }

    /// Rearmed after the Worker completes the maintenance turn.
    fn scheduleMaintenance(self: *Self, delay_ms: u64) void {
        self.maintenance_timer.run(self.event_loop, &self.maintenance_timer_completion, delay_ms, Self, self, maintenanceCallback);
    }

    /// Timer and socket callbacks may arrive in either order. Run maintenance
    /// only after the event loop returns all borrowed receive buffers.
    fn maintenanceCallback(
        ud: ?*Self,
        loop: *xev.Loop,
        _: *xev.Completion,
        result: xev.Timer.RunError!void,
    ) xev.CallbackAction {
        const self = ud orelse return .disarm;
        if (loop.stopped()) return .disarm;
        result catch |err| err_handler.reportError(.transport, "Maintenance timer failed", err);
        self.maintenance_due = true;
        return .disarm;
    }

    fn runMaintenance(self: *Self) void {
        const now = self.plane.nowUs();
        if (self.session_acceptor) |acceptor| acceptor.poll(now);
        self.plane.backends.maintain(now);
        self.maintenance.tick(&self.plane, now);
        if (self.peer_links) |*links| links.poll(now, self.plane.placement.view);
        finishTurn(&self.plane, true);
        self.metrics.sample(&self.plane, now, self.server_driver.io_loop.pending.stats());
        self.scheduleMaintenance(self.maintenance.interval_ms);
    }

    /// 两个队列各有一个固定的 completion。通知可能合并，只排空触发本次回调的队列。
    fn notificationCallback(
        ud: ?*Self,
        loop: *xev.Loop,
        completion: *xev.Completion,
        result: xev.Async.WaitError!void,
    ) xev.CallbackAction {
        const self = ud orelse return .disarm;
        const packets = completion == &self.handoff_completion;
        std.debug.assert(packets or completion == &self.message_completion);
        if (result) |_| {
            if (packets) self.drainPackets() else self.drainMessages();
        } else |err| {
            const message = if (packets) "Packet handoff notification failed" else "App message notification failed";
            err_handler.reportError(.transport, message, err);
        }
        return foundation.readiness.repeat(loop, completion, !loop.stopped());
    }

    fn drainPackets(self: *Self) void {
        while (self.plane.coordinator.packetRouter().pop(self.plane.worker_id)) |packet| {
            switch (packet.listener) {
                .client => self.server_driver.handleHandoffPacket(&packet),
                .peer => if (self.peer_driver) |*peer| peer.handleHandoffPacket(&packet),
            }
        }
    }

    fn drainMessages(self: *Self) void {
        while (self.plane.coordinator.messageRouter().pop(self.plane.worker_id)) |message| {
            egress.deliverHandoff(&self.plane, message.realm, message.session, message.payload);
        }
    }

    /// init 失败路径专用：关掉尚未交给 ServerDriver 的 socket。
    fn closeSocket(socket_fd: ?std.posix.socket_t) void {
        if (socket_fd) |fd| _ = std.c.close(fd);
    }
};
