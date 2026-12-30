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
const responses = @import("responses.zig");
const DataPlane = @import("data_plane.zig").DataPlane;
const Maintenance = @import("maintenance.zig").Maintenance;

const max_drain_timeout_us = 60 * std.time.us_per_s;
const metrics_interval_us = 60 * std.time.us_per_s;

/// 集群监听器的装配参数（设计文档 §8.5）。
///
/// 它与面向客户端的监听器**必须是两个 socket、两个 picoquic 上下文**，因为
/// `require_client_auth` 是上下文级开关：合成一个就意味着要么所有客户端都得带证书，
/// 要么对等节点根本不被要求出示证书。分开之后"对等节点"这个身份的判据变成结构性的
/// ——它是从哪个 socket 进来的。
pub const PeerListener = struct {
    /// 集群监听器的 QUIC 配置；必须已开 `require_client_auth` 与 `verify_cert`。
    config: quic.Config,
    /// 本 Worker 独占的集群 reuseport socket；null 表示由 IoLoop 自建（单 Worker）。
    socket_fd: ?std.posix.socket_t = null,
};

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
    /// 上次输出线程本地资源快照的单调时钟；0 表示启动后尚未输出。
    last_metrics_at_us: u64 = 0,
    last_metric_request: u64 = 0,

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
        var peer_links: ?peer_link.PeerLinks = null;
        if (peer_listener) |listener| {
            peer_links = try peer_link.PeerLinks.init(
                allocator,
                event_loop,
                coordinator,
                listener.config,
                .{ .peer_port = listener.config.bind_port },
            );
        }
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
        self.handoff_async.wait(self.event_loop, &self.handoff_completion, Self, self, handoffCallback);
        try messages.setNotifier(id, &self.message_async);
        defer messages.setNotifier(id, null) catch unreachable;
        self.message_async.wait(self.event_loop, &self.message_completion, Self, self, messageCallback);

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
            responses.drainReady(&self.plane);
            // Consume replies before expiring exchanges from the same turn.
            if (self.maintenance_due) {
                self.maintenance_due = false;
                _ = responses.expire(&self.plane, self.plane.nowUs());
                @import("flow.zig").resumePaused(&self.plane);
            }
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
    /// 由维护定时器在本 Worker 线程内调用，因此整套停机序列都发生在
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

    /// 武装一次性的维护定时器；每轮回调末尾自己续期。
    fn scheduleMaintenance(self: *Self, delay_ms: u64) void {
        self.maintenance_timer.run(self.event_loop, &self.maintenance_timer_completion, delay_ms, Self, self, maintenanceCallback);
    }

    /// Only maintenance runs on this timer. Check shutdown again because
    /// pollShutdown can stop the loop in this callback.
    fn maintenanceCallback(
        ud: ?*Self,
        loop: *xev.Loop,
        completion: *xev.Completion,
        result: xev.Timer.RunError!void,
    ) xev.CallbackAction {
        _ = completion;
        _ = result catch {};

        const self = ud orelse return .disarm;
        if (loop.stopped()) return .disarm;

        self.pollShutdown();
        if (loop.stopped()) return .disarm;

        const now = quic.c.currentTime();
        if (self.session_acceptor) |acceptor| acceptor.poll(now);
        self.logMetrics(now);
        self.plane.backends.maintain(now);
        self.maintenance.tick(&self.plane, now);
        self.maintenance_due = true;
        // 推进退避中的对等链路。少了它，一条进入退避的链路只能等下一次跨节点投递
        // 来唤醒——而那次投递必然先失败一回，等于每个退避周期至少损失一帧。
        if (self.peer_links) |*links| links.poll(now, self.plane.placement.view);
        // 兜底回收静默太久的流式推送会话（后端既不发 eof 也不关流的情形）。
        egress.purgeExpiredSessions(&self.plane, now);

        self.scheduleMaintenance(self.maintenance.interval_ms);
        return .disarm;
    }

    /// 每分钟一条稳定、低基数的资源快照，供 soak 与现场诊断判断状态是否在请求结束后
    /// 回到基线。交接队列按接收 Worker 计数，只有采样时才读取快照。
    fn logMetrics(self: *Self, now: u64) void {
        const coordinator = self.plane.coordinator;
        const request = coordinator.metricRequest();
        if (request == self.last_metric_request and self.last_metrics_at_us != 0 and now -| self.last_metrics_at_us < metrics_interval_us) return;
        if (request != self.last_metric_request and self.plane.worker_id == 0) coordinator.sampleMembership();
        self.last_metric_request = request;
        self.last_metrics_at_us = now;

        const clients = self.plane.conn_manager.stats();
        const pool_stats = self.plane.backends.poolStats();
        const udp = self.server_driver.io_loop.pending.stats();
        const packets = self.plane.coordinator.packetRouter().stats(self.plane.worker_id);
        const messages = self.plane.coordinator.messageRouter().stats(self.plane.worker_id);
        const pushes = &self.plane.egress.sessions;
        std.log.info(
            "[METRICS] worker={} clients={} exchanges={} frame_spills={} inflight_routes={} inflight_auth={}" ++
                " backend_connections={} recv_slots={}/{} pending_backend_failures={}" ++
                " client_udp_pending={} client_udp_peak={} client_udp_rejected={}" ++
                " datagrams_in={} datagrams_dropped={} push_sessions={} push_refused={}" ++
                " packets_enqueued={} packets_dropped={} messages_enqueued={} messages_dropped={}",
            .{
                self.plane.worker_id,
                self.plane.conn_manager.clientCount(),
                clients.exchanges,
                clients.frame_spills,
                self.plane.inflight.routeCount(),
                self.plane.inflight.authCount(),
                pool_stats.connections,
                pool_stats.recv_slots_used,
                pool_stats.recv_slots_capacity,
                pool_stats.pending_failures,
                udp.pending,
                udp.peak,
                udp.rejected,
                self.plane.datagrams_in,
                self.plane.datagrams_dropped,
                pushes.liveCount(),
                pushes.refused,
                packets.enqueued,
                packets.dropped,
                messages.enqueued,
                messages.dropped,
            },
        );
        if (self.peer_links) |*links| std.log.info(
            "[PEER_METRICS] worker={} sent={} refused={} inbound={} ready={} prewarm_attempts={}",
            .{ self.plane.worker_id, links.sent, links.refused, clients.peers, links.readyCount(), links.prewarm_attempts },
        );
        const routes = self.plane.backends.routeStats();
        const ready = coordinator.acceptsNewConnections() and !coordinator.shutdownRequested() and routes.ready == routes.published;
        std.log.info("[HEALTH] node={} worker={} workers={} request={} state={s} ready={} routes={} installed={} ready_routes={} install_failures={} paused_routes={} flow_pauses={} recv_control={} rejected_streams={} terminal_overflows={} timestamp={} sample={} pid={}", .{
            coordinator.nodeId(),         self.plane.worker_id,             coordinator.workerCount(),          request,                            @tagName(coordinator.state()),      ready,
            routes.published,             routes.installed,                 routes.ready,                       routes.install_failures,            self.plane.inflight.paused.count(), self.plane.inflight.pauses,
            pool_stats.recv_control_used, pool_stats.recv_rejected_streams, pool_stats.recv_terminal_overflows, foundation.time.timestampSeconds(), now,                                std.c.getpid(),
        });
        const relay = self.plane.backends.relayStats();
        if (relay.links > 0) std.log.info(
            "[NATS_METRICS] worker={} ready={}/{} streams={} waiting={} incoming={} outgoing={} rejected={} no_responders={} reconnects={}",
            .{ self.plane.worker_id, relay.ready, relay.links, relay.active, relay.waiting, relay.incoming, relay.outgoing, relay.rejected, relay.no_responders, relay.reconnects },
        );
    }

    /// 生产者仅负责唤醒，队列由本 Worker 在事件循环中排空。
    fn handoffCallback(
        ud: ?*Self,
        loop: *xev.Loop,
        completion: *xev.Completion,
        result: xev.Async.WaitError!void,
    ) xev.CallbackAction {
        const self = ud orelse return .disarm;
        _ = result catch |err| {
            err_handler.reportError(.transport, "Packet handoff notification failed", err);
            return foundation.readiness.repeat(loop, completion, !loop.stopped());
        };

        // 一次唤醒可能对应多个积压包，循环排空；notify 可能被合并，所以不能只处理一个。
        while (self.plane.coordinator.packetRouter().pop(self.plane.worker_id)) |packet| {
            switch (packet.listener) {
                .client => self.server_driver.handleHandoffPacket(&packet),
                .peer => if (self.peer_driver) |*peer| peer.handleHandoffPacket(&packet),
            }
        }
        return foundation.readiness.repeat(loop, completion, !loop.stopped());
    }

    /// 应用消息和原始包使用独立的唤醒源，互不消费对方的通知。
    fn messageCallback(
        ud: ?*Self,
        loop: *xev.Loop,
        completion: *xev.Completion,
        result: xev.Async.WaitError!void,
    ) xev.CallbackAction {
        const self = ud orelse return .disarm;
        _ = result catch |err| {
            err_handler.reportError(.transport, "App message notification failed", err);
            return foundation.readiness.repeat(loop, completion, !loop.stopped());
        };

        while (self.plane.coordinator.messageRouter().pop(self.plane.worker_id)) |message| {
            egress.deliverHandoff(&self.plane, message.realm, message.session, message.payload);
        }
        return foundation.readiness.repeat(loop, completion, !loop.stopped());
    }

    /// init 失败路径专用：关掉尚未交给 ServerDriver 的 socket。
    fn closeSocket(socket_fd: ?std.posix.socket_t) void {
        if (socket_fd) |fd| _ = std.c.close(fd);
    }
};
