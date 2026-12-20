//! app/bootstrap —— 进程与 Worker 编排（组合根）
//!
//! 这是各组件的「组装点」：创建 Coordinator、reuseport socket 组，拉起多 Worker 线程，
//! 并把 foundation / io / backend / control / worker 组件拼装成一个运行中的网关。
//! 除装配外不含业务逻辑，业务逻辑都在各自组件内部。

const std = @import("std");
const builtin = @import("builtin");

const backend = @import("../backend/mod.zig");
const control = @import("../control/mod.zig");
const foundation = @import("../foundation/mod.zig");
const listeners = @import("listeners.zig");
const worker_rt = @import("../worker/mod.zig");
const wss = @import("../wss/mod.zig");
const reload = @import("reload.zig");
const RuntimeConfig = @import("config.zig").RuntimeConfig;

/// Worker 启动同步闸门。
///
/// 多 Worker 模式下，主线程会先把整组 reuseport socket 建好、attach 好分类器，再一次性
/// 放行所有 Worker。若中途某个线程 spawn 失败，则以 run_workers=false 广播，让已就绪的
/// 线程直接退出，避免"socket 已交出但 Worker 没起来"导致 socket index 错位。
const WorkerStartGate = struct {
    io: std.Io,
    /// libxev 无关的一次性事件，set 后所有 wait 返回。
    event: std.Io.Event = .unset,
    /// true 表示放行运行，false 表示启动失败需要各 Worker 退出。
    run_workers: std.atomic.Value(bool) = .init(false),

    /// Worker 线程调用：阻塞直到主线程放行，返回是否应继续运行。
    fn wait(self: *WorkerStartGate) bool {
        self.event.waitUncancelable(self.io);
        return self.run_workers.load(.acquire);
    }

    /// 主线程调用：设置结果并唤醒所有等待的 Worker。
    fn release(self: *WorkerStartGate, run_workers: bool) void {
        self.run_workers.store(run_workers, .release);
        self.event.set(self.io);
    }
};

/// 传给每个 Worker 线程的启动上下文。
const WorkerStartContext = struct {
    allocator: std.mem.Allocator,
    thread_id: u8,
    config: *const RuntimeConfig,
    sockets: *listeners.Set,
    gate: *WorkerStartGate,
    coordinator: *control.Coordinator,
};

/// 供信号处理器访问的活跃 Coordinator。
///
/// 信号处理器只能触碰进程级状态、不能加锁或分配，因此这里用一个原子指针
/// 把 Coordinator 暴露给它，处理器本身只调用 requestShutdown（仅翻转一个
/// 原子标志）。真正的停机序列由各 Worker 在自己线程内推进。
var active_coordinator: std.atomic.Value(?*control.Coordinator) = .init(null);

fn handleShutdownSignal(_: std.c.SIG) callconv(.c) void {
    if (active_coordinator.load(.acquire)) |coordinator| coordinator.requestShutdown();
}

/// 安装 SIGTERM/SIGINT 处理器，使进程可以被优雅停机。
///
/// 没有它，Worker 的事件循环只能靠异常退出，drain 与 left 广播在生产路径上
/// 永远不会被触发。
fn installShutdownHandlers() void {
    if (builtin.os.tag == .windows) return;
    const action: std.posix.Sigaction = .{
        .handler = .{ .handler = handleShutdownSignal },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };
    std.posix.sigaction(std.posix.SIG.TERM, &action, null);
    std.posix.sigaction(std.posix.SIG.INT, &action, null);
}

/// 装配并运行网关：创建控制面，按线程数选择单/多 Worker 模式。
pub fn run(io_iface: std.Io, allocator: std.mem.Allocator, config: *RuntimeConfig, config_path: []const u8) !void {
    // 必须在拉起任何线程之前屏蔽 SIGHUP：屏蔽字会被后续线程继承，漏掉这一步就会有
    // 别的线程抢到这个信号并按默认动作终止进程。
    reload.blockSignal();
    defer backend.shutdownRelay();

    var coordinator = try control.Coordinator.init(io_iface, allocator, config.cluster);
    defer coordinator.deinit();
    try coordinator.start();
    defer {
        if (coordinator.state() == .running) coordinator.beginDrain() catch {};
        coordinator.stop();
    }

    // coordinator 的生命周期覆盖整个进程运行期，因此可以安全地暴露给信号处理器。
    active_coordinator.store(&coordinator, .release);
    defer active_coordinator.store(null, .release);
    installShutdownHandlers();

    // 配置热加载：只接受新增，形态与理由见 app/reload.zig。
    // 两个 defer 的 LIFO 顺序是有约束的——必须先停掉信号线程（它是两张表唯一的写者），
    // 再释放它分配的内存，而那时 Worker 也已经全部停止，不存在任何读者。
    var reloader = reload.Reloader.init(io_iface, allocator, config_path, config.source, &config.realms, &config.routes);
    defer reloader.deinit();
    const reload_thread = try reload.spawn(&reloader);
    defer reload.shutdown(&reloader, reload_thread);

    const address = config.server_quic.bind_address;
    std.log.info("Starting Gateway on {}.{}.{}.{}:{} (libxev: {s}) with {} threads...", .{
        address[0],
        address[1],
        address[2],
        address[3],
        config.server_quic.bind_port,
        @tagName(builtin.os.tag),
        config.threads,
    });

    if (config.threads <= 1) {
        return runSingleWorker(allocator, 0, config, .{}, &coordinator);
    }

    const groups = try listeners.Groups.init(allocator, config.threads, .{
        .client = foundation.net.initIp4(address, config.server_quic.bind_port),
        .peer = if (config.peer_quic) |peer| foundation.net.initIp4(peer.bind_address, peer.bind_port) else null,
        .wss = if (config.wss) |tls| foundation.net.initIp4(tls.bind_address, tls.bind_port) else null,
    });
    defer groups.deinit();

    const threads = try allocator.alloc(std.Thread, config.threads);
    defer allocator.free(threads);
    const contexts = try allocator.alloc(WorkerStartContext, config.threads);
    defer allocator.free(contexts);

    var gate: WorkerStartGate = .{ .io = io_iface };
    var spawned: usize = 0;
    for (threads, contexts, 0..) |*thread, *context, i| {
        context.* = .{
            .allocator = allocator,
            .thread_id = @intCast(i),
            .config = config,
            .sockets = &groups.workers[i],
            .gate = &gate,
            .coordinator = &coordinator,
        };
        thread.* = std.Thread.spawn(.{}, runGatedWorker, .{context}) catch |err| {
            gate.release(false);
            for (threads[0..spawned]) |started_thread| started_thread.join();
            return err;
        };
        spawned += 1;
    }

    gate.release(true);
    for (threads) |thread| thread.join();
}

/// Worker 线程入口：先等闸门放行，再运行 Worker 主循环。
/// 任一 Worker 异常退出都直接终止整个进程——因为 reuseport socket 从组里移除会导致
/// 后续 socket index 重排，破坏 CID→Worker 的固定映射，让存量连接被错误分流。
fn runGatedWorker(context: *const WorkerStartContext) void {
    if (!context.gate.wait()) return;
    runSingleWorker(
        context.allocator,
        context.thread_id,
        context.config,
        context.sockets.take(),
        context.coordinator,
    ) catch |err| {
        std.log.err("Gateway worker {} stopped: {}; terminating to preserve reuseport socket indexes", .{ context.thread_id, err });
        std.process.exit(1);
    };
}

/// 组装并运行单个 Worker：Worker 本体 + 异步 DNS + 后端传输。
fn runSingleWorker(
    allocator: std.mem.Allocator,
    thread_id: u8,
    config: *const RuntimeConfig,
    sockets: listeners.Set,
    coordinator: *control.Coordinator,
) !void {
    // WSS socket 在 listener 真正构造前仍由本函数持有。Worker/后端任一步初始化失败都
    // 必须归还它；Listener.init 成功后才转移所有权。
    var pending_wss = sockets.wss;
    defer if (pending_wss) |fd| {
        _ = std.c.close(fd);
    };

    var worker = try worker_rt.GatewayWorker.init(allocator, .{
        .config = config.server_quic,
        .worker_id = thread_id,
        .realms = &config.realms,
        .backend_poll_interval_ms = config.backend_poll_interval_ms,
        .socket_fd = sockets.client,
        .peer_listener = if (config.peer_quic) |peer_config|
            .{ .config = peer_config, .socket_fd = sockets.peer }
        else
            null,
        .coordinator = coordinator,
    });
    defer worker.deinit();

    const dns_resolver = try foundation.resolver.Cares.init(allocator, worker.event_loop);
    defer dns_resolver.deinit();

    // 每 Worker 一份的后端传输设施：每组 QUIC/TLS 参数一个客户端（1 socket / 1 picoquic 上下文 /
    // 1 定时器 / 1 份 GSO 缓冲）+ 一份共享接收槽位池。
    //
    // 它必须晚于所有 DirectTransport 销毁——那些 transport 在 deinit 里会把连接从池的
    // 索引上摘掉、把槽位还回来。下面 defer 的 LIFO 顺序正好保证了这一点：
    // transports 的 defer 注册得更晚，因此先执行。
    var backend_pool = try backend.BackendPool.init(allocator, worker.event_loop, config.backend_pool);
    defer backend_pool.deinit();

    var direct_factory = try backend.DirectFactory.init(
        allocator,
        dns_resolver.asResolver(),
        &backend_pool,
        config.routes.slots.len,
    );
    defer direct_factory.deinit();
    // Router uses the same installation path here and after a catalog reload.
    var nats_factory = backend.NatsFactory{ .allocator = allocator, .io = coordinator.io, .loop = worker.event_loop };
    defer nats_factory.deinit();
    try worker.attachRoutes(.{ .catalog = &config.routes, .direct = &direct_factory, .nats = &nats_factory });

    // 放在所有后端设施之后构造，使下面的 defer 最先执行：WSS 会话下线可能发布
    // session_offline，届时 DirectTransport 与 BackendPool 必须仍然存活。
    var wss_listener: ?wss.listener.Listener = null;
    defer if (wss_listener) |*listener| listener.deinitAfterLoopStopped();
    if (config.wss) |wss_config| {
        wss_listener = try wss.listener.Listener.init(
            allocator,
            worker.event_loop,
            .{
                .bind_address = wss_config.bind_address,
                .bind_port = wss_config.bind_port,
                .cert_file = wss_config.cert_file,
                .key_file = wss_config.key_file,
                .allowed_origins = wss_config.allowed_origins,
                .allow_missing_origin = wss_config.allow_missing_origin,
                .max_connections = wss_config.max_connections_per_worker,
                .max_queued_bytes = wss_config.max_queued_bytes,
                .max_queued_records = wss_config.max_queued_records,
                .tls_bio_capacity = wss_config.tls_bio_capacity,
                .handshake_timeout_ms = wss_config.handshake_timeout_ms,
            },
            worker.sessionHandler(),
            pending_wss,
        );
        pending_wss = null;
        worker.attachSessionAcceptor(wss_listener.?.asAcceptor());
    }
    try worker.run();
}
