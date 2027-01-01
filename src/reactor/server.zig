//! src/reactor/server.zig
//!
//! QUIC 服务端反应堆 (ServerDriver)
//!
//! 职责：
//! 1. 组装 Endpoint (协议) 和 IoLoop (IO)
//! 2. 管理发送缓冲区 (GSO Buffer)
//! 3. 驱动事件循环：收包 -> 协议处理 -> 发包 -> 定时器
//! 4. 按 CID 归属为入站报文选路：本 Worker 处理 / 交接给同机其他 Worker /
//!    经 forward 隧道转给其他节点
//!
//! 它不含应用层业务逻辑（认证、路由键、后端选择都在 worker 层），但确实承担
//! 集群数据面的选路决策——因为归属判断必须在报文进入 picoquic 之前完成。
//!
//! L4 回程状态（普通有状态 UDP LB 下的响应回流）不在本文件，见 return_path.zig；
//! 这里只在选路的四个点上调用它。

const std = @import("std");

const xev = @import("xev");

const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const net = foundation.net;
const io = @import("../io/mod.zig");
const cluster_cid = io.cid;
const handoff = io.handoff;
const forward = io.forward;
const quic = @import("../quic/mod.zig");
const endpoint = quic.endpoint;
const QUICConnection = quic.connection.Connection;
const return_path = @import("return_path.zig");

const packet_pump = @import("packet_pump.zig");

/// 单 Worker 的 QUIC 服务端驱动器。
/// 拥有 Endpoint/IoLoop，借用 packet_router 与可选 Sender；借用对象必须覆盖 Driver 生命周期。
pub const ServerDriver = struct {
    const Self = @This();

    endpoint: *endpoint.Endpoint,
    io_loop: io.loop.IoLoop,
    packet_router: *handoff.LocalPacketRouter,
    listener: Listener,
    /// L4 回程状态；仅在部署模式要求响应回流经原入口时创建，见 return_path.zig。
    return_tracker: ?return_path.Tracker = null,

    pump: packet_pump.Pump = .{},

    /// Only the public listener uses the client return-path tunnel.
    pub const Listener = union(handoff.ListenerKind) {
        client: ?forward.Sender,
        peer,

        fn sender(self: *const Listener) ?forward.Sender {
            return switch (self.*) {
                .client => |value| value,
                .peer => null,
            };
        }
    };

    pub const Error = return_path.Tracker.Error || endpoint.Endpoint.Error || io.loop.IoLoop.Error;

    /// 初始化驱动器并接管 socket_fd；packet_router 和客户端隧道只借用，不由 Driver 释放。
    pub fn init(
        allocator: std.mem.Allocator,
        config: quic.Config,
        node_id: u16,
        thread_id: u8,
        loop: *xev.Loop,
        socket_fd: ?std.posix.socket_t,
        packet_router: *handoff.LocalPacketRouter,
        listener: Listener,
    ) Error!Self {
        // IoLoop takes ownership of socket_fd immediately, including failure paths.
        var io_loop = try io.loop.IoLoop.init(allocator, config.bind_address, config.bind_port, loop, socket_fd);
        errdefer io_loop.deinit();
        io_loop.tuneListener();

        const ed = try endpoint.Endpoint.create(allocator, config, .{ .node_id = node_id, .worker_id = thread_id });
        errdefer ed.destroy();

        // 只有需要 L4 回程的部署模式才分配这份状态；anycast 模式下 owner 直接回客户端。
        var return_tracker: ?return_path.Tracker = null;
        errdefer if (return_tracker) |*tracker| tracker.deinit();
        if (listener.sender()) |sender| {
            if (sender.return_path_enabled) {
                return_tracker = try return_path.Tracker.init(
                    allocator,
                    sender.return_path_capacity,
                    sender.return_path_timeout_us,
                );
            }
        }

        return .{
            .endpoint = ed,
            .io_loop = io_loop,
            .packet_router = packet_router,
            .listener = listener,
            .return_tracker = return_tracker,
        };
    }

    /// 释放自有 IoLoop 与 Endpoint；调用方应先停止事件源。
    pub fn deinit(self: *Self) void {
        if (self.return_tracker) |*tracker| tracker.deinit();
        self.io_loop.deinit();
        self.endpoint.destroy();
    }

    /// 驱动和业务上下文就位后才注册 I/O，回调直接由 Endpoint 分派。
    pub fn start(self: *Self, callbacks: quic.endpoint.Callbacks) void {
        self.endpoint.callbacks = callbacks;
        self.io_loop.setCallbacks(self, handleUdpRecv, drive, 1);
        self.io_loop.start();

        std.log.info("ServerDriver active on port {}", .{self.io_loop.getLocalAddr().getPort()});
    }

    /// 从 libxev 注销 I/O 驱动；不释放 Driver。
    pub fn stop(self: *Self) void {
        self.io_loop.stop();
    }

    /// Flush bytes queued by application code that ran outside a client UDP
    /// receive callback (for example a completed backend response).
    /// Without this explicit drive, picoquic keeps the
    /// bytes until its next protocol timer, which can be as far as 10 seconds
    /// away on an otherwise idle client connection.
    pub fn flushApplicationWrites(self: *Self) void {
        // picoquic reindexes a connection on stream writes and DATAGRAMs.
        // A WSS-only event or an idle maintenance tick needs no packet pump.
        const next = self.endpoint.getNextWakeTime();
        if (next <= quic.c.currentTime()) self.processQuicEvents();
    }

    // ========================================================================
    // 核心驱动逻辑：入站选路、交接包处理、发包与定时器
    // ========================================================================

    /// libxev 收到 UDP 包后的入口。先判断这个包是否真的属于本 Worker：
    /// 若 CID 指向别的 Worker（内核误分流/NAT rebinding），交给本地包路由器转投；
    /// 否则直接喂给本地 picoquic 协议栈处理。
    fn handleUdpRecv(ctx: *anyopaque, data: []const u8, from: net.Address) void {
        const ts = quic.c.currentTime();
        const self = castSelf(ctx);
        if (self.routeInbound(data, from, ts)) return;
        // 报文归本 Worker：客户端已能直连本节点，此前的回程路径失效。
        if (self.return_tracker) |*tracker| tracker.forgetRoute(from);
        self.endpoint.handleIncomingPacket(data, from, self.io_loop.getLocalAddr(), ts);
    }

    /// 按 CID 归属为入站报文选路。已被转投时返回 true，归本 Worker 时返回 false。
    ///
    /// 三条出路：跨节点走 forward 隧道、同机跨 Worker 走交接队列、本 Worker 自己处理。
    ///
    /// **只有短包头（1-RTT）包的 CID 才被当作权威。** 长包头包（Initial / Handshake）
    /// 的 DCID 在握手期可能是**客户端自选的**——RFC 9000 允许客户端在首包里放任意
    /// 8–20 字节 DCID，而它与本网关签发的 CID v1 在字节上无法区分。若一并信任：
    ///
    /// - 客户端只要在首包 DCID 里填一个别的 `node_id`，就能驱使入口节点把自己的包
    ///   经隧道转给集群里任意节点，绕过 LB 的负载决策；
    /// - 更糟的是 `grantResponse` 会为每个这样的包分配一条回程授权，而回程表是定容的
    ///   ——伪造 `node_id` 的 Initial 包因此是一条把入口节点回程表打满的 DoS 通路。
    ///
    /// 代价是 anycast / l4_lb 模式下握手期的长包头包不再跨节点纠错。这个代价很小：
    /// 客户端在收到服务端首个响应后才拿到服务端签发的 CID，而握手那几十毫秒内
    /// anycast 路由漂移或有状态 LB 改后端都是罕见事件；连接迁移（NAT rebinding）发的
    /// 是 1-RTT 短包头包，不受影响。
    ///
    /// 反过来，内核 cBPF 仍然会按长包头里的 CID 做尽力而为的分流（见 reuseport.c）。
    /// 这正是 Worker 级放置提示的机制：客户端自选的 initial DCID 只影响"落在哪个
    /// Worker"，改不了"落在哪个节点"，也拿不到任何授权——提示不是凭据。
    fn routeInbound(self: *Self, data: []const u8, from: net.Address, ts: u64) bool {
        const local = self.endpoint.owner;
        const owner = packetOwner(data) orelse blk: {
            // 没有内核分流时，Peer 长包头的 DCID 只提示本机 Worker，不能进入隧道。
            if (self.listener != .peer or data.len < 6 + cluster_cid.length or
                data[0] & 0x80 == 0 or data[5] != cluster_cid.length) return false;
            const hint = cluster_cid.parse(data[6..][0..cluster_cid.length]) orelse return false;
            if (hint.node_id != local.node_id or hint.worker_id >= self.packet_router.queues.len) return false;
            break :blk hint;
        };
        if (owner.node_id != local.node_id) {
            const sender = self.listener.sender() orelse return true;
            // 必须先登记授权再转发：owner 的响应回到本节点时要凭它放行。
            if (sender.return_path_enabled) {
                const tracker = if (self.return_tracker) |*value| value else return true;
                tracker.grantResponse(from, owner.node_id, owner.worker_id, ts);
            }
            sender.sendRequest(owner.node_id, owner.worker_id, local.worker_id, data, from) catch |err| {
                err_handler.reportError(.transport, "Cross-node packet forwarding failed", err);
            };
            return true;
        }

        if (owner.worker_id != local.worker_id) {
            self.packet_router.send(owner.worker_id, .{
                .listener = std.meta.activeTag(self.listener),
                .payload = data,
                .addr_from = from,
                .received_time = ts,
            }) catch |err| {
                err_handler.reportError(.transport, "Cross-Worker packet handoff failed", err);
            };
            return true;
        }

        return false;
    }

    /// 处理由本 Worker 从交接队列取出的报文。
    ///
    /// 来源有两种：同机其他 Worker 误收后转投（无 tunnel 元数据），
    /// 或其他节点经 forward 隧道送来的 request/response（带 tunnel 元数据）。
    pub fn handleHandoffPacket(self: *Self, packet: *const handoff.ForwardPacket) void {
        std.debug.assert(packet.listener == std.meta.activeTag(self.listener));
        const metadata = packet.tunnel orelse {
            if (self.return_tracker) |*tracker| tracker.forgetRoute(packet.addr_from);
            self.processForwardedPacket(packet.payload, packet.addr_from, packet.received_time);
            return;
        };
        switch (metadata.kind) {
            .request => {
                // 本节点是 owner：记住响应要经由哪个入口回去。
                if (self.return_tracker) |*tracker| {
                    tracker.rememberRoute(
                        packet.addr_from,
                        metadata.source_node_id,
                        metadata.source_worker_id,
                        quic.c.currentTime(),
                    );
                }
                self.processForwardedPacket(packet.payload, packet.addr_from, 0);
            },
            .response => self.handleReturnResponse(packet, metadata),
        }
    }

    /// 入口 Worker 只发送与此前请求转发记录匹配的回程响应，避免隧道成为 UDP 反射器。
    fn handleReturnResponse(self: *Self, packet: *const handoff.ForwardPacket, metadata: handoff.TunnelMetadata) void {
        const tracker = if (self.return_tracker) |*value| value else return;
        if (!tracker.isGranted(packet.addr_from, metadata, quic.c.currentTime())) return;
        self.io_loop.send(packet.payload, packet.addr_from) catch |err| {
            err_handler.reportError(.transport, "L4 return UDP send failed", err);
        };
    }

    /// 把已确认归属本 Worker 的包喂给协议栈并驱动一次状态机（发包 + 更新定时器）。
    fn processForwardedPacket(self: *Self, data: []const u8, from: net.Address, ts: u64) void {
        const received_at = if (ts == 0) quic.c.currentTime() else ts;
        self.endpoint.handleIncomingPacket(data, from, self.io_loop.getLocalAddr(), received_at);
        self.processQuicEvents();
    }

    /// 只从短包头读取网关固定长度的 CID。长包头交给当前节点的 picoquic 处理。
    fn packetOwner(data: []const u8) ?cluster_cid.Fields {
        if (data.len < 1 + cluster_cid.length or data[0] & 0x80 != 0) return null;
        return cluster_cid.parse(data[1..][0..cluster_cid.length]);
    }

    /// Called once after a UDP burst and on protocol deadlines.
    fn drive(ctx: *anyopaque) void {
        castSelf(ctx).processQuicEvents();
    }

    fn processQuicEvents(self: *Self) void {
        const path: ?packet_pump.ReturnPath = if (self.return_tracker) |*tracker| .{
            .tracker = tracker,
            .sender = self.listener.sender().?,
            .worker_id = self.endpoint.owner.worker_id,
        } else null;
        self.pump.drive(self.endpoint, &self.io_loop, path);
    }

    inline fn castSelf(ctx: *anyopaque) *Self {
        return @as(*Self, @ptrCast(@alignCast(ctx)));
    }
};

test "packet owner parses CID v1 node and Worker" {
    const encoded = cluster_cid.encode(513, 7, .{ 1, 2, 3, 4, 5, 6 });
    var packet: [1 + cluster_cid.length]u8 = undefined;
    packet[0] = 0x40;
    @memcpy(packet[1..], &encoded);
    for (0..packet.len) |size| try std.testing.expect(ServerDriver.packetOwner(packet[0..size]) == null);
    packet[0] = 0xc0;
    try std.testing.expect(ServerDriver.packetOwner(&packet) == null);
    packet[0] = 0x40;
    const owner = ServerDriver.packetOwner(&packet).?;
    try std.testing.expectEqual(@as(u16, 513), owner.node_id);
    try std.testing.expectEqual(@as(u8, 7), owner.worker_id);
}

// l4_lb 模式的回程接线回归测试。
//
// return_path.zig 的单元测试只覆盖两张表自身的行为，无法发现 ServerDriver
// 漏接线——比如转发前忘记登记授权，或收到 request 忘记记住回程。这类缺陷
// 只在生产环境发生错投时才暴露，而那时没人在看日志。
//
// 这里用 Sender 桩绕开真实 UDP 隧道（forward 的线路编解码有自己的单元测试），
// 直接验证三个接线点：转发前必须先授权、收到 request 必须记回程、
// 授权必须精确到 node + worker。
test "l4_lb mode wires response grants and owner routes" {
    const Recorder = struct {
        kind: ?handoff.TunnelKind = null,
        target_node_id: u16 = 0,
        calls: usize = 0,

        fn send(
            ptr: *anyopaque,
            kind: handoff.TunnelKind,
            target_node_id: u16,
            target_worker_id: u8,
            source_worker_id: u8,
            payload: []const u8,
            client_address: net.Address,
        ) anyerror!void {
            _ = target_worker_id;
            _ = source_worker_id;
            _ = payload;
            _ = client_address;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.kind = kind;
            self.target_node_id = target_node_id;
            self.calls += 1;
        }
    };

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var router = try handoff.LocalPacketRouter.init(std.testing.io, std.testing.allocator, 1, 4);
    defer router.deinit();

    var recorder: Recorder = .{};
    const config: quic.Config = .{
        .cert_file = "server.crt",
        .key_file = "server.key",
        .bind_address = .{ 127, 0, 0, 1 },
        .verify_cert = false,
    };

    var driver = try ServerDriver.init(std.testing.allocator, config, 1, 0, &loop, null, &router, .{ .client = .{
        .ptr = &recorder,
        .return_path_enabled = true,
        .return_path_capacity = 8,
        .return_path_timeout_us = 60 * std.time.us_per_s,
        .sendFn = Recorder.send,
    } });
    defer driver.deinit();
    // 必须 start：本测试会走到 processForwardedPacket，而定时器 completion 只在
    // start 时初始化，否则读取其状态是未定义行为。
    driver.start(.{});

    const client = net.initIp4(.{ 203, 0, 113, 5 }, 40000);
    const now = quic.c.currentTime();

    // 构造 CID 指向 node 2 / worker 3 的短头包；本节点是 node 1，应转发出去。
    const encoded = cluster_cid.encode(2, 3, .{ 9, 8, 7, 6, 5, 4 });
    var foreign: [1 + cluster_cid.length]u8 = undefined;
    foreign[0] = 0x40;
    @memcpy(foreign[1..], &encoded);

    const initial = [_]u8{ 0xc0, 0, 0, 0, 1, cluster_cid.length } ++ encoded;
    try std.testing.expect(!driver.routeInbound(&initial, client, now));
    try std.testing.expectEqual(0, recorder.calls);
    try std.testing.expect(driver.routeInbound(&foreign, client, now));
    try std.testing.expectEqual(@as(usize, 1), recorder.calls);
    try std.testing.expectEqual(handoff.TunnelKind.request, recorder.kind.?);
    try std.testing.expectEqual(@as(u16, 2), recorder.target_node_id);

    // 授权必须精确到 node + worker：只有 CID 指向的那个 Worker 能回包。
    const tracker = &driver.return_tracker.?;
    try std.testing.expect(tracker.isGranted(client, .{ .kind = .response, .source_node_id = 2, .source_worker_id = 3 }, now));
    try std.testing.expect(!tracker.isGranted(client, .{ .kind = .response, .source_node_id = 2, .source_worker_id = 4 }, now));
    try std.testing.expect(!tracker.isGranted(client, .{ .kind = .response, .source_node_id = 9, .source_worker_id = 3 }, now));

    // owner 侧：收到 request 隧道包后必须记住响应要回到哪个入口。
    try std.testing.expect(tracker.lookupRoute(client, now) == null);
    const inbound: handoff.ForwardPacket = .{
        .payload = &foreign,
        .addr_from = client,
        .tunnel = .{ .kind = .request, .source_node_id = 7, .source_worker_id = 1 },
    };
    driver.handleHandoffPacket(&inbound);
    const route = tracker.lookupRoute(client, quic.c.currentTime()).?;
    try std.testing.expectEqual(@as(u16, 7), route.node_id);
    try std.testing.expectEqual(@as(u8, 1), route.worker_id);

    // 客户端随后直连本节点时回程记录必须失效，否则响应会被绕回一个不再需要的入口。
    // 走完整的收包入口，验证 handleUdpRecv 确实接上了 forgetRoute。
    const local_packet = [_]u8{ 0x40, 1, 2, 3 };
    try std.testing.expect(!driver.routeInbound(&local_packet, client, quic.c.currentTime()));
    ServerDriver.handleUdpRecv(&driver, &local_packet, client);
    try std.testing.expect(tracker.lookupRoute(client, quic.c.currentTime()) == null);
}

// 端到端握手回归测试。
//
// 这条测试同时守住两个曾经让服务端完全不可用的缺陷：
//   1. ALPN 必须以裸 C 字符串传给 picoquic。传成 TLS 长度前缀格式时，
//      picoquic 用 strlen 比较，服务端必然回 no_application_protocol。
//   2. picoquic 的 local_cnxid_length 必须显式设为集群 CID 长度。
//      保持默认 8 字节时，本端签发的 12 字节 CID 无法被自己查到，
//      握手后续报文全部查表 miss。
//
// 因此"客户端与服务端都收到 ready 回调"这一个断言即可覆盖两者：
// 任一缺陷存在，握手都无法完成。
/// 跑一次真实的 loopback 握手，返回双方是否都收到 ready 回调。
///
/// `placement_hint` 原样透传给客户端的 initial DCID（见 client.connectAddress）。
fn runLoopbackHandshake(placement_hint: ?[cluster_cid.length]u8) !bool {
    const AsyncClient = @import("client.zig").AsyncClient;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var router = try handoff.LocalPacketRouter.init(std.testing.io, std.testing.allocator, 1, 4);
    defer router.deinit();

    const Probe = struct {
        server_ready: bool = false,
        client_ready: bool = false,

        fn onServerConnection(ctx: ?*anyopaque, conn: *QUICConnection) void {
            _ = conn;
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.server_ready = true;
        }

        fn onClientConnection(ctx: ?*anyopaque, conn: *QUICConnection) void {
            _ = conn;
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.client_ready = true;
        }
    };
    var probe: Probe = .{};

    const server_config: quic.Config = .{
        .cert_file = "server.crt",
        .key_file = "server.key",
        .bind_address = .{ 127, 0, 0, 1 },
        .verify_cert = false,
    };

    var driver = try ServerDriver.init(
        std.testing.allocator,
        server_config,
        1,
        0,
        &loop,
        null,
        &router,
        .{ .client = null },
    );
    defer driver.deinit();
    driver.start(.{ .context = &probe, .on_ready = Probe.onServerConnection });

    const server_port = driver.io_loop.getLocalAddr().getPort();
    try std.testing.expect(server_port != 0);

    const client_config: quic.Config = .{
        .bind_address = .{ 127, 0, 0, 1 },
        .verify_cert = false,
    };

    var client = try AsyncClient.init(std.testing.allocator, client_config, &loop);
    defer client.deinit();
    client.start(.{ .context = &probe, .on_ready = Probe.onClientConnection });

    _ = try client.connectAddress(net.initIp4(.{ 127, 0, 0, 1 }, server_port), "localhost", placement_hint);

    // 单线程内交替驱动服务端与客户端，直到双方就绪或超时。
    var elapsed_ms: usize = 0;
    while (elapsed_ms < 5000) : (elapsed_ms += 1) {
        try loop.run(.no_wait);
        if (probe.server_ready and probe.client_ready) break;
        try std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1), .awake);
    }

    return probe.server_ready and probe.client_ready;
}

test "server and client complete a real QUIC handshake" {
    try std.testing.expect(try runLoopbackHandshake(null));
}

// Worker 级亲和的支点验证（设计文档 §8.5 策略 B / §13）。
//
// 客户端自选一个 12 字节的 CID v1 作为 initial DCID，里面的 worker_id 故意与服务端
// 自己的（0）不同。要证明的是两件事：
//
// 1. picoquic 服务端接受这种自选 DCID——它只拒绝短于 8 字节的（packet.c 的 initial
//    包筛查，`PICOQUIC_ENFORCED_INITIAL_CID_LENGTH`），12 字节合法。
// 2. 它不会干扰服务端自己签发的 CID，握手照常完成。
//
// 分流那一半不在这里：reuseport 分类器只看 DCID 的 magic/version/worker_id，不区分
// 这个 CID 是谁选的，已由 reuseport.zig 的用例覆盖。内核 BPF 本身是 Linux only，
// macOS 上 attach 是空实现，只能在真实 Linux 上端到端验证。
test "a client-chosen 12-byte CID v1 as initial DCID still completes the handshake" {
    const hint = cluster_cid.encode(7, 3, .{ 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF });
    try std.testing.expect(try runLoopbackHandshake(hint));
}

test "a local handoff identifies the listener even for identical packet and owner" {
    const t = std.testing;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var router = try handoff.LocalPacketRouter.init(t.io, t.allocator, 2, 4);
    defer router.deinit();
    const config = quic.Config{
        .cert_file = "server.crt",
        .key_file = "server.key",
        .bind_address = .{ 127, 0, 0, 1 },
        .verify_cert = false,
    };
    var public = try ServerDriver.init(t.allocator, config, 1, 0, &loop, null, &router, .{ .client = null });
    defer public.deinit();
    var peer = try ServerDriver.init(t.allocator, config, 1, 0, &loop, null, &router, .peer);
    defer peer.deinit();

    const from = net.initIp4(.{ 127, 0, 0, 1 }, 46011);
    var wire: [1 + cluster_cid.length]u8 = undefined;
    wire[0] = 0x40;
    @memcpy(wire[1..], &cluster_cid.encode(1, 1, .{ 1, 2, 3, 4, 5, 6 }));
    try t.expect(public.routeInbound(&wire, from, 100));
    try t.expect(peer.routeInbound(&wire, from, 100));
    for ([_]handoff.ListenerKind{ .client, .peer }) |expected| {
        const packet = router.pop(1) orelse return error.MissingPacket;
        try t.expectEqual(expected, packet.listener);
        try t.expectEqualSlices(u8, &wire, packet.payload);
        try t.expect(packet.tunnel == null);
    }
    // A Peer Initial or Handshake may select a local Worker, never a remote node.
    var initial = [_]u8{ 0xc0, 0, 0, 0, 1, cluster_cid.length } ++ cluster_cid.encode(1, 1, @splat(7));
    try t.expect(!public.routeInbound(&initial, from, 100));
    try t.expect(peer.routeInbound(&initial, from, 100));
    const packet = router.pop(1) orelse return error.MissingPacket;
    try t.expectEqual(handoff.ListenerKind.peer, packet.listener);
    try t.expectEqualSlices(u8, &initial, packet.payload);
    try t.expect(packet.tunnel == null);
    for (0..initial.len) |end| try t.expect(!peer.routeInbound(initial[0..end], from, 100));
    initial[6 + cluster_cid.worker_offset] = 2;
    try t.expect(!peer.routeInbound(&initial, from, 100));
    @memcpy(initial[6..], &cluster_cid.encode(2, 1, @splat(7)));
    try t.expect(!peer.routeInbound(&initial, from, 100));
    try t.expect(router.pop(1) == null);
}
