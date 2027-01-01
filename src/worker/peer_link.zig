//! 节点间应用层投递的**出站**链路（设计文档 §8.5）
//!
//! 本节点作为 QUIC 客户端连到对等网关节点的集群端口，在上面说**同一套帧协议**：
//! `.peer` / `.multicast` 的 OPEN + 目标列表。对面收到的是一条 peer-initiated 流，
//! 走的正是它已经写好的扇出路径（`fanout.deliverFromPeer`）——不需要新的线格式，
//! 也不需要新的分派分支。
//!
//! > 一个网关节点，对它的对等节点来说，就是"一个会推送的后端"。
//!
//! ## 为什么不是 forward 隧道
//!
//! 那条隧道是裸 UDP：单个数据报载荷上限 65507，扣掉隧道自己的 32 字节头 + 最多
//! 16 字节地址 + 32 字节 HMAC 只剩 65427，而应用帧上限是 8 + 65535 = 65543。
//! **一整帧塞不进一个数据报，这是算术，不是设计选择。** 给隧道加分片重组等于在 UDP
//! 上重新实现一遍 QUIC 已经做好的事（分片 id、乱序、超时回收、丢一片全帧作废）。
//!
//! 走 QUIC 之后帧长不再有额外上限，而且可靠有序、拥塞控制、加密全部免费。
//!
//! ## realm 怎么带：零新增线格式
//!
//! `.peer` / `.multicast` 的 OPEN 里 `group + route_key` 那两字节本来就是保留的
//! （§5.1 说明它们只在有路由键的目的地下有意义），而 `RealmId` 恰好是 u16。
//! 发送前把 realm 打进这两字节即可（`FrameHeader.encode` 把它们写在偏移 6、7）。
//!
//! 它只在**对等节点连接**上被这样解释——那一侧的判据是"这条连接从集群监听器进来"，
//! 而集群监听器要求集群 CA 签发的客户端证书。客户端/后端连接上这两字节仍然是保留字节。
//!
//! ## 身份：mTLS，没有应用层握手
//!
//! 我们出示 `cluster.peer_cert_file` / `peer_key_file`（集群 CA 签发），并用
//! `peer_ca_file` 校验对端。对面那个端口开了 `require_client_auth`，所以
//! "握手成功"就等价于"双方都是网关节点"。因此这里**没有** cluster_hello、
//! 没有 nonce、没有 HMAC、没有防重放窗口、没有时钟依赖。
//!
//! ## 为什么自己持有一个 AsyncClient 而不复用 backend/pool.zig 的那个
//!
//! 两条理由：
//!
//! 1. **TLS 参数不同**。后端连接用的是后端那套证书，集群链路用集群 CA 签发的客户端
//!    证书。独立的客户端让集群身份与业务后端各自管理。
//! 2. **不需要接收池**。跨节点投递是单向的：一次性投递写完就 fin，流式会话在一条专属
//!    流上连写多帧（§5.3），两种形态对面都不回任何内容。所以这里一个字节的接收缓冲
//!    都不用留，复用那个带 8 MiB 槽位池的结构是浪费。
//!
//! 链路数是"对等节点数"量级（几十），所以 cnx → 链路的定位直接线性扫描，
//! 不像后端连接那样需要哈希索引。

const std = @import("std");
const xev = @import("xev");

const control = @import("../control/mod.zig");
const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../protocol/mod.zig");
const codec = protocol.codec;
const quic = @import("../quic/mod.zig");
const QUICConnection = quic.connection.Connection;
const reactor = @import("../reactor/mod.zig");
const AsyncClient = reactor.client.AsyncClient;
const cid = @import("../io/mod.zig").cid;

/// 一条链路的生命周期状态。
///
/// 与 `backend/direct.zig` 的 `ConnState` 同形，理由也相同：用显式状态机而不是
/// connected/connecting 两个 bool，后者无法表达"曾经连上、现在断了、可以重连"，
/// 会让断开后 connecting 永远停在 true。
const LinkState = enum { idle, connecting, ready, backoff };

pub const Error = error{OutOfMemory};

/// 一条到某个对等节点的链路。
const Link = struct {
    /// 0 表示这个槽位空闲。
    node_id: u16 = 0,
    incarnation: u32 = 0,
    cnx: ?quic.c.QuicCnx = null,
    state: LinkState = .idle,
    keep_alive: bool = false,
    failure_count: u32 = 0,
    retry_at: u64 = 0,
    /// 下一条客户端发起的双向流 id（从 0 开始，每次 +4）。
    next_stream_id: u64 = 0,
    /// 连接世代，每次握手成功 +1。
    ///
    /// 只给流式会话用（`Stream.epoch`）：一次性投递写完就结束，不关心链路此后
    /// 是否重连；而会话要在同一条流上写很多帧，必须能发现"这条流所在的连接
    /// 已经不是当初那条了"。
    epoch: u64 = 0,

    fn canConnect(self: *const Link, now: u64) bool {
        return self.state == .idle or (self.state == .backoff and now >= self.retry_at);
    }
};

/// 对等链路上一条属于某个流式会话的专属流（设计文档 §5.3）。
///
/// 跨节点这一跳的会话身份就是它——帧头里塞不进会话号（只有一个保留字节，
/// realm 提示已经占了两个），而对等链路本来就是 QUIC，一条流天然就是一个会话。
/// 接收节点看到的形态与后端直连时完全一样：OPEN 然后 DATA。
pub const Stream = struct {
    node_id: u16,
    /// 开这条流时链路的连接世代。
    ///
    /// 链路断了重连之后，同一个流号在新连接上是另一条流（很可能根本不存在）。
    /// 少了这道校验，一次重连就会让会话的后半段被写进一条陌生的流里。
    epoch: u64,
    stream_id: u64,
};

pub const PeerLinks = struct {
    allocator: std.mem.Allocator,
    event_loop: *xev.Loop,
    coordinator: *control.Coordinator,
    peer_port: u16,
    worker_id: u8,

    /// 首次预热或按需拨号时创建。无其他可投递节点时无需打开 socket。
    client: ?AsyncClient,
    /// 建客户端用的配置（含我方证书与集群 CA）。
    client_config: quic.Config,

    links: []Link,
    // 同一节点离开后可能占用另一个槽，世代必须在整张表内唯一。
    next_epoch: u64 = 0,

    /// 打 realm 补丁用的缓冲：原帧字节是借用的，不能就地改。
    ///
    /// 一份就够——`Delivery.send` 是同步的，写完就交给 picoquic 了（它会把负载拷进自己的
    /// 发送队列），本函数返回后这块缓冲即可复用。
    scratch: []u8,

    /// 可观测量：成功递交给 QUIC 的帧数与因链路不可用而被拒的帧数。
    sent: u64 = 0,
    refused: u64 = 0,
    prewarm_attempts: u64 = 0,
    prewarm_cursor: usize = 0,

    pub fn init(
        allocator: std.mem.Allocator,
        event_loop: *xev.Loop,
        coordinator: *control.Coordinator,
        worker_id: u8,
        peer_quic: quic.Config,
    ) Error!PeerLinks {
        const links = try allocator.alloc(Link, peer_quic.max_connections);
        errdefer allocator.free(links);
        @memset(links, .{});

        const scratch = try allocator.alloc(u8, codec.MAX_FRAME_SIZE);
        errdefer allocator.free(scratch);

        // 服务端那套配置拿来做客户端：证书与 CA 照用，但绑定端口要交给系统随机分配，
        // 而 require_client_auth 是服务端角色的开关，客户端角色下没有意义。
        var client_config = peer_quic;
        client_config.bind_port = 0;
        client_config.require_client_auth = false;

        return .{
            .allocator = allocator,
            .event_loop = event_loop,
            .coordinator = coordinator,
            .peer_port = peer_quic.bind_port,
            .worker_id = worker_id,
            .client = null,
            .client_config = client_config,
            .links = links,
            .scratch = scratch,
        };
    }

    pub fn deinit(self: *PeerLinks) void {
        // 先逐条优雅关闭，再释放客户端：`AsyncClient.deinit` 不持有连接列表，
        // 不会替我们发 CONNECTION_CLOSE（见 reactor/client.zig）。
        for (self.links) |*link| self.detach(link);
        if (self.client) |*client| client.deinit();
        self.client = null;
        self.allocator.free(self.links);
        self.allocator.free(self.scratch);
    }

    /// Borrow one OPEN for a synchronous fanout. The next batch may reuse
    /// scratch, so a streaming session retains only the returned Stream.
    pub fn prepare(self: *PeerLinks, realm: u16, bytes: []const u8, fin: bool) ?Delivery {
        const frame = codec.parseExactFrame(bytes) catch return self.rejectDelivery();
        const header = frame.header.withRealmHint(realm) orelse return self.rejectDelivery();
        if (header.isLast() != fin) return self.rejectDelivery();
        return .{
            .links = self,
            .bytes = bytes,
            .fin = fin,
            .patch = if (frame.header.realmHint() == realm) null else header,
        };
    }

    fn rejectDelivery(self: *PeerLinks) ?Delivery {
        self.refused += 1;
        return null;
    }

    pub const Delivery = struct {
        links: *PeerLinks,
        bytes: []const u8,
        fin: bool,
        patch: ?protocol.frame.FrameHeader,

        /// Materialize once, and only if a ready link needs a different realm.
        fn payload(self: *Delivery) []const u8 {
            if (self.patch) |header| {
                const out = self.links.scratch[0..self.bytes.len];
                const size = header.encode(out) catch unreachable;
                @memcpy(out[size..], self.bytes[size..]);
                self.bytes = out;
                self.patch = null;
            }
            return self.bytes;
        }

        /// Acceptance means QUIC took the write. A cold link starts connecting
        /// and refuses this delivery without reserving a stream or queueing it.
        pub fn send(self: *Delivery, node_id: u16) ?Stream {
            const links = self.links;
            const link = links.readyLink(node_id, quic.c.currentTime()) orelse return null;
            const next = quic.StreamType.following(link.next_stream_id) catch {
                links.refused += 1;
                return null;
            };
            const stream = Stream{ .node_id = node_id, .epoch = link.epoch, .stream_id = link.next_stream_id };
            link.next_stream_id = next;
            if (!links.write(link, stream.stream_id, self.payload(), self.fin)) return null;
            return stream;
        }
    };

    /// 在一条已经开好的会话流上继续写一帧。
    ///
    /// **不打 realm 补丁**：DATA 帧只有 4 字节头，没有那两个保留字节可用。接收侧
    /// 也不需要——它按流定位会话，realm 在 OPEN 那一刻就已经记住了。
    ///
    /// 世代失配即返回 false：链路重连之后那条流在新连接上并不存在，继续往里写
    /// 只会在一条陌生的流上拼出半段字节流。
    pub fn sendOn(self: *PeerLinks, stream: Stream, frame_bytes: []const u8, is_last: bool) bool {
        const link = self.sessionLink(stream) orelse {
            self.refused += 1;
            return false;
        };
        return self.write(link, stream.stream_id, frame_bytes, is_last);
    }

    /// 作废一条会话流：让对面立刻知道这段字节流不完整。
    ///
    /// 用 RESET_STREAM 而不是 fin：fin 的含义是"完整结束"，对面会把半段当成整段
    /// 继续投给客户端。世代失配时什么也不做——那条流所在的连接已经没了。
    pub fn resetSession(self: *PeerLinks, stream: Stream) void {
        const link = self.sessionLink(stream) orelse return;
        const cnx_handle = link.cnx orelse return;
        var conn = QUICConnection.fromRaw(cnx_handle);
        conn.closeStream(stream.stream_id);
        self.client.?.flush();
    }

    /// 队列过载只重置当前推送流，底层链路故障才触发重连。
    fn write(self: *PeerLinks, link: *Link, stream_id: u64, bytes: []const u8, is_last: bool) bool {
        if (self.client) |*client| client.flushIfDue(link.cnx);
        const cnx_handle = link.cnx orelse {
            self.refused += 1;
            return false;
        };
        var conn = QUICConnection.fromRaw(cnx_handle);
        conn.writeBounded(stream_id, bytes, is_last) catch |write_err| {
            // STOP 后续写也会失败。连接仍就绪时只中止当前流，保留同连接的其他推送。
            if (conn.isConnected()) {
                conn.closeStream(stream_id);
                self.client.?.flush();
            } else {
                err_handler.reportError(.transport, "Failed to write to peer link", write_err);
                self.fail(link, quic.c.currentTime());
                self.client.?.closeConnection(cnx_handle);
            }
            self.refused += 1;
            return false;
        };
        // Peer links have a separate QUIC endpoint. The client-facing
        // driver's flush cannot wake this socket after an application write.
        self.client.?.flush();
        self.sent += 1;
        return true;
    }

    /// 取一条就绪的链路；没就绪时顺手发起建连并计一次拒绝。
    fn readyLink(self: *PeerLinks, node_id: u16, now: u64) ?*Link {
        const stopping = self.coordinator.shutdownRequested();
        const link = (if (stopping) self.findLink(node_id) else self.linkFor(node_id)) orelse {
            self.refused += 1;
            return null;
        };
        if (link.state != .ready) {
            if (!stopping and link.canConnect(now)) {
                if (self.peerMember(node_id)) |member| self.connect(link, member, now) else self.fail(link, now);
            }
            self.refused += 1;
            return null;
        }
        return link;
    }

    pub fn readyCount(self: *const PeerLinks) usize {
        var ready: usize = 0;
        for (self.links) |link| {
            if (link.state == .ready) ready += 1;
        }
        return ready;
    }

    /// 维护定时器推进原有退避，并且每次最多预热一个新节点。表中已有连接
    /// （含退避中的槽）达到有效上限的一半后，只允许按需拨号。
    pub fn poll(self: *PeerLinks, now: u64, view: foundation.placement.View) void {
        if (self.coordinator.shutdownRequested()) return;
        var used: usize = 0;
        for (self.links) |*link| {
            if (link.node_id == 0) continue;
            used += 1;
            const peer = self.peerMember(link.node_id);
            // 离开后允许已有流自然结束，空闲连接不再保活。
            if (link.state == .ready and link.keep_alive != (peer != null)) {
                link.keep_alive = peer != null;
                QUICConnection.fromRaw(link.cnx.?).setKeepAlive(link.keep_alive);
            }
            if (peer) |member| {
                // 普通反驳只加一。旧版节点也可能一直以 0 运行，换代时同样要重拨。
                if (member.incarnation > link.incarnation +| 1) {
                    self.detach(link);
                    link.* = .{ .node_id = member.node_id };
                }
                link.incarnation = member.incarnation;
                if (link.canConnect(now)) self.connect(link, member, now);
                continue;
            }
            // 已断开的节点离开双查窗口后释放历史槽位，排空期间的活流仍可完成。
            if (link.state == .backoff and
                std.mem.indexOfScalar(u16, view.nodes, link.node_id) == null and
                std.mem.indexOfScalar(u16, view.prev_nodes, link.node_id) == null)
            {
                link.* = .{};
                used -= 1;
            }
        }

        // nodeSnapshot 总把本节点放在首位。各节点和 Worker 错开起点，快照变化后
        // 重新取模。每 tick 仅检查一个候选，不扫描整张成员表寻找尚未建连的节点。
        if (view.nodes.len <= 1 or used >= self.links.len / 2) return;
        const candidates = view.nodes[1..];
        const offset = @as(usize, view.self.node_id) + view.self.worker_id;
        const node = candidates[(self.prewarm_cursor + offset) % candidates.len];
        self.prewarm_cursor = (self.prewarm_cursor + 1) % candidates.len;
        if (node == view.self.node_id or self.findLink(node) != null) return;
        const member = self.peerMember(node) orelse return;
        const link = self.linkFor(node) orelse return;
        self.prewarm_attempts +%= 1;
        self.connect(link, member, now);
    }

    // ------------------------------------------------------------------------
    // 内部
    // ------------------------------------------------------------------------

    fn findLink(self: *PeerLinks, node_id: u16) ?*Link {
        if (node_id == 0) return null;
        for (self.links) |*link| if (link.node_id == node_id) return link;
        return null;
    }

    /// 找到或占用一个槽位；表满时返回 null。
    fn linkFor(self: *PeerLinks, node_id: u16) ?*Link {
        if (node_id == 0) return null;
        var free: ?*Link = null;
        for (self.links) |*link| {
            if (link.node_id == node_id) return link;
            if (link.node_id == 0 and free == null) free = link;
        }
        const slot = free orelse {
            std.log.warn("[PEER] no free peer link slot for node {}", .{node_id});
            return null;
        };
        slot.* = .{ .node_id = node_id };
        return slot;
    }

    fn detach(self: *PeerLinks, link: *Link) void {
        const handle = link.cnx orelse return;
        link.cnx = null;
        self.client.?.closeConnection(handle);
    }

    fn connect(self: *PeerLinks, link: *Link, member: control.membership.Member, now: u64) void {
        link.incarnation = member.incarnation;
        const address = foundation.net.withPort(member.address, self.peer_port);
        const client = self.acquireClient() catch {
            self.fail(link, now);
            return;
        };

        link.state = .connecting;
        // 对等 Worker 尽量一一对应，避免同一节点的预热连接挤到同一个接收端。
        const hint = cid.generate(member.node_id, self.worker_id);
        link.cnx = client.connectAddress(address, peer_server_name, hint) catch {
            self.fail(link, now);
            return;
        };
    }

    /// 建连/连接失败：安排指数退避。
    fn fail(self: *PeerLinks, link: *Link, now: u64) void {
        _ = self;
        link.cnx = null;
        link.retry_at = foundation.backoff.retryAt(now, &link.failure_count);
        link.state = .backoff;
    }

    fn sessionLink(self: *PeerLinks, stream: Stream) ?*Link {
        const link = self.findLink(stream.node_id) orelse return null;
        return if (link.state == .ready and link.epoch == stream.epoch) link else null;
    }

    fn acquireClient(self: *PeerLinks) !*AsyncClient {
        if (self.client) |*client| return client;
        self.client = try AsyncClient.init(self.allocator, self.client_config, self.event_loop);
        const client = &self.client.?;
        client.start(.{
            .context = self,
            .on_ready = onConnected,
            .on_close = onClose,
            .on_stream_control = onStreamControl,
        });
        return client;
    }

    fn peerMember(self: *PeerLinks, node_id: u16) ?control.membership.Member {
        const view = self.coordinator.membershipView() orelse return null;
        const member = view.lookup(node_id) orelse return null;
        if (!member.isForwardable()) return null;
        return member;
    }

    fn findByCnx(self: *PeerLinks, cnx: quic.c.QuicCnx) ?*Link {
        for (self.links) |*link| {
            if (link.cnx == cnx) return link;
        }
        return null;
    }

    fn onConnected(ctx: ?*anyopaque, conn: *QUICConnection) void {
        const self: *PeerLinks = @ptrCast(@alignCast(ctx.?));
        const link = self.findByCnx(conn.inner) orelse return;
        // mTLS 验证集群身份。再用服务端签发的 CID 排除回拨本机和误连其他节点。
        const remote = conn.getRemoteConnectionId();
        const owner = cid.parse(remote.id[0..remote.id_len]);
        if (owner == null or owner.?.node_id != link.node_id) {
            std.log.warn("[PEER] unexpected CID {x} for node {}", .{ remote.id[0..remote.id_len], link.node_id });
            self.fail(link, quic.c.currentTime());
            return conn.close();
        }
        link.state = .ready;
        link.keep_alive = true;
        conn.setKeepAlive(true);
        link.failure_count = 0;
        link.retry_at = 0;
        // QUIC stream IDs are scoped to one connection. Carrying the previous
        // IDs into a replacement can exhaust its initial stream credit.
        link.next_stream_id = 0;
        // 世代前进：此前开的会话流属于上一条连接，在这条连接上并不存在。
        self.next_epoch += 1;
        link.epoch = self.next_epoch;
        std.log.info("[PEER] link to node {} is ready", .{link.node_id});
    }

    fn onStreamControl(_: ?*anyopaque, conn: *QUICConnection, stream_id: u64, event: quic.c.CallbackEvent) void {
        // 对端拒收后可能不再有 DATA，不能等到下一次写失败才结束发送半边。
        if (event == .stop_sending) conn.closeStream(stream_id);
    }

    fn onClose(ctx: ?*anyopaque, conn: *QUICConnection, event: quic.c.CallbackEvent) void {
        _ = event;
        const self: *PeerLinks = @ptrCast(@alignCast(ctx.?));
        const link = self.findByCnx(conn.inner) orelse return;
        std.log.info("[PEER] link to node {} closed", .{link.node_id});
        // 无论此前是否就绪都要进退避：留在 ready/connecting 会让状态永久停滞，
        // 此后每次建连尝试都被误判为"已在进行中"。
        self.fail(link, quic.c.currentTime());
    }
};

/// 连集群端口时用的 SNI。
///
/// 对面**不**从它解析 realm（集群监听器没有 realm 概念，realm 走帧头），
/// 但 TLS 要求客户端给一个 server_name，而且证书校验会核对它。
/// 因此集群 CA 签发的节点证书必须把这个名字放进 SAN。
pub const peer_server_name = "lyune-cluster";

// ============================================================================
// 测试
// ============================================================================

test "patching realm rewrites only the two reserved bytes" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var coordinator = try control.Coordinator.init(std.testing.io, allocator, .{
        .node_id = 1,
        .advertise_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .forward_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .worker_count = 1,
        .handoff_queue_capacity = 4,
    });
    defer coordinator.deinit();

    var links = try PeerLinks.init(allocator, &loop, &coordinator, 0, .{ .bind_port = 7948 });
    defer links.deinit();

    // 一帧 `.peer` OPEN，group/route_key 都是 0（客户端/后端连接上它们是保留字节）。
    var frame_buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&frame_buf);
    const original = try encoder.encodeOpen(.peer, .{}, .none, protocol.frame.Flags.last(), "body");

    var local = links.prepare(0, original, true).?;
    try std.testing.expect(local.payload().ptr == original.ptr);
    var delivery = links.prepare(0x0709, original, true).?;
    const patched = delivery.payload();
    try std.testing.expect(delivery.patch == null and delivery.payload().ptr == patched.ptr);

    // realm 落在偏移 6、7。
    try std.testing.expectEqual(@as(u8, 0x07), patched[6]);
    try std.testing.expectEqual(@as(u8, 0x09), patched[7]);
    // 解回来就是发送侧填进去的那个 realm。
    const reparsed = try codec.parseExactFrame(patched);
    try std.testing.expectEqual(@as(u16, 0x0709), reparsed.header.realmHint().?);

    // 其余每一个字节都不能动——尤其 body_len 与 flags，改了就是分帧错位。
    for (original, patched, 0..) |before, after, i| {
        if (i == 6 or i == 7) continue;
        try std.testing.expectEqual(before, after);
    }

    // 关键：原帧没有被就地改写。同一帧要投给多个节点，就地改会污染后续几次投递。
    try std.testing.expectEqual(@as(u8, 0), original[6]);
    try std.testing.expectEqual(@as(u8, 0), original[7]);
    try std.testing.expect(links.prepare(0, original, false) == null);
    const control_frame = try encoder.encodeControlFrame(.kick_off, "test");
    try std.testing.expect(links.prepare(0, control_frame, true) == null);
    const request = try encoder.encodeOpen(.peer, .{}, .required, .last(), "test");
    try std.testing.expect(links.prepare(0, request, true) == null);
    try std.testing.expect(links.findLink(7) == null);
}

test "delivery to an unknown node is refused, not queued" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var coordinator = try control.Coordinator.init(std.testing.io, allocator, .{
        .node_id = 1,
        .advertise_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .forward_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .worker_count = 1,
        .handoff_queue_capacity = 4,
    });
    defer coordinator.deinit();

    var links = try PeerLinks.init(allocator, &loop, &coordinator, 0, .{ .bind_port = 7948 });
    defer links.deinit();

    // No peer listener to reach. A stale snapshot must not spend sockets,
    // link slots or refusal counts on a speculative dial.
    links.poll(1, .{
        .strategy = .affinity,
        .self = .{ .node_id = 1, .worker_id = 0 },
        .worker_count = 1,
        .nodes = &.{ 1, 7 },
    });
    try std.testing.expect(links.client == null and links.findLink(7) == null);
    try std.testing.expectEqual(0, links.prewarm_attempts);
    try std.testing.expectEqual(0, links.refused);

    var frame_buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&frame_buf);
    const frame_bytes = try encoder.encodeOpen(.peer, .{}, .none, protocol.frame.Flags.last(), "body");

    // 集群没启用，membership 视图为空 → 查不到地址。
    //
    // 必须返回 false 而不是排队：排队意味着后端以为消息在路上，而它可能永远发不出去。
    // 返回 false 让扇出侧把这个目标回报为不可达，后端才会转离线存储。
    var batch = links.prepare(7, frame_bytes, true).?;
    try std.testing.expect(batch.send(7) == null);
    try std.testing.expect(batch.patch != null);
    try std.testing.expectEqual(@as(u64, 1), links.refused);
    try std.testing.expectEqual(@as(u64, 0), links.sent);

    // 失败已经登记成退避，而不是每帧都重查成员表。
    const link = links.linkFor(7).?;
    try std.testing.expectEqual(LinkState.backoff, link.state);
    try std.testing.expect(link.retry_at > 0);
}

test "a session stream is refused once its link is no longer the one it was opened on" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var coordinator = try control.Coordinator.init(std.testing.io, allocator, .{
        .node_id = 1,
        .advertise_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .forward_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .worker_count = 1,
        .handoff_queue_capacity = 4,
    });
    defer coordinator.deinit();

    var links = try PeerLinks.init(allocator, &loop, &coordinator, 0, .{ .bind_port = 7948 });
    defer links.deinit();

    // 链路没就绪 → 开不出会话流，且这一次被计入拒绝而不是静默排队。
    try std.testing.expect(links.prepare(0, "\x00\x00\x00\x00", false) == null);
    try std.testing.expect(links.refused > 0);

    // 伪造一条"曾经就绪过、后来重连了"的链路：世代已经前进，当初那条流号在新连接上
    // 并不存在。继续往里写会在一条陌生的流上拼出半段字节流，所以必须拒。
    const link = links.linkFor(7).?;
    link.state = .ready;
    link.epoch = 2;
    try std.testing.expect(!links.sendOn(.{ .node_id = 7, .epoch = 1, .stream_id = 0 }, "data", false));
}

test "the link table refuses new peers instead of evicting a live one" {
    const allocator = std.testing.allocator;

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var coordinator = try control.Coordinator.init(std.testing.io, allocator, .{
        .node_id = 1,
        .advertise_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .forward_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .worker_count = 1,
        .handoff_queue_capacity = 4,
    });
    defer coordinator.deinit();

    var links = try PeerLinks.init(allocator, &loop, &coordinator, 0, .{ .bind_port = 7948, .max_connections = 2 });
    defer links.deinit();

    // 占满两个槽位，且同一个 node_id 复用同一条链路。
    const first = links.linkFor(11).?;
    try std.testing.expect(links.linkFor(11).? == first);
    _ = links.linkFor(12).?;

    // 满了之后拒绝新节点。挤掉一条在用的链路会让两个节点互相踢，
    // 表现成周期性的投递失败——比明确拒绝难查得多。
    try std.testing.expect(links.linkFor(13) == null);
    try std.testing.expectEqual(@as(u16, 11), first.node_id);

    var view = foundation.placement.View{
        .strategy = .affinity,
        .self = .{ .node_id = 1, .worker_id = 0 },
        .worker_count = 1,
        .nodes = &.{ 1, 12 },
        .prev_nodes = &.{ 1, 11, 12 },
    };
    links.fail(first, 0);
    links.poll(first.retry_at, view);
    try std.testing.expect(links.findLink(11) == first);
    view.prev_nodes = &.{};
    links.poll(first.retry_at, view);
    try std.testing.expect(links.findLink(11) == null);
    const stale = Stream{ .node_id = 11, .epoch = 1, .stream_id = 4 };
    try std.testing.expect(!links.sendOn(stale, "tail", true));
    links.resetSession(stale);
    try std.testing.expect(links.linkFor(13) == first);
}

test "idle peer writes and stream resets reach the receiver without a sender tick" {
    const t = std.testing;
    const Probe = struct {
        bytes: [128]u8 = undefined,
        len: usize = 0,
        sid: u64 = 0,
        fin: bool = false,
        reset: ?u64 = null,
        refuse: bool = false,
        closed: bool = false,

        fn onClose(ud: ?*anyopaque, _: *QUICConnection, _: quic.c.CallbackEvent) void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            self.closed = true;
        }

        fn receive(ud: ?*anyopaque, conn: *QUICConnection, sid: u64, data: []const u8, fin: bool) void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            if (self.refuse) {
                var peer = quic.session.init(conn.inner);
                peer.stopReceive(sid, 0);
                peer.write(sid, "", true) catch unreachable;
            }
            self.sid = sid;
            @memcpy(self.bytes[self.len..][0..data.len], data);
            self.len += data.len;
            self.fin = fin;
        }

        fn onControl(ud: ?*anyopaque, _: *QUICConnection, sid: u64, event: quic.c.CallbackEvent) void {
            const self: *@This() = @ptrCast(@alignCast(ud.?));
            if (event == .stream_reset) self.reset = sid;
        }

        fn expectReset(self: *@This(), receiver: *xev.Loop, sender: ?*xev.Loop, sid: u64) !void {
            for (0..500) |_| {
                if (sender) |loop| try loop.run(.no_wait);
                try receiver.run(.no_wait);
                if (self.reset != null) break;
                try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
            }
            try t.expectEqual(@as(?u64, sid), self.reset);
            self.reset = null;
        }

        fn expect(self: *@This(), receiver: *xev.Loop, sid: u64, data: []const u8, fin: bool) !void {
            for (0..200) |_| {
                try receiver.run(.no_wait);
                if (self.len >= data.len and self.fin == fin) break;
                try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
            }
            try t.expectEqualSlices(u8, data, self.bytes[0..self.len]);
            try t.expectEqual(sid, self.sid);
            try t.expectEqual(fin, self.fin);
            self.* = .{};
        }
    };

    var sender = try xev.Loop.init(.{});
    defer sender.deinit();
    var receiver = try xev.Loop.init(.{});
    defer receiver.deinit();
    var coordinator = try control.Coordinator.init(t.io, t.allocator, .{
        .cluster_enabled = true,
        .node_id = 1,
        .advertise_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .forward_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .worker_count = 1,
        .handoff_queue_capacity = 4,
    });
    defer coordinator.deinit();

    // The core integration script supplies a test CA and a dual-use leaf.
    // Standalone Zig tests use the repository's server-only localhost leaf.
    const ca = t.environ.getPosix("LYUNE_PEER_TEST_CA");
    var config = quic.Config{
        .cert_file = t.environ.getPosix("LYUNE_PEER_TEST_CERT") orelse "server.crt",
        .key_file = t.environ.getPosix("LYUNE_PEER_TEST_KEY") orelse "server.key",
        .root_cert_file = ca orelse "server.crt",
        .bind_address = .{ 127, 0, 0, 1 },
        .require_client_auth = ca != null,
    };
    var server = try reactor.server.ServerDriver.init(t.allocator, config, 2, 0, &receiver, null, &coordinator.packet_router, .peer);
    defer server.deinit();
    var probe = Probe{};
    server.start(.{
        .context = &probe,
        .on_stream_data = Probe.receive,
        .on_stream_control = Probe.onControl,
        .on_close = Probe.onClose,
    });
    const addr = server.io_loop.getLocalAddr();
    config.bind_port = addr.getPort();
    var links = try PeerLinks.init(t.allocator, &sender, &coordinator, 0, config);
    defer links.deinit();
    const client = try links.acquireClient();
    const link = links.linkFor(2).?;
    // Reuse a slot that previously exhausted the initial stream credit.
    link.next_stream_id = 512;
    links.next_epoch = 1;
    link.epoch = links.next_epoch;
    const stale = Stream{ .node_id = 2, .epoch = link.epoch, .stream_id = 4 };
    // Both dials complete TLS on node 2. Only the matching destination may send.
    const wrong = links.linkFor(3).?;
    for ([_]*Link{ link, wrong }) |target| {
        target.state = .connecting;
        target.cnx = try client.connectAddress(addr, if (ca != null) peer_server_name else "localhost", null);
    }
    for (0..2000) |_| {
        try sender.run(.no_wait);
        try receiver.run(.no_wait);
        if (link.state == .ready and wrong.state != .connecting) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expectEqual(LinkState.ready, link.state);
    try t.expectEqual(LinkState.backoff, wrong.state);
    try t.expect(wrong.cnx == null);
    try t.expectEqual(0, link.next_stream_id);
    // Drain handshake traffic. Run only the receiver until the STOP exchange.
    for (0..20) |_| {
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
        try sender.run(.no_wait);
        try receiver.run(.no_wait);
    }
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const single = try encoder.encodeOpen(.peer, .{}, .none, protocol.frame.Flags.last(), "single");
    var batch = links.prepare(0, single, true).?;
    try t.expect(batch.send(2) != null);
    try probe.expect(&receiver, 0, single, true);
    const open = try encoder.encodeOpen(.peer, .{}, .none, .{}, "first");
    batch = links.prepare(0, open, false).?;
    const session = batch.send(2) orelse return error.ExpectedPeerSession;
    try probe.expect(&receiver, 4, open, false);
    try t.expect(!links.sendOn(stale, "stale", true));
    links.resetSession(stale);
    var tail_buf: [32]u8 = undefined;
    var data_encoder = codec.FrameEncoder.init(&tail_buf);
    const tail = try data_encoder.encodeData(.last(), "last");
    try t.expect(links.sendOn(session, tail, true));
    try probe.expect(&receiver, 4, tail, true);
    const head = try encoder.encodeOpen(.peer, .{}, .none, .{}, "reset");
    batch = links.prepare(0, head, false).?;
    const aborted = batch.send(2) orelse return error.ExpectedPeerSession;
    try probe.expect(&receiver, 8, head, false);
    links.resetSession(aborted);
    try probe.expectReset(&receiver, null, 8);

    // A remote refusal must end the sending half even if no next DATA ever
    // arrives. A late continuation must not break the shared connection.
    probe.refuse = true;
    const refused = batch.send(2) orelse return error.ExpectedPeerSession;
    try probe.expect(&receiver, 12, head, false);
    try probe.expectReset(&receiver, &sender, 12);
    try t.expect(!links.sendOn(refused, tail, true));
    try t.expectEqual(LinkState.ready, link.state);
    const sibling = batch.send(2) orelse return error.ExpectedPeerSession;
    try probe.expect(&receiver, 16, head, false);
    try t.expect(links.sendOn(sibling, tail, true));
    try probe.expect(&receiver, 16, tail, true);

    // A refutation keeps the live stream. A new process at the same address
    // invalidates it immediately, without waiting for a QUIC idle timeout.
    const table = &coordinator.membership_runner.?.swim.table;
    const view = foundation.placement.View{
        .strategy = .broadcast,
        .self = .{ .node_id = 1, .worker_id = 0 },
        .worker_count = 1,
        .nodes = &.{ 1, 2 },
    };
    _ = try table.upsert(.{ .node_id = 2, .address = addr, .status = .alive, .incarnation = 1 });
    links.poll(quic.c.currentTime(), view);
    try t.expect(links.sessionLink(sibling) == link);
    try t.expectEqual(1, link.incarnation);

    // Simulate a ready link to a legacy process that still advertised zero.
    link.incarnation = 0;
    _ = try table.upsert(.{ .node_id = 2, .address = addr, .status = .alive, .incarnation = 7 });
    links.poll(quic.c.currentTime(), view);
    try t.expectEqual(LinkState.connecting, link.state);
    try t.expect(links.sessionLink(sibling) == null);
    for (0..200) |_| {
        try receiver.run(.no_wait);
        if (probe.closed) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expect(probe.closed);
}
