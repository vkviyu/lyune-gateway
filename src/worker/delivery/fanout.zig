//! One-shot peer, multicast and ephemeral delivery.
const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const RealmId = foundation.realm.RealmId;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const body = protocol.body;
const frame = protocol.frame;
const backend = @import("../../backend/mod.zig");
const BackendTransport = backend.BackendTransport;
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const SessionHandle = @import("../../session/mod.zig").SessionHandle;
const inflight = @import("../inflight.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;
const RouteSet = @import("routes.zig").RouteSet;
const streaming = @import("streaming.zig");
const ReportBuilder = @import("report.zig").ReportBuilder;

/// 把整帧原样投给每个目标的每条在线连接，并按需回报不可达的目标。
///
/// 转发的是 `bytes`（含帧头与目标列表前缀），不剥离——剥离会改变 `body_len`，
/// 迫使网关为每个目标重新编码一次帧头（设计文档 §5.3）。接收方按同样规则跳过前缀。
///
/// 扇出的真实成本是 1 次读 + N 次写：picoquic 每次写都会把负载拷进该连接的发送
/// 队列，因为每条 QUIC 连接有独立的加密上下文，密文无法共享。"零拷贝"这个性质
/// 只对单目标投递成立（§8.2）。
///
/// 目标查找只在 `realm` 内进行：后端只能推给自己所属 realm 的连接，同号的别人的
/// 用户不在这条链上，因此不可能收到。
///
/// ## 两段式，因为 dest 索引是每 Worker 一份的
///
/// 1. 先算出所有需要转投的位置并各转投一次（去重是必须的：同一份帧发两次给同一个
///    Worker，那个 Worker 会把它投给同一批连接两次）
/// 2. 再按**目标列表原有顺序**逐个投递/结算回报
///
/// 顺序是"先转投、后本地"而不是反过来，只为让第二段能一次成型：回报必须与目标列表
/// 同序（后端按下标对应自己的目标），而转投的成败要在结算之前就已知。
pub fn fanOut(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    backend_stream: u64,
    list: body.TargetList,
    bytes: []const u8,
    want_report: bool,
) void {
    var report = ReportBuilder{ .buf = self.egress.report_buf };
    var routes = RouteSet{};
    var delivered: usize = 0;

    // 第一段：跨节点仍按策略选址；本节点内必须问过每个 Worker，因为 reuseport
    // 实际连接归属不能由 HRW 推导。集合按位置去重，所以目标数不会放大本机交接次数。
    routes.markTargets(self, realm, .peer, list);
    routes.flush(self, realm, bytes);

    // 第二段：按原序投递与结算。
    for (0..list.count) |i| {
        const dest_id = list.get(i);
        const count = deliverLocalPeer(self, realm, dest_id, bytes);
        delivered += count;
        const reached = count > 0 or routes.acceptedPeer(self, realm, dest_id);
        // “不可达”= 本地没有写入且没有任何下游位置受理。跨 Worker/节点的受理并不等于
        // 终端确认；持久消息必须先落库，实际送达与多端已读属于业务层游标。
        if (!reached and want_report) report.add(dest_id);
    }

    std.log.info("[PUSH] backend_stream={} realm={} targets={} delivered={} routed={} unreachable={}", .{
        backend_stream,
        realm,
        list.count,
        delivered,
        routes.sent,
        report.count,
    });

    if (!want_report) return;

    // 回报写在后端自己开的那条双向流的回程方向上：一个带 eof 的 DATA 帧。
    // 它不需要 OPEN——目的地是"这次交换的发起方"，由流本身确定。
    report.send(transport, backend_stream);
}

/// 把整帧投给本 Worker 上绑定了这个 `dest_id` 的每条连接，返回写成功的条数。
pub fn deliverLocalPeer(self: *DataPlane, realm: RealmId, dest_id: u64, bytes: []const u8) usize {
    var it = self.conn_manager.destConnections(realm, dest_id);
    var count: usize = 0;
    while (it.next()) |target| {
        if (pushToClient(target, bytes)) count += 1;
    }
    return count;
}

/// 把整帧投给本 Worker 上属于这个组播组的每条连接，返回投出去的条数。
///
/// 帧头带 `unreliable` 时改走不可靠通路（设计文档 §6）：投的不再是整帧，而是帧里那段
/// 负载，形态是 QUIC DATAGRAM。判据放在这里而不是各个调用点，是为了让**三条入口
/// （后端直推、同机交接、对等节点）自动一致**——标志位跟着帧走，谁都不用记得判它。
pub fn deliverLocalGroup(self: *DataPlane, realm: RealmId, group_id: u64, parsed: codec.Frame) usize {
    if (parsed.header.flags.unreliable) {
        return deliverLocalGroupDatagram(self, realm, group_id, groupPayload(parsed), null);
    }
    var it = self.conn_manager.groupConnections(realm, group_id);
    var count: usize = 0;
    while (it.next()) |target| {
        if (pushToClient(target, parsed.bytes)) count += 1;
    }
    return count;
}

/// `.multicast` 帧里目标列表之后那一段负载。
///
/// 调用方已经解过一次列表，这里再解一次只是读 2 字节 count；换来的是本函数不需要
/// 多一个必须与帧保持一致的参数。列表畸形在这里不可达（调用方先解的），
/// 保守返回空负载而不是崩。
fn groupPayload(parsed: codec.Frame) []const u8 {
    const list = body.TargetList.decode(parsed.body) catch return &.{};
    return parsed.body[list.prefixLen()..];
}

/// 把一段负载以 datagram 投给本 Worker 上这个组的成员，返回投出去的条数。
///
/// `skip` 是发起方自己的连接（客户端上行时非 null）：把状态包回显给发送者是纯粹的浪费。
fn deliverLocalGroupDatagram(
    self: *DataPlane,
    realm: RealmId,
    group_id: u64,
    payload: []const u8,
    skip: ?SessionHandle,
) usize {
    if (payload.len + protocol.datagram.header_size > self.datagram_out_buf.len) {
        // 负载超过本端通告的上限。只可能来自"后端推了一个超大 unreliable 组播"或
        // 对端节点配了更大的上限，两者都该看见。
        std.log.warn("[DGRAM] payload of {} bytes exceeds the datagram limit", .{payload.len});
        return 0;
    }

    // 负载对所有成员相同，只有通道号不同：拷一次负载，之后逐个改第 2 个字节。
    const out = self.datagram_out_buf[0 .. protocol.datagram.header_size + payload.len];
    out[0] = @intFromEnum(frame.FrameType.datagram);
    @memcpy(out[protocol.datagram.header_size..], payload);

    var it = self.conn_manager.groupConnections(realm, group_id);
    var count: usize = 0;
    while (it.next()) |target| {
        if (skip) |sender| {
            if (target.session_handle.eql(sender)) continue;
        }
        // 只投给绑过通道的成员：绑定既是授权，也是"我要不可靠投递"这个意愿的表达。
        // 没绑的跳过，而**不是**降级成可靠推送——降级会让 60Hz 的状态流在那条连接上
        // 堆成队头阻塞，正是这条通路存在理由的反面。
        const channel = target.channelFor(group_id) orelse continue;
        out[1] = channel;
        target.transport.sendEphemeral(out) catch {
            // 逐包路径上不记日志（会把磁盘写满），也不算错误：不可靠通路上发不出去
            // 与路上丢了对接收方是同一件事。
            self.datagrams_dropped +%= 1;
            continue;
        };
        count += 1;
    }
    return count;
}

/// 客户端上行的一个 datagram：按它绑定的组扇出（设计文档 §6）。
///
/// ## 为什么要先重编成一个 `.multicast` 帧
///
/// 组成员散落在本位置、同机其他 Worker、其他节点上（成员的落点由各自的 `dest_id`
/// 决定，与 `group_id` 无关）。把负载装进一个带 `unreliable` 标志的 `.multicast` 帧，
/// 不可靠投递就**原封不动复用了整套可靠扇出的选路机制**：`RouteSet` 一行不用改，
/// 跨节点也不需要新的线格式、新的配置、新的回调。
///
/// 代价是一次 ≤ `max_datagram_frame_size` 的 memcpy。另写一条不可靠专用的选路会得到
/// 两份必须同步演化的正确性不变量，那才是真正贵的东西。
///
/// ## 跨节点那一跳是可靠有序的
///
/// 对等链路上走的是普通 `.multicast` 帧（可靠流），收方节点再在本地落成 datagram。
/// 这不是妥协不彻底：**丢包发生在最后一公里，不在机架内部**。用可靠链路换来的是
/// 零新增线格式、零新增配置、零新增回调路径。
pub fn fanOutUnreliable(
    self: *DataPlane,
    sender: *ConnectionContext,
    group_id: u64,
    payload: []const u8,
) void {
    const realm = sender.realm;

    // 先投本位置：负载借用的是 picoquic 的接收缓冲，而下面重编帧用的是另一块缓冲，
    // 两者不冲突。
    _ = deliverLocalGroupDatagram(self, realm, group_id, payload, sender.session_handle);

    const bytes = encodeUnreliableGroupFrame(self, group_id, payload) orelse {
        self.datagrams_dropped +%= 1;
        return;
    };

    // 组成员的落点与 group_id 无关，所以必须问过每个位置（同一次性 `.multicast`）。
    var routes = RouteSet{};
    routes.markAll(self);
    routes.flush(self, realm, bytes);
}

/// 把一段 datagram 负载装进一个带 `unreliable` 的单目标 `.multicast` OPEN 帧。
fn encodeUnreliableGroupFrame(self: *DataPlane, group_id: u64, payload: []const u8) ?[]const u8 {
    const buf = self.datagram_frame_buf;
    const prefix = body.TargetList.byteSize(1);
    if (buf.len < frame.OPEN_HEADER_SIZE + prefix + payload.len) {
        std.log.warn("[DGRAM] payload of {} bytes does not fit a multicast frame", .{payload.len});
        return null;
    }

    // body = 组标识前缀 + 负载，就地拼在帧缓冲的 body 位置上。
    const body_start = frame.OPEN_HEADER_SIZE;
    _ = body.TargetList.encode(buf[body_start..], &.{group_id}) catch return null;
    @memcpy(buf[body_start + prefix ..][0..payload.len], payload);

    const body_len: u16 = @intCast(prefix + payload.len);
    const header = frame.FrameHeader.initOpen(.multicast, .{}, .none, .{ .eof = true, .unreliable = true }, body_len);
    _ = header.encode(buf[0..frame.OPEN_HEADER_SIZE]) catch return null;
    return buf[0 .. body_start + body_len];
}

/// `.multicast` 推送：按组播组扇出（设计文档 §8）。
///
/// ## 为什么它总是广播给所有位置，不看配置的选路策略
///
/// 组成员的落点由**各自的 `dest_id`** 决定，与 `group_id` 无关——一个协作会话的
/// 参与者是不同的账号，`hash(realm, dest_id)` 会把他们散布到各处。所以
/// `hash(realm, group_id)` 算出来的位置对"成员在哪"毫无预测力，亲和在这里没有意义。
///
/// 这不是缺陷，反而是 `.multicast` 相对批量 `.peer` 的**真正**价值所在：
///
/// - 批量 `.peer` 的跨位置成本是 O(目标数)——每个 `dest_id` 各算一次 home
/// - `.multicast` 的跨位置成本是 O(位置数)——**与组成员数无关**
///
/// 一个 5000 人的直播间，批量 `.peer` 要在帧里塞 40KB 的 id 列表并算 5000 次 home；
/// `.multicast` 只是 8 字节组标识 × (节点数 × Worker 数) 次投递指令。
///
/// 因此设计文档里"`.multicast` 的语义前提是成员共节点（亲和）"这条**是错的**，
/// 已经修正：它不需要亲和，只需要每个位置都能查自己的本地组成员表。
pub fn dispatchMulticast(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    key: inflight.StreamKey,
    parsed: codec.Frame,
) bool {
    const backend_stream = key.stream;

    // OPEN 没带 eof = 流式组播。与 `.peer` 走同一条会话路径：组播只是"目标条目是
    // 组标识而不是 dest_id"，冻结成员集合、按会话续传这两件事完全一样。
    if (!parsed.header.isLast()) return streaming.openStreamingPush(self, transport, realm, key, parsed);

    // 目标列表与 `.peer` 同形，只是条目是组标识而不是 dest_id。共用一种前缀让两条
    // 路径的编解码、截断校验、投递回报完全一致，也让"一帧发给多个组"免费得到支持。
    const list = body.TargetList.decode(parsed.body) catch |err| {
        std.log.warn("[MCAST] malformed group list on backend_stream={}: {}", .{ backend_stream, err });
        return false;
    };

    var report = ReportBuilder{ .buf = self.egress.report_buf };
    var routes = RouteSet{};
    var delivered: usize = 0;

    for (0..list.count) |i| {
        const group_id = list.get(i);
        const local = deliverLocalGroup(self, realm, group_id, parsed);
        delivered += local;
        // 回报的含义只能是"本位置一个成员都没有"。别的位置有没有成员，发起方无从得知
        // ——这正是组播省下 O(成员数) 的代价。
        if (local == 0 and parsed.header.flags.report) report.add(group_id);
    }

    routes.markAll(self);
    routes.flush(self, realm, parsed.bytes);

    std.log.info("[MCAST] backend_stream={} realm={} groups={} delivered={} routed={}", .{
        backend_stream,
        realm,
        list.count,
        delivered,
        routes.sent,
    });

    if (!parsed.header.flags.report) return true;
    report.send(transport, backend_stream);
    return true;
}

/// 在一条客户端连接上主动开流并推送整帧。
///
/// 每次推送开一条新的 server-initiated 流（设计文档 §7.4）。这是对客户端 SDK 的
/// 硬要求：它必须能接收服务端发起的流，而不是只在自己开的流上读。
///
/// 返回是否写成功，用来判定投递回报里的"不可达"。
fn pushToClient(target: *ConnectionContext, bytes: []const u8) bool {
    _ = target.transport.open(bytes, true) catch |err| {
        err_handler.reportError(.session, "Failed to push to client", err);
        return false;
    };
    return true;
}
