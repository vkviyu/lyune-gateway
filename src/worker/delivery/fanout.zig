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
const DataPlane = @import("../data_plane.zig").DataPlane;
const RouteSet = @import("routes.zig").RouteSet;
const ReportBuilder = @import("report.zig").ReportBuilder;

/// 每个位置只交接一次，回报按原始目标顺序结算。
/// 用户可以由其他位置受理。组成员分散在各处，组回报沿用本 Worker 的投递结果。
pub fn fanOut(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    backend_stream: backend.transport.StreamHandle,
    list: body.TargetList,
    parsed: codec.Frame,
) void {
    const view = self.placement.view;
    const kind = parsed.header.dest_kind;
    const routes = RouteSet.targets(view, &self.egress.target_nodes, realm, kind, list);
    var sent = if (kind == .peer) routes.send(self, realm, parsed.bytes, null) else RouteSet{};
    var report = ReportBuilder{ .buf = self.egress.report_buf };
    var delivered: usize = 0;
    for (0..list.count) |i| {
        const id = list.get(i);
        const count = deliverTarget(self, realm, id, list, parsed);
        delivered += count;
        if (!parsed.header.flags.report or count != 0) continue;
        if (kind == .peer and sent.acceptedPeer(view, realm, id)) continue;
        report.add(id);
    }
    if (kind == .multicast) sent = routes.send(self, realm, parsed.bytes, null);

    std.log.info("[PUSH] backend_stream={} realm={} kind={s} targets={} delivered={} routed={} unreachable={}", .{
        backend_stream, realm, @tagName(kind), list.count, delivered, sent.count(), report.count,
    });
    if (parsed.header.flags.report) report.send(transport, backend_stream);
}

/// 已经交接过的消息只查本地索引，不再选址或生成回报。
pub fn deliverLocal(self: *DataPlane, realm: RealmId, list: body.TargetList, parsed: codec.Frame) void {
    for (0..list.count) |i| _ = deliverTarget(self, realm, list.get(i), list, parsed);
}

/// 一次性与流式推送共享相同的本地寻址规则。
pub fn localConnections(self: *DataPlane, kind: frame.DestKind, realm: RealmId, id: u64) connection.ConnectionManager.Connections {
    return switch (kind) {
        .peer => self.conn_manager.destConnections(realm, id),
        .multicast => self.conn_manager.groupConnections(realm, id),
        else => unreachable,
    };
}

fn deliverTarget(self: *DataPlane, realm: RealmId, id: u64, list: body.TargetList, parsed: codec.Frame) usize {
    if (parsed.header.dest_kind == .multicast and parsed.header.flags.unreliable) {
        return deliverLocalGroupDatagram(self, realm, id, parsed.body[list.prefixLen()..], null);
    }

    // 可靠推送保留目标前缀，接收端据此定位负载，无需按连接重新编码。
    var it = localConnections(self, parsed.header.dest_kind, realm, id);
    var count: usize = 0;
    while (it.next()) |target| {
        if (pushToClient(target, parsed.bytes)) count += 1;
    }
    return count;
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
    _ = RouteSet.all(self.placement.view, &self.egress.target_nodes).send(self, realm, bytes, null);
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
