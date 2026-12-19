//! Push entry points. responses.drain handles service and auth responses.
//! Only a backend origin can request a report. Cross-node arrivals can take
//! one intra-node hop, and worker handoffs terminate locally.
//! ## 一次性推送与流式推送
//!
//! `.peer` / `.multicast` 的目标列表只出现在 OPEN 帧上（目标是流级属性，同
//! `dest_kind`）。所以两种形态的差别只有一处：
//!
//! - OPEN 带 `eof` → 一次性推送，读列表、扇出、结束，不留任何状态
//! - OPEN + DATA×N → 流式推送，OPEN 时把成员集合**冻结**进一个会话，后续 DATA
//!   沿会话续传（见delivery/streaming.zig与 push_session.zig）
//!
//! 流式的每一跳都用"它所在的那条流"标识会话，线格式里没有任何新增字段。代价是
//! 目标数必须有上限：在网关里把一条流复制 N 份，出口带宽就乘以 N。
//!
//! ## 错误处理与上行不同
//!
//! 上行的编码违规会关掉整条客户端连接。下行不能这么做：一条后端连接承载着所有
//! 客户端的请求，为一个畸形推送杀掉它等于让全体客户端的在途请求一起失败。
//! 因此这里的策略一律是"记日志 + 丢弃这条推送流"。后端是配置指定且经过认证的，
//! 畸形推送更可能是版本不匹配而不是攻击。

const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const RealmId = foundation.realm.RealmId;
const protocol = @import("../protocol/mod.zig");
const codec = protocol.codec;
const framing = protocol.framing;
const body = protocol.body;
const backend = @import("../backend/mod.zig");
const BackendTransport = backend.BackendTransport;
const TransportRecv = backend.transport.TransportRecv;
const inflight = @import("inflight.zig");
const DataPlane = @import("data_plane.zig").DataPlane;
const max_push_streams = @import("push_state.zig").max_push_streams;
const RouteSet = @import("delivery/routes.zig").RouteSet;
const streaming = @import("delivery/streaming.zig");
const fanout = @import("delivery/fanout.zig");
const backend_control = @import("delivery/control.zig");

pub const beginPeerSession = streaming.beginPeerSession;
pub const continuePeerSession = streaming.continuePeerSession;
pub const abortSessionById = streaming.abortSessionById;
pub const purgeExpiredSessions = streaming.purgeExpiredSessions;
pub const fanOutUnreliable = fanout.fanOutUnreliable;

/// 别的 Worker 转投过来的一条应用消息：只做本地投递，绝不再转投。
///
/// 由 worker.messageCallback 在本 Worker 线程内调用。不再转投这一点是**防环的全部
/// 机制**——不需要帧里带跳数或"已路由"标记，因为这条队列只由别的 Worker 的选路
/// 决策喂进来，而选路只会指向终点。
///
/// `realm` 来自消息本身，不从帧里读：realm 是网关按 SNI 定的（§12.3），帧是后端给的。
///
/// 一律不回报：后端那条双向流属于**发起方 Worker**，本 Worker 没有它的句柄。
/// 这与"回报语义 = 本位置是否受理"是一致的——受理与否在发起方那一侧就已经定了。
pub fn deliverHandoff(self: *DataPlane, realm: RealmId, session_id: u64, bytes: []const u8) void {
    if (session_id != 0) return streaming.deliverStreamingHandoff(self, realm, session_id, bytes);

    const parsed = codec.parseExactFrame(bytes) catch |err| {
        std.log.warn("[ROUTE] malformed handed-off app message: {}", .{err});
        return;
    };
    if (!parsed.header.isOpen() or !parsed.header.isLast()) {
        std.log.warn("[ROUTE] handed-off app message must be a single OPEN with eof", .{});
        return;
    }

    switch (parsed.header.dest_kind) {
        .peer => {
            const list = body.TargetList.decode(parsed.body) catch return;
            for (0..list.count) |i| _ = fanout.deliverLocalPeer(self, realm, list.get(i), bytes);
        },
        .multicast => {
            const list = body.TargetList.decode(parsed.body) catch return;
            for (0..list.count) |i| _ = fanout.deliverLocalGroup(self, realm, list.get(i), parsed);
        },
        .gateway => backend_control.applyHandoff(self, realm, parsed),
        // 转投的只可能是投递指令。`.service` 到了这里说明选路侧出了 bug。
        .service => std.log.warn("[ROUTE] a .service frame was handed off, which should be impossible", .{}),
    }
}

/// 对等网关节点送进来的一次投递（设计文档 §8.5 的跨节点那一半）。
///
/// 由 ingress 在校验过"这条连接是对等节点、帧是带 eof 的 `.peer`/`.multicast` OPEN"
/// 之后调用。与 `deliverHandoff` 的唯一区别是**允许一次节点内转投**：
///
/// ```
/// 节点 A ──跨节点一跳──> 节点 B 的任意 Worker ──节点内一跳──> 每个 Worker 查本地索引
/// ```
///
/// 中间那一跳跑不掉：连接实际落在哪个 Worker 由节点内的 UDP/TCP reuseport 决定，
/// 与节点级 HRW 无关。WSS 认证后也不能把一条已建好的 TLS 连接迁到另一个 Worker。
/// 节点内转投过去的帧走 `deliverHandoff`，那条路**不再转投**——所以总跳数仍被结构性
/// 地限死在 2，不需要跳数字段。
///
/// 一律不回报：后端那条双向流在**节点 A** 上，本节点没有它的句柄。
pub fn deliverFromPeer(self: *DataPlane, realm: RealmId, bytes: []const u8) void {
    const parsed = codec.parseExactFrame(bytes) catch |err| {
        std.log.warn("[PEER] malformed peer delivery: {}", .{err});
        return;
    };
    const list = body.TargetList.decode(parsed.body) catch |err| {
        std.log.warn("[PEER] malformed target list from peer node: {}", .{err});
        return;
    };

    var routes = RouteSet{ .local_only = true };
    switch (parsed.header.dest_kind) {
        .peer => {
            // 跨节点已经抵达目标节点；节点内连接归属不能由 HRW 推导，必须问过每个
            // Worker。布尔集合保证这一帧对每个 Worker 最多交接一次。
            if (list.count > 0) routes.markAllWorkers(self);
            routes.flush(self, realm, bytes);
            for (0..list.count) |i| _ = fanout.deliverLocalPeer(self, realm, list.get(i), bytes);
        },
        .multicast => {
            // 组成员的落点与 group_id 无关，所以本节点内必须问过每个 Worker。
            routes.markAll(self);
            routes.flush(self, realm, bytes);
            for (0..list.count) |i| _ = fanout.deliverLocalGroup(self, realm, list.get(i), parsed);
        },
        // ingress 已经把这两种拒掉了；走到这里说明调用方绕过了校验。
        .gateway, .service => std.log.warn("[PEER] unexpected dest_kind from a peer node", .{}),
    }

    std.log.info("[PEER] realm={} kind={s} targets={} routed={}", .{
        realm,
        @tagName(parsed.header.dest_kind),
        list.count,
        routes.sent,
    });
}

/// 一条推送流的分帧分派上下文。
const PushDispatcher = struct {
    worker: *DataPlane,
    transport: BackendTransport,
    /// 推送来源 transport 所属的隔离域，来自注册表键而不是帧内容。
    realm: RealmId,
    /// 这条后端推送流的复合键；流式会话就是按它定位的。
    key: inflight.StreamKey,

    fn onFrame(self: *PushDispatcher, parsed: codec.Frame) bool {
        return dispatchPush(self.worker, self.transport, self.realm, self.key, parsed);
    }
};

/// 后端主动开的流上来了数据：重组成完整帧，按目的地投递。
///
/// 由 responses.drain 在 `event.peer_initiated` 时调用；`realm` 由调用方从
/// 注册表键上取——推送只能投给注册这条 transport 的那个 realm 里的连接，帧里没有
/// 任何字段能改变它（设计文档 §12.2）。
pub fn handlePush(self: *DataPlane, transport: BackendTransport, realm: RealmId, event: TransportRecv) void {
    const eg = &self.egress;
    // 句柄只在这个 transport 实例内部唯一，重组缓冲必须按复合键存。
    const key = inflight.StreamKey{ .transport = transport.id(), .stream = event.stream_id };

    // 已有残帧就接着用；没有就借栈上的空壳，帧边界对齐时不碰表也不分配。
    var fresh_spill: framing.Spill = .{ .items = &.{}, .capacity = 0 };
    const existing = eg.pushes.getPtr(key);
    if (existing == null and eg.pushes.count() >= max_push_streams) {
        std.log.warn("[PUSH] too many concurrent push streams, dropping backend_stream={}", .{event.stream_id});
        return;
    }
    const spill = existing orelse &fresh_spill;

    var dispatcher = PushDispatcher{
        .worker = self,
        .transport = transport,
        .realm = realm,
        .key = key,
    };

    const drained = framing.drainFrames(
        PushDispatcher,
        &dispatcher,
        PushDispatcher.onFrame,
        spill,
        self.allocator,
        event.data,
        codec.MAX_FRAME_SIZE,
    );

    // 先把缓冲状态落回表：栈上那份残帧不落盘就会随本函数返回丢失。
    if (existing == null) {
        if (fresh_spill.items.len > 0) {
            eg.pushes.put(key, fresh_spill) catch |err| {
                fresh_spill.deinit(self.allocator);
                err_handler.reportError(.session, "Failed to keep partial push frame", err);
                return;
            };
        } else {
            fresh_spill.deinit(self.allocator);
        }
    } else if (spill.items.len == 0) {
        eg.dropPush(key);
    }

    drained catch |err| {
        // 只丢这条推送流，不动后端连接：那条连接上还有其他客户端的在途请求。
        std.log.warn("[PUSH] framing violation on backend_stream={}: {}", .{ event.stream_id, err });
        eg.dropPush(key);
        return;
    };

    if (event.is_fin) {
        eg.dropPush(key);
        // 后端把推送流关了却没发过 eof：这个会话的尾巴永远不会来，就地作废，
        // 否则客户端会一直等下去。
        if (self.egress.sessions.findByOrigin(key)) |session| streaming.abortSession(self, session);
    }
}

/// 后端异常终止一条主动推送流。残帧与流式会话必须一起作废；只删重组缓冲会让
/// 下游客户端继续等永远不会到来的尾帧。
pub fn abortBackendPush(self: *DataPlane, key: inflight.StreamKey) void {
    self.egress.dropPush(key);
    if (self.egress.sessions.findByOrigin(key)) |session| streaming.abortSession(self, session);
}

/// 分派一个完整的推送帧；返回 false 停止分帧。
fn dispatchPush(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    key: inflight.StreamKey,
    parsed: codec.Frame,
) bool {
    const header = parsed.header;
    const backend_stream = key.stream;

    // 先看这条后端流上有没有在进行中的流式会话：DATA 帧上没有目的地，去向只能从
    // 会话里查。这也顺带消掉了帧走私——后续帧即使伪造 8 字节的 OPEN 帧头，
    // 也改不了已经冻结的成员集合。
    if (self.egress.sessions.findByOrigin(key)) |session| {
        if (header.isOpen()) {
            std.log.warn("[PUSH] a second OPEN on a live push session: backend_stream={}", .{backend_stream});
            streaming.abortSession(self, session);
            return false;
        }
        streaming.writeSessionFrame(self, session, parsed);
        return true;
    }

    if (!header.isOpen()) {
        // 推送流的首帧必须是 OPEN。走到这里说明后端在一条网关从未见过 OPEN 的流上
        // 发了 DATA，或者在 eof 之后继续发。
        std.log.warn("[PUSH] non-OPEN frame on backend_stream={}", .{backend_stream});
        return false;
    }

    switch (header.dest_kind) {
        .peer => {},
        .gateway => return backend_control.dispatch(self, transport, realm, backend_stream, parsed),
        .multicast => return fanout.dispatchMulticast(self, transport, realm, key, parsed),
        // 下行寻址 `.service` 没有意义：网关不是后端的客户端，后端要调别的服务
        // 应该自己发起，不该借这条隧道。
        .service => {
            std.log.warn("[PUSH] backend addressed a service on the downlink: backend_stream={}", .{backend_stream});
            return false;
        },
    }

    // OPEN 没带 eof = 流式推送：冻结成员集合，后续 DATA 沿会话续传（§5.3）。
    if (!header.isLast()) return streaming.openStreamingPush(self, transport, realm, key, parsed);

    const list = body.TargetList.decode(parsed.body) catch |err| {
        std.log.warn("[PUSH] malformed target list on backend_stream={}: {}", .{ backend_stream, err });
        return false;
    };

    fanout.fanOut(self, transport, realm, backend_stream, list, parsed.bytes, header.flags.report);
    return true;
}
