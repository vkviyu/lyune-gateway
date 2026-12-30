//! Push entry points. responses.drain handles service and auth responses.
//! Only a backend origin can request a report. Cross-node arrivals can take
//! one intra-node hop, and worker handoffs terminate locally.
//! ## 一次性推送与流式推送
//!
//! `.peer` / `.multicast` 的目标列表只出现在 OPEN 帧上（目标是流级属性，同
//! `dest_kind`）。所以两种形态的差别只有一处：
//!
//! - OPEN 带 `eof` → 一次性推送，读列表、扇出、结束，不创建投递会话
//! - OPEN + DATA×N → 流式推送，OPEN 时把成员集合**冻结**进一个会话，后续 DATA
//!   沿会话续传（见 delivery/streaming.zig 与 push_session.zig）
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
const RealmId = foundation.realm.RealmId;
const protocol = @import("../protocol/mod.zig");
const codec = protocol.codec;
const body = protocol.body;
const backend = @import("../backend/mod.zig");
const BackendTransport = backend.BackendTransport;
const TransportRecv = backend.transport.TransportRecv;
const push_session = @import("push_session.zig");
const inflight = @import("inflight.zig");
const DataPlane = @import("data_plane.zig").DataPlane;
const RouteSet = @import("delivery/routes.zig").RouteSet;
const streaming = @import("delivery/streaming.zig");
const fanout = @import("delivery/fanout.zig");
const backend_control = @import("delivery/control.zig");

pub const beginPeerSession = streaming.beginPeerSession;
pub const continuePeerSession = streaming.continuePeerSession;
pub const abortSessionById = streaming.abortSessionById;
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
        .peer, .multicast => {
            const list = body.TargetList.decode(parsed.body) catch return;
            fanout.deliverLocal(self, realm, list, parsed);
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
pub fn deliverFromPeer(self: *DataPlane, realm: RealmId, parsed: codec.Frame) void {
    const kind = parsed.header.dest_kind;
    if (kind != .peer and kind != .multicast) return;
    const list = body.TargetList.decode(parsed.body) catch |err| {
        std.log.warn("[PEER] malformed target list from peer node: {}", .{err});
        return;
    };
    const routes = if (list.count > 0 or kind == .multicast) RouteSet.localWorkers(self.placement.view) else RouteSet{};
    const sent = routes.send(self, realm, parsed.bytes, null);
    fanout.deliverLocal(self, realm, list, parsed);
    std.log.info("[PEER] realm={} kind={s} targets={} routed={}", .{
        realm, @tagName(kind), list.count, sent.count(),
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
    fin: bool,
    state: enum { reading, completed, rejected } = .reading,

    fn onFrame(self: *PushDispatcher, parsed: codec.Frame) bool {
        if (parsed.header.isLast() and !self.fin) {
            self.worker.egress.awaitFin(self.key, self.worker.nowUs()) catch |err| {
                std.log.warn("[PUSH] cannot track backend_stream={} until FIN: {}", .{ self.key.stream, err });
                self.state = .rejected;
                return false;
            };
        }
        if (!dispatchPush(self.worker, self.transport, self.realm, self.key, parsed)) {
            self.state = .rejected;
        } else if (parsed.header.isLast()) {
            // A second OPEN or even a trailing partial header belongs to no exchange.
            self.state = .completed;
        }
        return self.state == .reading;
    }
};

/// 后端主动开的流上来了数据：重组成完整帧，按目的地投递。
///
/// 由 responses.drain 在 `event.peer_initiated` 时调用；`realm` 由调用方从
/// 注册表键上取——推送只能投给注册这条 transport 的那个 realm 里的连接，帧里没有
/// 任何字段能改变它（设计文档 §12.2）。
pub fn handlePush(self: *DataPlane, transport: BackendTransport, realm: RealmId, event: TransportRecv) void {
    const pushes = &self.egress.pushes;
    const key = inflight.StreamKey{ .transport = transport.id(), .stream = event.stream_id };
    const waiting = &self.egress.waiting_fin;
    if (waiting.count() != 0 and waiting.contains(key)) {
        if (event.is_fin) _ = waiting.swapRemove(key);
        return;
    }
    var dispatcher = PushDispatcher{
        .worker = self,
        .transport = transport,
        .realm = realm,
        .key = key,
        .fin = event.is_fin,
    };

    pushes.drain(key, event.data, self.nowUs, PushDispatcher, &dispatcher, PushDispatcher.onFrame) catch |err| {
        std.log.warn("[PUSH] failed to drain backend_stream={}: {}", .{ event.stream_id, err });
        return rejectBackendPush(self, transport, key);
    };

    if (dispatcher.state == .rejected) return rejectBackendPush(self, transport, key);
    // FIN before EOF discards both an incomplete OPEN and a truncated streaming push.
    if (event.is_fin and dispatcher.state != .completed) abortBackendPush(self, key);
}

fn rejectBackendPush(self: *DataPlane, transport: BackendTransport, key: inflight.StreamKey) void {
    abortBackendPush(self, key);
    transport.invalidateStream(key.stream);
}

/// 后端异常终止一条主动推送流。残帧与流式会话必须一起作废；只删重组缓冲会让
/// 下游客户端继续等永远不会到来的尾帧。
pub fn abortBackendPush(self: *DataPlane, key: inflight.StreamKey) void {
    _ = self.egress.waiting_fin.swapRemove(key);
    self.egress.pushes.drop(key);
    if (self.egress.sessions.findByOrigin(key)) |session| streaming.abortSession(self, session);
}

/// A failed connection will send no further FIN/RESET. An incomplete OPEN
/// may own a buffer without a session, and a live session may have no buffer.
pub fn abortFailedPushes(self: *DataPlane, failed: inflight.FailedStreams) void {
    const waiting = &self.egress.waiting_fin;
    var i = waiting.count();
    while (i != 0) {
        i -= 1;
        if (failed.matches(waiting.keys()[i])) waiting.swapRemoveAt(i);
    }
    self.egress.pushes.dropMatching(failed);
    const sessions = &self.egress.sessions;
    if (sessions.liveCount() == 0) return;
    for (sessions.sessions) |*session| {
        if (!session.active) continue;
        const origin = session.origin orelse continue;
        if (failed.matches(origin)) streaming.abortSession(self, session);
    }
}

/// A partial OPEN and a completed exchange waiting for FIN have no session.
pub fn purgeExpiredSessions(self: *DataPlane, now: u64) void {
    const timeout = push_session.idle_timeout_us;
    const waiting = &self.egress.waiting_fin;
    var i = waiting.count();
    while (i != 0) {
        i -= 1;
        if (now -| waiting.values()[i] < timeout) continue;
        const key = waiting.keys()[i];
        waiting.swapRemoveAt(i);
        self.cancelBackendStream(key);
    }
    const pushes = &self.egress.pushes;
    var cursor = pushes.count();
    while (pushes.nextExpired(&cursor, now, timeout)) |key| {
        abortBackendPush(self, key);
        self.cancelBackendStream(key);
    }
    const sessions = &self.egress.sessions;
    if (sessions.liveCount() == 0) return;
    for (sessions.sessions) |*session| {
        if (!session.expired(now)) continue;
        if (session.origin) |key| {
            pushes.drop(key);
            self.cancelBackendStream(key);
        }
        streaming.abortSession(self, session);
    }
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
        .peer, .multicast => {},
        .gateway => return backend_control.dispatch(self, transport, realm, backend_stream, parsed),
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

    fanout.fanOut(self, transport, realm, backend_stream, list, parsed);
    return true;
}
