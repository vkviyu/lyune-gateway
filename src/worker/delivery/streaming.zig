//! Freeze target membership on OPEN. DATA and cancellation only use the frozen set.
const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const RealmId = foundation.realm.RealmId;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const body = protocol.body;
const backend = @import("../../backend/mod.zig");
const BackendTransport = backend.BackendTransport;
const inflight = @import("../inflight.zig");
const push_session = @import("../push_session.zig");
const ConnectionContext = @import("../connection.zig").ConnectionContext;
const DataPlane = @import("../data_plane.zig").DataPlane;
const fanout = @import("fanout.zig");
const RouteSet = @import("routes.zig").RouteSet;
const ReportBuilder = @import("report.zig").ReportBuilder;

// ============================================================================
// 流式推送（设计文档 §5.3）
// ============================================================================
//
// 一次性推送（OPEN 带 eof）与流式推送（OPEN + DATA×N）的区别只有一个：**后续 DATA
// 帧上没有目标列表**（目标是流级属性，只在 OPEN 上声明）。所以网关必须在 OPEN 那一刻
// 把成员集合冻结进一个会话，后续每一帧都照着它投。
//
// 每一跳的会话身份都是"它所在的那条流"，线格式里没有任何新增字段——四条腿的形态、
// 各自为什么这么选，见 push_session.zig 的文件注释。
//
// **成员集合在 OPEN 时冻结**：会话中途新连上来的设备不接这条流。它没收到头部，
// 把尾巴发给它就是一段残缺的字节流，正确的补偿路径是后端的离线存储。

/// 别的 Worker 交接过来的一帧流式推送。
///
/// 空载荷是**作废信号**：发起方那一侧的会话异常终止了，本 Worker 要把自己这一段
/// 也重置掉。用长度而不是新加一个信封字段，因为一帧应用消息不可能是 0 字节
/// （最短的 DATA 帧也有 4 字节帧头）。
pub fn deliverStreamingHandoff(self: *DataPlane, realm: RealmId, session_id: u64, bytes: []const u8) void {
    if (bytes.len == 0) return abortSessionById(self, session_id);

    const parsed = codec.parseExactFrame(bytes) catch |err| {
        std.log.warn("[PUSH] malformed handed-off streaming frame: {}", .{err});
        return;
    };

    if (!parsed.header.isOpen()) return continueById(self, session_id, parsed);
    if (self.egress.sessions.findById(session_id) != null) {
        std.log.warn("[PUSH] duplicate streaming session {} handed off", .{session_id});
        return;
    }
    const session = openSession(self, realm, parsed, .handoff, .{ .handoff_id = session_id }) orelse return;
    closeEmptyHandoff(self, session);
}

/// 跨节点流在本节点重新发号，只允许一次节点内转投。
pub fn beginPeerSession(self: *DataPlane, realm: RealmId, input: inflight.InboundStream, parsed: codec.Frame) ?u64 {
    const session = openSession(self, realm, parsed, .{ .peer = input }, .{}) orelse return null;
    return session.id;
}

/// 对等节点和本机交接都通过会话号续传。空交接可能已在 OPEN 时释放。
pub fn continueById(self: *DataPlane, session_id: u64, parsed: codec.Frame) void {
    const session = self.egress.sessions.findById(session_id) orelse return;
    writeSessionFrame(self, session, parsed);
}

/// 按会话号异常终止一个会话；查不到就什么也不做。
pub fn abortSessionById(self: *DataPlane, session_id: u64) void {
    const session = self.egress.sessions.findById(session_id) orelse return;
    abortSession(self, session);
}

/// 流式推送的 OPEN：冻结成员集合，为每个目标开一条专属流。
///
/// 回报在**这一刻**结算完：可达性此刻就已经定了（成员集合已冻结），而后续 DATA 帧上
/// 没有目标列表，再也没有第二次结算的机会。
pub fn openStreamingPush(
    self: *DataPlane,
    transport: BackendTransport,
    realm: RealmId,
    key: inflight.StreamKey,
    parsed: codec.Frame,
) bool {
    var report = ReportBuilder{ .buf = self.egress.report_buf };
    const requested = if (parsed.header.flags.report) &report else null;
    _ = openSession(self, realm, parsed, .{ .backend = key }, .{ .report = requested }) orelse return false;
    if (requested) |result| result.send(transport, key.stream);
    return true;
}

/// 校验和占槽先于任何投递。只有交接沿用已有 ID，只有后端能请求回报。
fn openSession(
    self: *DataPlane,
    realm: RealmId,
    parsed: codec.Frame,
    origin: push_session.Origin,
    options: struct { handoff_id: ?u64 = null, report: ?*ReportBuilder = null },
) ?*push_session.Session {
    const list = decodeStreamingTargets(parsed) orelse return null;
    const sessions = &self.egress.sessions;
    std.debug.assert((origin == .handoff) == (options.handoff_id != null));
    std.debug.assert(origin == .backend or options.report == null);
    const id = options.handoff_id orelse sessions.nextId();
    const session = sessions.open(id, realm, origin, self.nowUs()) orelse {
        std.log.warn("[PUSH] worker {} refused {s} streaming session {}", .{ self.worker_id, @tagName(origin), id });
        return null;
    };

    const view = self.placement.view;
    const kind = parsed.header.dest_kind;
    const routes = switch (origin) {
        .backend => RouteSet.targets(view, &self.egress.target_nodes, realm, kind, list),
        .peer => RouteSet.fromPeer(view, list),
        .handoff => RouteSet{},
    };
    const sent = routes.send(self, realm, parsed.bytes, session);
    for (0..list.count) |i| {
        const target = list.get(i);
        const local = session.hasLocalCapacity() and attachTarget(self, session, parsed, target);
        // 本地满额后仍要结算其余目标。远端 Worker 或节点可能已受理。
        if (options.report) |result| {
            if (!sent.reached(view, realm, kind, target, local)) result.add(target);
        } else if (!session.hasLocalCapacity()) break;
    }

    switch (origin) {
        .backend => |key| std.log.info("[PUSH] streaming session {} opened: backend_stream={} realm={} kind={s} targets={} locals={} routed={}", .{
            id, key.stream, realm, @tagName(kind), list.count, session.local_len, sent.count(),
        }),
        .peer => std.log.info("[PEER] streaming session {} realm={} kind={s} locals={} routed={}", .{
            id, realm, @tagName(kind), session.local_len, sent.count(),
        }),
        .handoff => {},
    }
    return session;
}

/// 把会话的一帧续传投给所有冻结在里面的位置与本地目标。
pub fn writeSessionFrame(self: *DataPlane, session: *push_session.Session, parsed: codec.Frame) void {
    const is_last = parsed.header.isLast();
    const bytes = parsed.bytes;

    sendToWorkers(self, session, bytes);
    // OPEN 冻结成员上限。每次续写只保留完整收到此前所有帧的接收者。
    // 原地压紧，不分配新数组，也不改变仍在线接收者的投递顺序。
    if (self.peer_links) |links| {
        var kept: u8 = 0;
        for (session.remoteNodes(), 0..) |stream, i| {
            if (!links.sendOn(stream, bytes, is_last)) {
                std.log.warn("[PUSH] streaming continuation to node {} failed", .{stream.node_id});
                continue;
            }
            if (i != kept) session.nodes[kept] = stream;
            kept += 1;
        }
        session.node_len = kept;
    }

    session.last_active = self.nowUs();
    var written: u8 = 0;
    for (session.localTargets(), 0..) |target, i| {
        const ctx = self.conn_manager.byToken(target.token) orelse continue;
        if (!ctx.canUseBindings(session.last_active)) {
            ctx.transport.resetSend(target.stream_id, 0);
            continue;
        }
        ctx.transport.write(target.stream_id, bytes, is_last) catch |err| {
            ctx.transport.resetSend(target.stream_id, 0);
            err_handler.reportError(.session, "Failed to continue a streaming push", err);
            continue;
        };
        if (i != written) session.locals[written] = target;
        written += 1;
    }
    session.local_len = written;

    if (is_last) {
        std.log.info("[PUSH] streaming session {} finished: locals={} nodes={}", .{ session.id, written, session.node_len });
        self.egress.sessions.close(session);
    } else closeEmptyHandoff(self, session);
}

/// 交接失败后，下一次有机会入队时只能作废该接收者的流。若连作废信号
/// 也无法入队且发送端已结束，接收 Worker 的会话空闲超时会负责重置。
fn sendToWorkers(self: *DataPlane, session: *push_session.Session, bytes: []const u8) void {
    const recipients = session.workers.unionWith(session.pending_aborts);
    var workers = recipients.iterator(.{});
    while (workers.next()) |id| {
        const aborting = session.pending_aborts.isSet(id);
        self.coordinator.messageRouter().send(@intCast(id), .{
            .payload = if (aborting) &.{} else bytes,
            .realm = session.realm,
            .session = session.id,
        }) catch |err| {
            session.workers.unset(id);
            session.pending_aborts.set(id);
            std.log.warn("[PUSH] session {} handoff to worker {} failed: {}", .{ session.id, id, err });
            continue;
        };
        if (aborting) session.pending_aborts.unset(id);
    }
}

/// 每个入口在分配会话和转投之前只解析、校验一次。
fn decodeStreamingTargets(parsed: codec.Frame) ?body.TargetList {
    if (!parsed.header.isPushOpen() or parsed.header.isLast()) return null;
    const list = body.TargetList.decode(parsed.body) catch |err| {
        std.log.warn("[PUSH] malformed streaming target list: {}", .{err});
        return null;
    };
    if (list.count > push_session.max_list_targets) {
        std.log.warn("[PUSH] a streaming push may address at most {} targets, got {}", .{
            push_session.max_list_targets,
            list.count,
        });
        return null;
    }
    return list;
}

/// 一个目标可对应多台设备。只要有一条本地流成功打开，该目标就已命中。
fn attachTarget(self: *DataPlane, session: *push_session.Session, parsed: codec.Frame, id: u64) bool {
    const before = session.local_len;
    var it = fanout.localConnections(self, parsed.header.dest_kind, session.realm, id);
    while (it.nextRecipient(session.last_active)) |target| {
        if (!session.hasLocalCapacity()) {
            std.log.warn("[PUSH] session {} reached its {}-connection limit", .{ session.id, session.local_len });
            break;
        }
        const token = self.conn_manager.tokenFor(target.session_handle) orelse continue;
        const stream = target.transport.open(parsed.bytes, false) catch |err| {
            err_handler.reportError(.session, "Failed to open a streaming push stream", err);
            continue;
        };
        session.addLocalAssumeCapacity(.{ .token = token, .stream_id = stream });
    }
    return session.local_len != before;
}

/// 异常终止一个会话：把所有下游流重置掉。
///
/// **重置而不是 fin**：fin 的含义是"完整结束"，客户端会把半个文件当成整个文件收下，
/// 而它没有任何方式发现自己被截断了。RESET_STREAM 才是"这一段作废"。
///
/// 同机其他 Worker 收不到 RESET——它们持有自己的会话。所以给它们发一条空载荷的
/// 交接消息当作废信号；跨节点那一跳靠重置对等链路上那条流，对面按兜底回收收尾。
pub fn abortSession(self: *DataPlane, session: *push_session.Session) void {
    for (session.localTargets()) |target| {
        const ctx = self.conn_manager.byToken(target.token) orelse continue;
        ctx.transport.resetSend(target.stream_id, 0);
    }

    sendToWorkers(self, session, &.{});
    if (self.peer_links) |links| {
        for (session.remoteNodes()) |stream| links.resetSession(stream);
    }

    std.log.warn("[PUSH] streaming session {} aborted", .{session.id});
    self.egress.sessions.close(session);
}

/// Handoffs terminate locally. The sender owns the upstream stream, and
/// membership is frozen, so later DATA cannot acquire a new recipient here.
fn closeEmptyHandoff(self: *DataPlane, session: *push_session.Session) void {
    if (session.origin == .handoff and session.local_len == 0) self.egress.sessions.close(session);
}

/// A STOP withdraws one stream. Revocation and disconnect withdraw them all.
/// A disconnected transport must never be called from its close callback.
pub fn detachLocal(self: *DataPlane, ctx: *ConnectionContext, event: union(enum) { stop: u64, revoked, closed }) void {
    const sessions = &self.egress.sessions;
    if (sessions.liveCount() == 0) return;
    const token = self.conn_manager.tokenFor(ctx.session_handle) orelse return;
    for (sessions.sessions) |*session| {
        if (!session.active()) continue;
        var i = session.local_len;
        while (i != 0) {
            i -= 1;
            const target = session.locals[i];
            if (event == .stop and event.stop != target.stream_id) continue;
            if (target.token.encode() != token.encode()) continue;
            session.local_len -= 1;
            session.locals[i] = session.locals[session.local_len];
            if (event != .closed) ctx.transport.resetSend(target.stream_id, 0);
            closeEmptyHandoff(self, session);
            if (event == .stop) return;
        }
    }
}
