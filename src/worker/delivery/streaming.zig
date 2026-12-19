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
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const inflight = @import("../inflight.zig");
const push_session = @import("../push_session.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;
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
    if (bytes.len == 0) {
        const session = self.egress.sessions.findById(session_id) orelse return;
        abortSession(self, session);
        return;
    }

    const parsed = codec.parseExactFrame(bytes) catch |err| {
        std.log.warn("[PUSH] malformed handed-off streaming frame: {}", .{err});
        return;
    };

    if (parsed.header.isOpen()) {
        if (self.egress.sessions.findById(session_id) != null) {
            std.log.warn("[PUSH] duplicate streaming session {} handed off", .{session_id});
            return;
        }
        const session = self.egress.sessions.open(session_id, realm, null, self.nowUs()) orelse {
            std.log.warn("[PUSH] too many streaming sessions on worker {}, session {} dropped", .{ self.worker_id, session_id });
            return;
        };
        var reached: [push_session.max_list_targets]bool = @splat(false);
        const attached = attachSessionTargets(self, session, parsed, &reached) orelse {
            self.egress.sessions.close(session);
            return;
        };
        // 本 Worker 一个目标都没有是常态（dest 索引每 Worker 一份），此时不留条目
        // ——留着只会占额度，而后续 DATA 查不到会话本来就什么也不做。
        if (attached == 0) self.egress.sessions.close(session);
        return;
    }

    // DATA：查不到会话说明本 Worker 在这个会话里没有目标，与一次性投递"查不到索引
    // 就什么也不做"是同一件事，不是错误。
    const session = self.egress.sessions.findById(session_id) orelse return;
    writeSessionFrame(self, session, parsed);
}

/// 对等节点在一条链路流上开始了一个流式会话（设计文档 §8.5 的跨节点那一半）。
///
/// 与一次性投递同理，允许**一次节点内转投**、之后不再转投，所以总跳数仍然被结构性地
/// 限死在 2，不需要跳数字段。
///
/// 会话号由本节点重新发：对面那条流的编号是它的内部记账，本节点的交接信封要用自己的。
/// 返回新会话号；开不出来返回 null。
pub fn beginPeerSession(self: *DataPlane, realm: RealmId, parsed: codec.Frame) ?u64 {
    switch (parsed.header.dest_kind) {
        .peer, .multicast => {},
        // ingress 已经把这两种拒掉了；走到这里说明调用方绕过了校验。
        .gateway, .service => return null,
    }

    // 先校验，再开会话、再转投：反过来的话超限是在附着阶段才发现的，而那时 OPEN
    // 已经发到本节点其他 Worker 去了，只能再补一轮作废信号。
    const list = decodeStreamingTargets(parsed) orelse return null;

    const session = self.egress.sessions.open(
        self.egress.sessions.nextId(),
        realm,
        null,
        self.nowUs(),
    ) orelse {
        std.log.warn("[PEER] too many streaming sessions, refusing a peer session", .{});
        return null;
    };

    var routes = RouteSet{ .local_only = true };
    // 对等节点已经完成节点级选址；无论 `.peer` 还是 `.multicast`，本节点内都必须
    // 问过每个 Worker。流式会话会把实际受理过 OPEN 的 Worker 集合冻结下来。
    if (list.count > 0) routes.markAllWorkers(self);
    routes.flushSession(self, session, parsed.bytes);

    var reached: [push_session.max_list_targets]bool = @splat(false);
    const attached = attachSessionTargets(self, session, parsed, &reached) orelse {
        abortSession(self, session);
        return null;
    };

    std.log.info("[PEER] streaming session {} realm={} kind={s} locals={} routed={}", .{
        session.id,
        realm,
        @tagName(parsed.header.dest_kind),
        attached,
        routes.sent,
    });
    return session.id;
}

/// 对等节点在会话流上续传的一帧。
pub fn continuePeerSession(self: *DataPlane, session_id: u64, parsed: codec.Frame) void {
    const session = self.egress.sessions.findById(session_id) orelse return;
    writeSessionFrame(self, session, parsed);
}

/// 按会话号异常终止一个会话；查不到就什么也不做。
pub fn abortSessionById(self: *DataPlane, session_id: u64) void {
    const session = self.egress.sessions.findById(session_id) orelse return;
    abortSession(self, session);
}

/// 兜底回收静默超时的会话。由 Worker 的周期定时器调用。
///
/// 它兜的是"后端既不发 eof 也不关流"这一种。没有它，那些会话会一直占着会话表的
/// 额度和客户端的推送流，而客户端则一直等一段永远不来的尾巴。
pub fn purgeExpiredSessions(self: *DataPlane, now: u64) void {
    // 每轮最多扫一遍表：`abortSession` 会释放槽位，所以循环一定收敛，
    // 但显式限次让"表被写坏"退化成一次跳过而不是死循环。
    for (0..push_session.max_sessions) |_| {
        const session = self.egress.sessions.expired(now) orelse return;
        std.log.warn("[PUSH] streaming session {} idle for too long", .{session.id});
        abortSession(self, session);
    }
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
    const list = body.TargetList.decode(parsed.body) catch |err| {
        std.log.warn("[PUSH] malformed streaming target list on backend_stream={}: {}", .{ key.stream, err });
        return false;
    };
    // 在开会话、转投任何一帧**之前**就把超限的拒掉：等到附着阶段才发现，OPEN 已经
    // 发到别的位置去了，只能再补一轮作废信号。
    //
    // 这一道是后端**能控制**的（列表是它编的），所以硬拒而不是截断成前 N 个
    // ——截断会让后端以为全都发出去了。
    if (list.count > push_session.max_list_targets) {
        std.log.warn("[PUSH] a streaming push may address at most {} targets, got {}: backend_stream={}", .{
            push_session.max_list_targets,
            list.count,
            key.stream,
        });
        return false;
    }

    const session = self.egress.sessions.open(
        self.egress.sessions.nextId(),
        realm,
        key,
        self.nowUs(),
    ) orelse {
        std.log.warn("[PUSH] too many concurrent streaming sessions, refusing backend_stream={}", .{key.stream});
        return false;
    };

    // 位置集合与一次性推送用同一套判据（§8.5），只是结果被冻结进会话而不是用完就扔。
    // 节点内仍需广播 OPEN：后续 DATA 没有目标列表，实际受理的 Worker 集合必须在这里冻结。
    var routes = RouteSet{};
    routes.markTargets(self, realm, parsed.header.dest_kind, list);
    routes.flushSession(self, session, parsed.bytes);

    var reached: [push_session.max_list_targets]bool = @splat(false);
    const attached = attachSessionTargets(self, session, parsed, &reached) orelse {
        abortSession(self, session);
        return false;
    };

    std.log.info("[PUSH] streaming session {} opened: backend_stream={} realm={} kind={s} targets={} locals={} routed={}", .{
        session.id,
        key.stream,
        realm,
        @tagName(parsed.header.dest_kind),
        list.count,
        attached,
        routes.sent,
    });

    if (!parsed.header.flags.report) return true;

    var report = ReportBuilder{ .buf = self.egress.report_buf };
    for (0..list.count) |i| {
        if (reached[i]) continue;
        const target = list.get(i);
        // `.peer` 的回报要算上"被别的位置受理"；`.multicast` 不能——组成员在别的位置
        // 有没有人，发起方无从得知（这正是组播省下 O(成员数) 的代价）。
        if (parsed.header.dest_kind == .peer and routes.acceptedPeer(self, realm, target)) continue;
        report.add(target);
    }

    // 回报带 fin 写在回程方向上。QUIC 的两个方向各自独立收尾，所以这不会妨碍后端
    // 继续在同一条流上发 DATA。
    report.send(transport, key.stream);
    return true;
}

/// 把会话的一帧续传投给所有冻结在里面的位置与本地目标。
pub fn writeSessionFrame(self: *DataPlane, session: *push_session.Session, parsed: codec.Frame) void {
    const is_last = parsed.header.isLast();
    const bytes = parsed.bytes;

    for (session.workers, 0..) |accepted, worker_id| {
        if (!accepted) continue;
        self.coordinator.messageRouter().deliver(@intCast(worker_id), bytes, session.realm, session.id) catch |err| {
            std.log.warn("[PUSH] streaming continuation to worker {} failed: {}", .{ worker_id, err });
        };
    }

    if (self.peer_links) |links| {
        for (session.remoteNodes()) |stream| {
            if (!links.sendOn(stream, bytes, is_last)) {
                std.log.warn("[PUSH] streaming continuation to node {} failed", .{stream.node_id});
            }
        }
    }

    var written: usize = 0;
    for (session.localTargets()) |target| {
        // token 带 generation：连接中途断开、槽位被复用时这里必定失配，
        // 那个目标就自然掉出会话——而不是把这一帧写进另一个用户的连接。
        const ctx = self.conn_manager.byToken(target.token) orelse continue;
        ctx.transport.write(target.stream_id, bytes, is_last) catch |err| {
            err_handler.reportError(.session, "Failed to continue a streaming push", err);
            continue;
        };
        written += 1;
    }

    session.last_active = self.nowUs();
    if (is_last) {
        std.log.info("[PUSH] streaming session {} finished: locals={} nodes={}", .{ session.id, written, session.node_len });
        self.egress.sessions.close(session);
    }
}

/// 一次附着尝试的结果。
const Attach = enum {
    attached,
    /// 这一条没附上（写失败、拿不到 token），但还可以试下一条。
    skipped,
    /// 本位置的连接数到顶了，不必再试。
    full,
};

/// 解出流式推送的目标列表并校验它的规模；不合法则记日志返回 null。
///
/// 每个位置都要独立校验一遍，不能只信发起方：对等节点送来的帧是**另一个节点**编的，
/// 而它可能跑着不同版本的上限。
fn decodeStreamingTargets(parsed: codec.Frame) ?body.TargetList {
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

/// 冻结本位置的成员集合：为每个在线的目标连接开一条专属推送流并写入 OPEN 帧。
///
/// 返回本位置附上的连接数；目标列表本身不合法时返回 null（调用方据此拒掉整个会话）。
fn attachSessionTargets(
    self: *DataPlane,
    session: *push_session.Session,
    parsed: codec.Frame,
    reached: *[push_session.max_list_targets]bool,
) ?usize {
    const list = decodeStreamingTargets(parsed) orelse return null;

    var attached: usize = 0;
    for (0..list.count) |i| {
        const count = switch (parsed.header.dest_kind) {
            .peer => attachDest(self, session, list.get(i), parsed.bytes),
            .multicast => attachGroup(self, session, list.get(i), parsed.bytes),
            .gateway, .service => return null,
        };
        reached[i] = count > 0;
        attached += count;
    }
    return attached;
}

/// 把这个 `dest_id` 名下本 Worker 的每条连接附进会话。
fn attachDest(self: *DataPlane, session: *push_session.Session, dest_id: u64, bytes: []const u8) usize {
    var it = self.conn_manager.destConnections(session.realm, dest_id);
    var count: usize = 0;
    while (it.next()) |target| switch (attachOne(self, session, target, bytes)) {
        .attached => count += 1,
        .skipped => {},
        .full => break,
    };
    return count;
}

/// 把这个组里本 Worker 的每条成员连接附进会话。
fn attachGroup(self: *DataPlane, session: *push_session.Session, group_id: u64, bytes: []const u8) usize {
    var it = self.conn_manager.groupConnections(session.realm, group_id);
    var count: usize = 0;
    while (it.next()) |target| switch (attachOne(self, session, target, bytes)) {
        .attached => count += 1,
        .skipped => {},
        .full => break,
    };
    return count;
}

/// 给一条连接开一条专属推送流并写入首帧。
fn attachOne(
    self: *DataPlane,
    session: *push_session.Session,
    target: *ConnectionContext,
    bytes: []const u8,
) Attach {
    if (session.local_len >= push_session.max_local_targets) {
        // 不推倒已经附上的那些：它们已经收到头部，把它们的流也砍掉等于让更多人
        // 拿到残缺的字节流。这一道超限是多设备放大造成的，网关只能被动接受。
        std.log.warn("[PUSH] streaming session {} hit the {}-connection cap at this position", .{
            session.id,
            push_session.max_local_targets,
        });
        return .full;
    }

    const token = self.conn_manager.tokenFor(target.session_handle) orelse return .skipped;
    // 不带 fin：这条流后面还有 DATA。
    const stream_id = target.transport.open(bytes, false) catch |err| {
        err_handler.reportError(.session, "Failed to open a streaming push stream", err);
        return .skipped;
    };
    return if (session.addLocal(.{ .token = token, .stream_id = stream_id })) .attached else .full;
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

    for (session.workers, 0..) |accepted, worker_id| {
        if (!accepted) continue;
        self.coordinator.messageRouter().deliver(@intCast(worker_id), &.{}, session.realm, session.id) catch |err| {
            std.log.warn("[PUSH] failed to tell worker {} that session {} is void: {}", .{ worker_id, session.id, err });
        };
    }

    if (self.peer_links) |links| {
        for (session.remoteNodes()) |stream| links.resetSession(stream);
    }

    std.log.warn("[PUSH] streaming session {} aborted", .{session.id});
    self.egress.sessions.close(session);
}
