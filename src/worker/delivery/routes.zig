//! Select unique destinations and track acceptance separately from local delivery.
const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const RealmId = foundation.realm.RealmId;
const protocol = @import("../../protocol/mod.zig");
const body = protocol.body;
const frame = protocol.frame;
const push_session = @import("../push_session.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;

/// 可以被去重记账的节点编号上限。
///
/// 去重不是优化而是**正确性**：同一份帧发两次给同一个位置，那个位置会把它投给同一批
/// 连接两次。编号超出这个范围的节点因此被判为不可投递（记 warn + 回报不可达），
/// 而不是"不去重照样发"。1024 与 `cluster.max_nodes` 的默认值一致。
const max_routable_nodes: usize = 1024;

/// 一次扇出里需要转投的位置集合。
///
/// 它就是设计文档 §8.5 的"目标集合函数"的运行期形态：**策略只决定这个集合有多大，
/// 不决定怎么送。** 亲和模式下每个目标往里加一个位置，广播模式下一次加满；两种模式
/// 之后走的是同一条 `flush`。刻意不做成两条代码路径——它们的正确性不变量不同
/// （亲和要强制重定向、广播不要），做成两套实现的话运维配错就是静默的消息丢失。
///
/// 用定长数组而不是位集合：`[256]` + `[1024]` 各两份是 2.5KB 栈空间，一次 memset
/// 的代价对一次扇出可以忽略，换来的是没有任何位运算需要读者验证。
pub const RouteSet = struct {
    /// 本节点其他 Worker，下标即 worker_id。
    worker_pending: [256]bool = @splat(false),
    worker_accepted: [256]bool = @splat(false),
    /// 其他节点，下标即 node_id。
    node_pending: [max_routable_nodes]bool = @splat(false),
    node_accepted: [max_routable_nodes]bool = @splat(false),
    /// 实际发出的转投次数（去重之后）。
    sent: usize = 0,
    /// 只在本节点内转投，永不发给别的节点。
    ///
    /// 对等节点送进来的帧用这个模式，它是**防环的第二道**：跨节点一跳 + 节点内一跳，
    /// 总跳数被结构性地限死在 2。没有它，两个节点的选址视图短暂不一致时就能让一帧
    /// 在两个节点之间来回弹。
    local_only: bool = false,

    /// 记下一个待转投的位置；就是本 Worker 时什么也不做。
    pub fn mark(self: *RouteSet, worker: *DataPlane, home: foundation.placement.Location) void {
        if (home.node_id != worker.placement.view.self.node_id) {
            if (self.local_only) return;
            if (home.node_id < max_routable_nodes) self.node_pending[home.node_id] = true;
            return;
        }
        if (home.worker_id != worker.placement.view.self.worker_id) {
            self.worker_pending[home.worker_id] = true;
        }
    }

    /// One-shot and streaming pushes must select the same destinations.
    /// Groups can span every node. Peer affinity still probes all local workers.
    pub fn markTargets(self: *RouteSet, worker: *DataPlane, realm: RealmId, kind: frame.DestKind, list: body.TargetList) void {
        if (kind == .multicast or worker.placement.view.strategy == .broadcast) {
            self.markAll(worker);
            return;
        }
        if (list.count > 0) self.markAllWorkers(worker);
        for (0..list.count) |i| self.markHome(worker, realm, list.get(i));
    }

    /// 记下一个目标的全部候选位置。
    ///
    /// 稳定期就是一个 home；成员刚变过且这个键漂移了就是两个（§8.5 的双查）。
    /// 多发的那一份不会造成重复投递：一条连接只存在于一个位置上，另一个位置查不到
    /// 索引就什么也不做——这与广播策略下"查不到是正常情形"是同一件事。
    fn markHome(self: *RouteSet, worker: *DataPlane, realm: RealmId, dest_id: u64) void {
        for (worker.placement.view.candidates(realm, dest_id).slice()) |home| self.mark(worker, home);
    }

    /// 记下本节点所有其他 Worker。
    ///
    /// 节点级亲和不能推出节点内连接归属：WSS 的 TCP 连接由 reuseport 选中后无法在
    /// 认证完成时搬运 TLS 状态，macOS 上也没有 Linux cBPF 能保证 Raw QUIC 首包落在
    /// hint 指定的 Worker。因此 `.peer` 到达目标节点后同样必须问过所有 Worker；每条
    /// 连接只存在于一个本地索引里，所以不会重复投递。
    pub fn markAllWorkers(self: *RouteSet, worker: *DataPlane) void {
        var worker_id: u16 = 0;
        while (worker_id < worker.placement.view.worker_count) : (worker_id += 1) {
            if (worker_id != @as(u16, worker.placement.view.self.worker_id)) self.worker_pending[worker_id] = true;
        }
    }

    /// 记下所有其他节点；`local_only` 的入站交接绝不再次跨节点。
    fn markAllNodes(self: *RouteSet, worker: *DataPlane) void {
        if (self.local_only) return;
        for (worker.placement.view.nodes) |node_id| {
            if (node_id == worker.placement.view.self.node_id) continue;
            if (node_id < max_routable_nodes) self.node_pending[node_id] = true;
        }
    }

    /// 记下本节点所有其他 Worker，以及（非 local_only 时）所有其他节点。
    pub fn markAll(self: *RouteSet, worker: *DataPlane) void {
        self.markAllWorkers(worker);
        self.markAllNodes(worker);
    }

    /// 把这一帧发给集合里的每个位置，每个位置只发一次。
    pub fn flush(self: *RouteSet, worker: *DataPlane, realm: RealmId, bytes: []const u8) void {
        for (self.worker_pending, 0..) |pending, worker_id| {
            if (!pending) continue;
            worker.coordinator.messageRouter().deliver(@intCast(worker_id), bytes, realm, 0) catch |err| {
                // 必须可观测：静默丢弃会表现成"某些设备偶发收不到推送"，
                // 而那是最难定位的一类故障。
                std.log.warn("[ROUTE] app message handoff to worker {} failed: {}", .{ worker_id, err });
                continue;
            };
            self.worker_accepted[worker_id] = true;
            self.sent += 1;
        }

        for (self.node_pending, 0..) |pending, node_id| {
            if (!pending) continue;
            // 跨节点走对等网关节点的 QUIC 链路（设计文档 §8.5）。链路不可用时
            // `send` 返回 false，这个节点上的目标随后会被回报为不可达——不把一次明确的
            // 路由失败伪装成成功。持久消息仍必须由后端先落库，不能只依赖这份受理回报。
            const links = if (worker.peer_links) |value| value else {
                std.log.warn("[ROUTE] cross-node delivery needs cluster.peer_* certificates; node {} unreachable", .{node_id});
                continue;
            };
            if (links.send(@intCast(node_id), realm, bytes)) {
                self.node_accepted[node_id] = true;
                self.sent += 1;
            }
        }
    }

    /// 流式会话的 OPEN 转投：与 `flush` 用同一份位置集合，但**记住发给了谁**。
    ///
    /// 后续 DATA 帧上没有目标列表，所以位置集合不能每帧重算——它在 OPEN 这一刻
    /// 就被冻结进会话里（§5.3 的"成员集合在 OPEN 时冻结"）。
    ///
    /// 同机跨 Worker 只需要记住 worker_id：那一跳的会话身份是信封里的会话号。
    /// 跨节点要记住一条流：那一跳的会话身份是对等链路上的一条专属流。
    pub fn flushSession(
        self: *RouteSet,
        worker: *DataPlane,
        session: *push_session.Session,
        bytes: []const u8,
    ) void {
        for (self.worker_pending, 0..) |pending, worker_id| {
            if (!pending) continue;
            worker.coordinator.messageRouter().deliver(@intCast(worker_id), bytes, session.realm, session.id) catch |err| {
                std.log.warn("[ROUTE] streaming handoff to worker {} failed: {}", .{ worker_id, err });
                continue;
            };
            self.worker_accepted[worker_id] = true;
            session.workers[worker_id] = true;
            self.sent += 1;
        }

        for (self.node_pending, 0..) |pending, node_id| {
            if (!pending) continue;
            const links = if (worker.peer_links) |value| value else {
                std.log.warn("[ROUTE] cross-node streaming needs cluster.peer_* certificates; node {} unreachable", .{node_id});
                continue;
            };
            const stream = links.beginSession(@intCast(node_id), session.realm, bytes) orelse continue;
            if (!session.addNode(stream)) {
                // 后面那些节点掉出会话。不推倒已经建好的部分：那些客户端已经收到
                // 头部，把它们的流也砍掉等于让更多人拿到残缺的字节流。
                std.log.warn("[PUSH] streaming session spans more than {} nodes, node {} dropped", .{ push_session.max_nodes, node_id });
                return;
            }
            self.node_accepted[node_id] = true;
            self.sent += 1;
        }
    }

    /// 这个位置那一次转投是否被受理。
    ///
    /// 回报语义是**「本位置是否受理」而不是「是否已投递」**：给跨位置这一跳单独加 ack
    /// 并不能让端到端可靠（客户端那一跳照样会丢），只是把不可靠往后推一格。真正要
    /// "消息必达"必须靠后端预先持久化 + 客户端游标拉取。
    pub fn accepted(self: *const RouteSet, worker: *DataPlane, home: ?foundation.placement.Location) bool {
        const location = home orelse return false;
        if (location.node_id != worker.placement.view.self.node_id) {
            return location.node_id < max_routable_nodes and self.node_accepted[location.node_id];
        }
        if (location.worker_id == worker.placement.view.self.worker_id) return false;
        return self.worker_accepted[location.worker_id];
    }

    /// 这个目标的候选位置里有任何一个受理了这一次转投。
    ///
    /// 必须与 `markHome` 用同一份候选枚举：双查窗口里连接可能还在旧 home 上，
    /// 结算时只看新 home 会把“已经被旧 home 受理”误报成不可达，破坏回报的一致性。
    fn acceptedHome(self: *const RouteSet, worker: *DataPlane, realm: RealmId, dest_id: u64) bool {
        for (worker.placement.view.candidates(realm, dest_id).slice()) |home| {
            if (self.accepted(worker, home)) return true;
        }
        return false;
    }

    /// 本节点是否有另一个 Worker 受理了交接。
    ///
    /// 这是队列受理，不是终端确认；与 `acceptedHome` 原有语义相同。端到端必达仍由
    /// 后端离线存储 + 客户端游标补偿提供。
    fn acceptedByAnyWorker(self: *const RouteSet) bool {
        for (self.worker_accepted) |was_accepted| {
            if (was_accepted) return true;
        }
        return false;
    }

    /// `.peer` 的受理判据：目标节点内任一 Worker，或 HRW 选中的远端候选节点。
    pub fn acceptedPeer(self: *const RouteSet, worker: *DataPlane, realm: RealmId, dest_id: u64) bool {
        return self.acceptedByAnyWorker() or self.acceptedHome(worker, realm, dest_id);
    }
};
