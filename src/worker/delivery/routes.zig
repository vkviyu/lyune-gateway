//! 先选择位置，再投递。返回值只包含实际接受过 OPEN 的位置。
//! 客户端连接归属由接入时的 reuseport 决定，同节点内必须查询所有 Worker。
const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const placement = foundation.placement;
const RealmId = foundation.realm.RealmId;
const protocol = @import("../../protocol/mod.zig");
const push_session = @import("../push_session.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;

const NodeSet = std.DynamicBitSetUnmanaged;

pub const RouteSet = struct {
    workers: push_session.WorkerSet = .initEmpty(),
    nodes: NodeSet = .{},

    /// 借用 Worker 预分配的位图。只在本轮投递期间有效。
    pub fn init(storage: *NodeSet) RouteSet {
        storage.unsetAll();
        return .{ .nodes = storage.* };
    }

    fn otherWorkers(view: placement.View) push_session.WorkerSet {
        var workers = push_session.WorkerSet.initEmpty();
        for (0..view.worker_count) |id| {
            if (id != view.self.worker_id) workers.set(id);
        }
        return workers;
    }

    /// 对等节点发来的消息只允许在本机交接。空节点集合不能选中任何远端。
    pub fn fromPeer(view: placement.View, list: protocol.body.TargetList) RouteSet {
        if (list.count == 0) return .{};
        return .{ .workers = otherWorkers(view) };
    }

    pub fn all(view: placement.View, storage: *NodeSet) RouteSet {
        var result = init(storage);
        result.workers = otherWorkers(view);
        for (view.nodes) |id| {
            if (id != view.self.node_id) result.markNode(id);
        }
        return result;
    }

    /// 组成员可以分布在所有节点。亲和投递同时覆盖成员变更期间的新旧 home。
    pub fn targets(view: placement.View, storage: *NodeSet, realm: RealmId, kind: protocol.frame.DestKind, list: protocol.body.TargetList) RouteSet {
        if (list.count == 0) return .{};
        if (kind == .multicast or view.strategy == .broadcast) return all(view, storage);
        var result = init(storage);
        result.workers = otherWorkers(view);
        for (0..list.count) |i| {
            for (view.candidates(realm, list.get(i)).slice()) |home| {
                if (home.node_id != view.self.node_id) result.markNode(home.node_id);
            }
        }
        return result;
    }

    fn markNode(self: *RouteSet, id: u16) void {
        if (id != 0 and id < self.nodes.capacity()) self.nodes.set(id);
    }

    /// 每个位置只发一次。流式推送冻结已受理的 Worker 和节点流，DATA 沿用原集合。
    pub fn send(self: *const RouteSet, worker: *DataPlane, realm: RealmId, bytes: []const u8, session: ?*push_session.Session) RouteSet {
        var sent = if (self.nodes.capacity() == 0) RouteSet{} else init(&worker.egress.accepted_nodes);
        var workers = self.workers.iterator(.{});
        while (workers.next()) |id| {
            worker.coordinator.messageRouter().send(@intCast(id), .{
                .payload = bytes,
                .realm = realm,
                .session = if (session) |s| s.id else 0,
            }) catch |err| {
                std.log.warn("[ROUTE] handoff to worker {} failed: {}", .{ id, err });
                continue;
            };
            sent.workers.set(id);
        }
        if (session) |s| s.workers = sent.workers;

        if (self.nodes.findFirstSet() == null) return sent;
        const links = worker.peer_links orelse {
            std.log.warn("[ROUTE] peer links unavailable, {} nodes unreachable", .{self.nodes.count()});
            return sent;
        };
        var batch = links.prepare(realm, bytes, session == null) orelse return sent;
        var nodes = self.nodes.iterator(.{});
        while (nodes.next()) |id| {
            // Reserve a place in the frozen set before opening a remote stream.
            if (session) |s| {
                if (!s.hasNodeCapacity()) {
                    std.log.warn("[PUSH] session {} reached its {}-node limit", .{ s.id, push_session.max_remote_nodes });
                    break;
                }
            }
            const stream = batch.send(@intCast(id)) orelse continue;
            if (session) |s| s.addNodeAssumeCapacity(stream);
            sent.nodes.set(id);
        }
        return sent;
    }

    pub fn count(self: *const RouteSet) usize {
        return self.workers.count() + self.nodes.count();
    }

    pub fn contains(self: *const RouteSet, view: placement.View, location: placement.Location) bool {
        if (location.node_id == view.self.node_id) return self.workers.isSet(location.worker_id);
        return location.node_id < self.nodes.capacity() and self.nodes.isSet(location.node_id);
    }

    /// 下游接收表示交接成功，终端已读或落库由业务层确认。
    pub fn reached(self: *const RouteSet, view: placement.View, realm: RealmId, kind: protocol.frame.DestKind, id: u64, local: bool) bool {
        // Multicast reports only actual local delivery. Peer delivery also
        // accepts a successful handoff to a candidate location.
        return local or (kind == .peer and self.acceptedPeer(view, realm, id));
    }

    fn acceptedPeer(self: *const RouteSet, view: placement.View, realm: RealmId, dest_id: u64) bool {
        if (self.workers.findFirstSet() != null) return true;
        for (view.candidates(realm, dest_id).slice()) |home| {
            if (self.contains(view, home)) return true;
        }
        return false;
    }
};

test "local fanout selects each other worker once and never forwards to a peer" {
    const view = placement.View{
        .strategy = .broadcast,
        .self = .{ .node_id = 1, .worker_id = 255 },
        .worker_count = 256,
        .nodes = &.{ 0, 1, 2, 2, 1023, 1024, 1500, 2047, 2048 },
    };
    var body: [16]u8 = undefined;
    const size = try protocol.body.TargetList.encode(&body, &.{42});
    const local = RouteSet.fromPeer(view, try protocol.body.TargetList.decode(body[0..size]));
    try std.testing.expectEqual(@as(usize, 255), local.count());
    try std.testing.expect(!local.contains(view, view.self));
    try std.testing.expect(local.workers.isSet(0));
    try std.testing.expectEqual(@as(usize, 0), local.nodes.count());

    var storage = try NodeSet.initEmpty(std.testing.allocator, 2048);
    defer storage.deinit(std.testing.allocator);
    const all_nodes = RouteSet.all(view, &storage);
    try std.testing.expectEqual(255 + 5, all_nodes.count());
    for ([_]u16{ 2, 1023, 1024, 1500, 2047 }) |node| {
        try std.testing.expect(all_nodes.contains(view, .{ .node_id = node, .worker_id = 0 }));
    }
    try std.testing.expect(!all_nodes.contains(view, .{ .node_id = 2048, .worker_id = 0 }));

    var next = RouteSet.init(&storage);
    try std.testing.expectEqual(0, next.count());
    for ([_]u16{ 0, 1500, 1500, 2048, 65535 }) |id| next.markNode(id);
    try std.testing.expectEqual(1, next.count());
    try std.testing.expect(next.nodes.isSet(1500));
}

test "an empty target list selects no workers or nodes even in broadcast mode" {
    const view = placement.View{
        .strategy = .broadcast,
        .self = .{ .node_id = 1, .worker_id = 0 },
        .worker_count = 2,
        .nodes = &.{ 1, 2 },
    };
    var storage = try NodeSet.initEmpty(std.testing.allocator, 3);
    defer storage.deinit(std.testing.allocator);
    var body: [16]u8 = undefined;
    const size = try protocol.body.TargetList.encode(&body, &.{});
    const empty = try protocol.body.TargetList.decode(body[0..size]);
    try std.testing.expectEqual(0, RouteSet.fromPeer(view, empty).count());
    try std.testing.expectEqual(0, RouteSet.targets(view, &storage, 7, .peer, empty).count());
    try std.testing.expectEqual(0, RouteSet.targets(view, &storage, 7, .multicast, empty).count());
}

test "peer reports accept a local handoff or either home, never an unrelated node" {
    const view = placement.View{
        .strategy = .affinity,
        .self = .{ .node_id = 1, .worker_id = 0 },
        .worker_count = 2,
        .nodes = &.{1500},
        .prev_nodes = &.{1024},
    };
    var storage = try NodeSet.initEmpty(std.testing.allocator, 1501);
    defer storage.deinit(std.testing.allocator);
    var targets = try NodeSet.initEmpty(std.testing.allocator, storage.capacity());
    defer targets.deinit(std.testing.allocator);
    var body: [16]u8 = undefined;
    const size = try protocol.body.TargetList.encode(&body, &.{42});
    const list = try protocol.body.TargetList.decode(body[0..size]);
    const selected = RouteSet.targets(view, &targets, 7, .peer, list);
    try std.testing.expect(selected.nodes.isSet(1500));
    try std.testing.expect(selected.nodes.isSet(1024));
    try std.testing.expectEqual(2, selected.nodes.count());

    var sent = RouteSet.init(&storage);
    sent.nodes.set(4);
    try std.testing.expect(!sent.acceptedPeer(view, 7, 42));
    for ([_]usize{ 1500, 1024 }) |node| {
        sent.nodes.set(node);
        try std.testing.expect(sent.acceptedPeer(view, 7, 42));
        sent.nodes.unset(node);
    }
    sent.workers.set(1);
    try std.testing.expect(sent.acceptedPeer(view, 7, 42));
}
