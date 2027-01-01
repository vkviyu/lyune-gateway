//! Single-node tests inject messages and a deterministic clock. Multi-node
//! convergence and partitions are covered separately by sim.zig.
const std = @import("std");
const membership = @import("table.zig");
const codec = @import("codec.zig");
const net = @import("../../foundation/mod.zig").net;
const NodeId = membership.NodeId;
const swim = @import("swim.zig");
const Swim = swim.Swim;
const Config = swim.Config;

const testing = std.testing;

fn testConfig(node_id: NodeId) Config {
    return .{
        .node_id = node_id,
        .address = net.initIp4(.{ 10, 0, 0, @intCast(node_id) }, 7946),
        .max_nodes = 16,
        .seed = 42,
    };
}

fn peerAddress(node_id: NodeId) net.Address {
    return net.initIp4(.{ 10, 0, 0, @intCast(node_id) }, 7946);
}

/// 测试辅助：以 sender 名义构造一帧消息。
fn buildMessage(
    message_type: codec.MessageType,
    sender: NodeId,
    seq: u32,
    target: NodeId,
    events: []const codec.Event,
    buf: *[codec.max_message_size]u8,
) []const u8 {
    return codec.encode(message_type, sender, seq, target, events, buf) catch unreachable;
}

test "probe gets acked: member stays alive" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));

    // t=0 开启周期并 ping 成员 2。
    try node.tick(0);
    try testing.expectEqual(@as(usize, 1), node.pendingOutgoing().len);
    const ping = codec.decode(node.pendingOutgoing()[0].bytes()) catch unreachable;
    try testing.expectEqual(codec.MessageType.ping, ping.type);
    node.clearOutgoing();

    // 成员 2 应答同 seq 的 ack。
    var buf: [codec.max_message_size]u8 = undefined;
    try node.handleMessage(100, peerAddress(2), buildMessage(.ack, 2, ping.seq, 0, &.{}, &buf));

    // 周期结束后成员 2 仍是 alive。
    try node.tick(1000);
    try testing.expectEqual(membership.NodeStatus.alive, node.view().get(2).?.status);
}

test "unacked probe: suspect after period, dead after suspicion timeout" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));

    try node.tick(0); // ping 发出，无人应答
    try node.tick(500); // 直接超时 → 间接探测（无其他成员可委托，无帧发出）
    try node.tick(1000); // 周期结束 → suspect
    try testing.expectEqual(membership.NodeStatus.suspect, node.view().get(2).?.status);

    // LHM 在本地探测失败后提升到 2，故 suspicion 超时为
    // 4 × log2ceil(2) × 1000ms × 2 = 8000ms。
    try node.tick(7999);
    try testing.expectEqual(membership.NodeStatus.suspect, node.view().get(2).?.status);
    try node.tick(9000);
    try testing.expectEqual(membership.NodeStatus.dead, node.view().get(2).?.status);
}

test "suspicion about self is refuted with higher incarnation" {
    var node = try Swim.init(testing.allocator, testConfig(2));
    defer node.deinit();
    try node.addPeer(1, peerAddress(1));

    // 成员 1 的 ping 搭载了「怀疑节点 2（自己），incarnation 0」的事件。
    const suspect_self = [_]codec.Event{.{
        .node_id = 2,
        .status = .suspect,
        .incarnation = 0,
        .address = peerAddress(2),
    }};
    var buf: [codec.max_message_size]u8 = undefined;
    try node.handleMessage(0, peerAddress(1), buildMessage(.ping, 1, 7, 0, &suspect_self, &buf));

    // 反驳：incarnation 抬升到 1，且应答的 ack 搭载了新的 alive 自宣告。
    try testing.expectEqual(@as(u32, 1), node.incarnation);
    try testing.expectEqual(@as(u64, 1), node.stats.refutations);
    try testing.expectEqual(@as(usize, 1), node.pendingOutgoing().len);
    const ack = codec.decode(node.pendingOutgoing()[0].bytes()) catch unreachable;
    try testing.expectEqual(codec.MessageType.ack, ack.type);
    var found_refutation = false;
    for (ack.events()) |event| {
        if (event.node_id == 2 and event.status == .alive and event.incarnation == 1) found_refutation = true;
    }
    try testing.expect(found_refutation);

    // 另一成员晚到的旧怀疑不能再次拉长下一轮探测。
    try node.handleMessage(1, peerAddress(3), buildMessage(.ping, 3, 8, 0, &suspect_self, &buf));
    try testing.expectEqual(@as(u8, 2), node.health_multiplier);
}

test "ping_req relay: forward probe and relay ack back" {
    // 节点 3 是中转方：收到 1 对 2 的间接探测请求。
    var node = try Swim.init(testing.allocator, testConfig(3));
    defer node.deinit();
    try node.addPeer(1, peerAddress(1));
    try node.addPeer(2, peerAddress(2));

    var buf: [codec.max_message_size]u8 = undefined;
    try node.handleMessage(0, peerAddress(1), buildMessage(.ping_req, 1, 99, 2, &.{}, &buf));

    // 代发的 ping 使用节点 3 自己的序号。
    try testing.expectEqual(@as(usize, 1), node.pendingOutgoing().len);
    const relay_ping = codec.decode(node.pendingOutgoing()[0].bytes()) catch unreachable;
    try testing.expectEqual(codec.MessageType.ping, relay_ping.type);
    try testing.expectEqual(@as(NodeId, 3), relay_ping.sender);
    node.clearOutgoing();

    // 目标 2 的 ack 回来后，转发给请求方 1：sender 保持 2、seq 还原为 99。
    try node.handleMessage(10, peerAddress(2), buildMessage(.ack, 2, relay_ping.seq, 0, &.{}, &buf));
    try testing.expectEqual(@as(usize, 1), node.pendingOutgoing().len);
    const forwarded = codec.decode(node.pendingOutgoing()[0].bytes()) catch unreachable;
    try testing.expectEqual(codec.MessageType.ack, forwarded.type);
    try testing.expectEqual(@as(NodeId, 2), forwarded.sender);
    try testing.expectEqual(@as(u32, 99), forwarded.seq);
    try testing.expect(std.meta.eql(peerAddress(1), node.pendingOutgoing()[0].to));
}

test "gossip learns unknown member from piggybacked alive event" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));

    const newcomer = [_]codec.Event{.{
        .node_id = 5,
        .status = .alive,
        .incarnation = 0,
        .address = peerAddress(5),
    }};
    var buf: [codec.max_message_size]u8 = undefined;
    try node.handleMessage(0, peerAddress(2), buildMessage(.ping, 2, 1, 0, &newcomer, &buf));

    const learned = node.view().get(5).?;
    try testing.expectEqual(membership.NodeStatus.alive, learned.status);
    try testing.expect(std.meta.eql(peerAddress(5), learned.address));
}

test "stale events are rejected by incarnation rules" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));

    var buf: [codec.max_message_size]u8 = undefined;
    // 正在探测旧进程时，收到新进程的 alive。旧探测不能怀疑新进程。
    try node.tick(0);
    const fresh = [_]codec.Event{.{ .node_id = 2, .status = .alive, .incarnation = 2, .address = peerAddress(2) }};
    try node.handleMessage(0, peerAddress(2), buildMessage(.ping, 2, 1, 0, &fresh, &buf));
    try testing.expectEqual(@as(u32, 2), node.view().get(2).?.incarnation);

    // 旧 incarnation 的 suspect 不能生效（不变量：incarnation 单调）。
    const stale = [_]codec.Event{.{ .node_id = 2, .status = .suspect, .incarnation = 1, .address = peerAddress(2) }};
    try node.handleMessage(1, peerAddress(3), buildMessage(.ping, 3, 2, 0, &stale, &buf));
    try testing.expectEqual(membership.NodeStatus.alive, node.view().get(2).?.status);
    try testing.expectEqual(@as(u32, 2), node.view().get(2).?.incarnation);

    try node.tick(1000);
    try testing.expectEqual(membership.NodeStatus.alive, node.view().get(2).?.status);
    try testing.expectEqual(@as(u8, 1), node.health_multiplier);

    // 同 incarnation 的 suspect 可以覆盖 alive（SWIM 规则）。
    const same_inc = [_]codec.Event{.{ .node_id = 2, .status = .suspect, .incarnation = 2, .address = peerAddress(2) }};
    try node.handleMessage(1001, peerAddress(3), buildMessage(.ping, 3, 3, 0, &same_inc, &buf));
    try testing.expectEqual(membership.NodeStatus.suspect, node.view().get(2).?.status);
}

test "join and leave use authenticated lifecycle events" {
    const secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, .{
        .node_id = 1,
        .address = peerAddress(1),
        .max_nodes = 34,
        .seed = 42,
        .secret = secret,
    });
    defer node.deinit();
    try node.joinSeed(peerAddress(2));
    try testing.expectEqual(@as(usize, 1), node.pendingOutgoing().len);
    const request = codec.decodeAuthenticated(node.pendingOutgoing()[0].bytes(), secret) catch unreachable;
    try testing.expectEqual(codec.MessageType.sync, request.type);
    try testing.expect((request.flags & codec.sync_request_flag) != 0);
    node.clearOutgoing();
    // 32 peers exceed the retransmission budget for a single gossip event.
    for (2..34) |i| try node.addPeer(@intCast(i), peerAddress(@intCast(i)));
    try node.leave();
    try testing.expectEqual(32, node.pendingOutgoing().len);
    for (node.pendingOutgoing()) |*out| {
        const packet = try codec.decodeAuthenticated(out.bytes(), secret);
        const events = packet.events();
        try testing.expectEqual(1, events.len);
        try testing.expectEqual(1, events[0].node_id);
        try testing.expectEqual(membership.NodeStatus.left, events[0].status);
        try testing.expectEqual(node.incarnation, events[0].incarnation);
    }
}

test "self-claiming sender from another address is counted instead of fail-fast" {
    const secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, .{
        .node_id = 1,
        .address = peerAddress(1),
        .max_nodes = 16,
        .seed = 42,
        .secret = secret,
    });
    defer node.deinit();

    var buf: [codec.max_message_size]u8 = undefined;
    const encoded = codec.encodeAuthenticated(.ping, 1, 9, 0, &.{}, &buf, secret) catch unreachable;
    try node.handleMessage(0, peerAddress(9), encoded);
    // 物理源地址不在 HMAC 覆盖范围内，任何能重放报文的人都能伪造它，
    // 因此只丢弃并计数，绝不进入 fail-fast 状态。
    try testing.expect(node.identityConflict() == null);
    try testing.expectEqual(@as(u64, 1), node.stats.address_mismatches);
}

test "authenticated member address change records an identity conflict" {
    const secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, .{
        .node_id = 1,
        .address = peerAddress(1),
        .max_nodes = 16,
        .seed = 42,
        .secret = secret,
    });
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));

    const events = [_]codec.Event{.{
        .node_id = 2,
        .status = .alive,
        .incarnation = 1,
        .address = peerAddress(9),
    }};
    var buf: [codec.max_message_size]u8 = undefined;
    const encoded = codec.encodeAuthenticated(.ping, 3, 10, 0, &events, &buf, secret) catch unreachable;
    try node.handleMessage(0, peerAddress(3), encoded);
    const conflict = node.identityConflict().?;
    try testing.expectEqual(@as(NodeId, 2), conflict.node_id);
    try testing.expect(std.meta.eql(peerAddress(2), conflict.expected_address));
    try testing.expect(std.meta.eql(peerAddress(9), conflict.observed_address));
    try testing.expect(std.meta.eql(peerAddress(2), node.view().lookup(2).?.address));
}

test "known peer sending from another address is counted instead of fail-fast" {
    const secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, .{
        .node_id = 1,
        .address = peerAddress(1),
        .max_nodes = 16,
        .seed = 42,
        .secret = secret,
    });
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));

    var buf: [codec.max_message_size]u8 = undefined;
    const encoded = codec.encodeAuthenticated(.ping, 2, 11, 0, &.{}, &buf, secret) catch unreachable;
    try node.handleMessage(0, peerAddress(9), encoded);
    // 报文被丢弃并计数，但不触发 fail-fast，也不修改成员视图。
    try testing.expect(node.identityConflict() == null);
    try testing.expectEqual(@as(u64, 1), node.stats.address_mismatches);
    try testing.expect(std.meta.eql(peerAddress(2), node.view().lookup(2).?.address));
}

test "relayed ack source address does not create identity conflict" {
    const secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, .{
        .node_id = 1,
        .address = peerAddress(1),
        .max_nodes = 16,
        .seed = 42,
        .secret = secret,
    });
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));
    try node.addPeer(3, peerAddress(3));

    var buf: [codec.max_message_size]u8 = undefined;
    const encoded = codec.encodeAuthenticated(.ack, 2, 11, 0, &.{}, &buf, secret) catch unreachable;
    try node.handleMessage(0, peerAddress(3), encoded);
    try testing.expect(node.identityConflict() == null);
}

test "authenticated replay is rejected after the first delivery" {
    const secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, .{
        .node_id = 1,
        .address = peerAddress(1),
        .max_nodes = 16,
        .seed = 42,
        .secret = secret,
    });
    defer node.deinit();
    var buf: [codec.max_message_size]u8 = undefined;
    const encoded = codec.encodeAuthenticated(.ping, 2, 9, 0, &.{}, &buf, secret) catch unreachable;
    try node.handleMessage(0, peerAddress(2), encoded);
    node.clearOutgoing();
    try node.handleMessage(1, peerAddress(2), encoded);
    try testing.expectEqual(@as(u64, 1), node.stats.auth_failures);
    try testing.expectEqual(@as(usize, 0), node.pendingOutgoing().len);
}

test "authenticated neighbors keep independent bounded histories and allow reordered probes" {
    var config = testConfig(1);
    config.secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, config);
    defer node.deinit();
    try testing.expectEqual(config.max_nodes, node.replay_windows.len);
    for (node.replay_windows) |window| try testing.expect(window.tags == null);

    var packet: [codec.max_message_size]u8 = undefined;
    const first = try codec.encodeAuthenticated(.ping, 2, 9, 0, &.{}, &packet, config.secret);
    try node.handleMessage(0, peerAddress(2), first);
    node.clearOutgoing();

    var other: [codec.max_message_size]u8 = undefined;
    for (1..150) |seq| {
        const ping = try codec.encodeAuthenticated(.ping, 3, @intCast(seq), 0, &.{}, &other, config.secret);
        try node.handleMessage(seq, peerAddress(3), ping);
        try testing.expectEqual(1, node.pendingOutgoing().len);
        node.clearOutgoing();
    }
    try testing.expectEqual(128, node.replay_windows[3].len);
    try testing.expectEqual(1, node.replay_windows[2].len);
    try testing.expect(node.replay_windows[4].tags == null);
    try node.handleMessage(150, peerAddress(2), first);
    try testing.expectEqual(0, node.pendingOutgoing().len);

    // A different packet may use the same sequence (ACKs echo the probe ID).
    const ack = try codec.encodeAuthenticated(.ack, 2, 9, 0, &.{}, &other, config.secret);
    try node.handleMessage(151, peerAddress(3), ack);
    const late = try codec.encodeAuthenticated(.ping, 2, 8, 0, &.{}, &other, config.secret);
    try node.handleMessage(152, peerAddress(2), late);
    try testing.expectEqual(1, node.pendingOutgoing().len);
    try testing.expectEqual(3, node.replay_windows[2].len);
    try testing.expectEqual(1, node.stats.auth_failures);
}

test "a restarted peer can join the same seed and request a fresh sync" {
    var seed_config = testConfig(1);
    seed_config.secret = "0123456789abcdef";
    var seed = try Swim.init(testing.allocator, seed_config);
    defer seed.deinit();
    var config = testConfig(2);
    config.secret = seed_config.secret;
    var previous: u32 = 0;
    for ([_]u64{ 42, 71, 11, 23 }, 0..) |startup_seed, now| {
        config.seed = startup_seed;
        var joining = try Swim.init(testing.allocator, config);
        defer joining.deinit();
        try joining.joinSeed(seed_config.address);
        const request = joining.pendingOutgoing()[0].bytes();
        try seed.handleMessage(now, config.address, request);
        try testing.expectEqual(1, seed.pendingOutgoing().len);
        try joining.handleMessage(now, seed_config.address, seed.pendingOutgoing()[0].bytes());
        try testing.expectEqual(1, joining.stats.sync_chunks_received);
        // A returning process must differ from a routine suspicion refutation (+1).
        try testing.expect(joining.incarnation > previous + 1);
        previous = joining.incarnation;
        seed.clearOutgoing();
        joining.clearOutgoing();
        try joining.joinSeed(seed_config.address);
        try seed.handleMessage(now, config.address, joining.pendingOutgoing()[0].bytes());
        try testing.expectEqual(previous, seed.view().get(2).?.incarnation);
        seed.clearOutgoing();
    }
    try testing.expectEqual(0, seed.stats.auth_failures);
    seed.seq_counter = std.math.maxInt(u32);
    try seed.joinSeed(config.address);
    try testing.expectEqual(1, (try codec.decodeAuthenticated(seed.pendingOutgoing()[0].bytes(), config.secret)).seq);
}

test "sender windows validate the configured range and retry a failed first allocation" {
    var config = testConfig(1);
    config.secret = "0123456789abcdef";
    var node = try Swim.init(testing.allocator, config);
    defer node.deinit();
    var buf: [codec.max_message_size]u8 = undefined;
    const outside = try codec.encodeAuthenticated(.ping, config.max_nodes, 1, 0, &.{}, &buf, config.secret);
    try node.handleMessage(0, peerAddress(config.max_nodes), outside);
    try testing.expectEqual(1, node.stats.decode_failures);
    const ping = try codec.encodeAuthenticated(.ping, 2, 1, 0, &.{}, &buf, config.secret);
    {
        node.allocator = testing.failing_allocator;
        defer node.allocator = testing.allocator;
        try testing.expectError(error.OutOfMemory, node.handleMessage(1, peerAddress(2), ping));
    }
    try testing.expect(node.replay_windows[2].tags == null);
    try node.handleMessage(2, peerAddress(2), ping);
    try testing.expectEqual(1, node.pendingOutgoing().len);
}

test "malformed inbound bytes are counted and dropped" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    try testing.expectEqual(0, node.replay_windows.len);

    try node.handleMessage(0, peerAddress(2), "not a swim message");
    try testing.expectEqual(@as(u64, 1), node.stats.decode_failures);
    try testing.expectEqual(@as(usize, 0), node.pendingOutgoing().len);
}

test "Lifeguard health, buddy notification, and confirmation tracking" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));

    try node.tick(0);
    node.clearOutgoing();
    try node.tick(1000);
    try testing.expectEqual(membership.NodeStatus.suspect, node.view().get(2).?.status);
    try testing.expectEqual(@as(u8, 2), node.health_multiplier);
    try testing.expectEqual(@as(u64, 1), node.stats.buddy_notifications);

    var buf: [codec.max_message_size]u8 = undefined;
    const suspect = [_]codec.Event{.{
        .node_id = 2,
        .status = .suspect,
        .incarnation = 0,
        .address = peerAddress(2),
    }};
    try node.handleMessage(1001, peerAddress(3), buildMessage(.ping, 3, 1, 0, &suspect, &buf));
    try testing.expect(node.suspicions[2].?.confirmations >= 2);
    try testing.expect(node.suspicions[2].?.deadline <= 1001 + node.suspicionTimeout());
}

test "anti entropy sync rebuilds a missing member view" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    var peer = try Swim.init(testing.allocator, testConfig(2));
    defer peer.deinit();
    try node.addPeer(2, peerAddress(2));
    try peer.addPeer(1, peerAddress(1));
    try peer.addPeer(3, peerAddress(3));

    var request_buf: [codec.max_message_size]u8 = undefined;
    const request = codec.encodeWithFlags(.sync, 1, 0, 1, &.{}, &request_buf, codec.sync_request_flag) catch unreachable;
    try peer.handleMessage(30_000, peerAddress(1), request);
    const response = peer.pendingOutgoing()[0];
    const response_message = codec.decode(response.bytes()) catch unreachable;
    try testing.expectEqual(codec.MessageType.sync, response_message.type);
    try testing.expect(response_message.events().len > 0);

    node.sync = .{ .peer = 2, .deadline = 31_000 };
    try node.handleMessage(30_001, peerAddress(2), response.bytes());
    try testing.expect(node.view().get(3) != null);
    try testing.expectEqual(@as(u64, 1), node.stats.sync_chunks_received);
}

test "suspicion evidence is scoped to a single incarnation" {
    var node = try Swim.init(testing.allocator, testConfig(1));
    defer node.deinit();
    try node.addPeer(2, peerAddress(2));
    var buf: [codec.max_message_size]u8 = undefined;
    var event = codec.Event{ .node_id = 2, .status = .suspect, .incarnation = 0, .address = peerAddress(2) };
    try node.handleMessage(0, peerAddress(3), buildMessage(.ack, 3, 1, 0, &.{event}, &buf));
    try node.handleMessage(5, peerAddress(4), buildMessage(.ack, 4, 2, 0, &.{event}, &buf));
    try testing.expectEqual(2, node.suspicions[2].?.confirmations);
    const old_deadline = node.suspicions[2].?.deadline;
    event.incarnation = 1;
    try node.handleMessage(10, peerAddress(5), buildMessage(.ack, 5, 3, 0, &.{event}, &buf));
    try testing.expectEqual(1, node.suspicions[2].?.confirmations);
    try testing.expect(node.suspicions[2].?.deadline > old_deadline);
    try node.tick(old_deadline);
    try testing.expectEqual(membership.NodeStatus.suspect, node.view().get(2).?.status);
}

test "join walks every page of a sparse membership table with no lost nodes" {
    var cfg = testConfig(1);
    cfg.max_nodes = 128;
    var node = try Swim.init(testing.allocator, cfg);
    defer node.deinit();
    cfg.node_id = 2;
    cfg.address = peerAddress(2);
    var peer = try Swim.init(testing.allocator, cfg);
    defer peer.deinit();
    for (3..41) |i| {
        const id: NodeId = @intCast(i * 3);
        try peer.addPeer(id, peerAddress(id));
    }

    try node.joinSeed(peerAddress(2));
    for (0..3) |tick| {
        try testing.expectEqual(1, node.pendingOutgoing().len);
        try peer.handleMessage(tick, peerAddress(1), node.pendingOutgoing()[0].bytes());
        node.clearOutgoing();
        try testing.expectEqual(1, peer.pendingOutgoing().len);
        try node.handleMessage(tick, peerAddress(2), peer.pendingOutgoing()[0].bytes());
        peer.clearOutgoing();
    }
    try testing.expect(node.sync == null);
    try testing.expectEqual(0, node.pendingOutgoing().len);
    try testing.expectEqual(3, node.stats.sync_chunks_received);
    const members = try node.view().snapshot(testing.allocator);
    defer testing.allocator.free(members);
    try testing.expectEqual(39, members.len);
    try testing.expect(node.view().get(2) != null);
    for (3..41) |i| try testing.expect(node.view().get(@intCast(i * 3)) != null);
}
