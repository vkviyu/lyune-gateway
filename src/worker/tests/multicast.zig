const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const quic = @import("../../quic/mod.zig");
const BackendTransport = backend.BackendTransport;
const TransportRegistry = backend.TransportRegistry;
const egress = @import("../egress.zig");
const codec = protocol.codec;

const fixture = @import("fixture.zig");
const StreamRecorder = fixture.StreamRecorder;
const testWorker = fixture.testWorker;
const testCoordinator = fixture.testCoordinator;
const testCoordinatorWithWorkers = fixture.testCoordinatorWithWorkers;
const test_realm = fixture.test_realm;
const test_scope = fixture.test_scope;
const testPushFrame = fixture.testPushFrame;
const testPushEvent = fixture.testPushEvent;
const testStreamEvent = fixture.testStreamEvent;

/// 拼一个 `.multicast` 推送帧：目标列表的条目是组标识。
fn testMulticastFrame(
    frame_buf: []u8,
    body_buf: []u8,
    groups: []const u64,
    payload: []const u8,
    flags: protocol.frame.Flags,
) ![]const u8 {
    const list_len = try protocol.body.TargetList.encode(body_buf, groups);
    @memcpy(body_buf[list_len..][0..payload.len], payload);

    var encoder = codec.FrameEncoder.init(frame_buf);
    return encoder.encodeOpen(.multicast, .{}, .none, flags, body_buf[0 .. list_len + payload.len]);
}

/// 拼一个后端 → 网关的组成员变更帧。
fn testGroupFrame(
    frame_buf: []u8,
    body_buf: []u8,
    ctrl: protocol.frame.ControlType,
    group_id: u64,
    members: []const u128,
) ![]const u8 {
    const body_len = try protocol.body.GroupBinding.encode(body_buf, group_id, members);
    var header = protocol.frame.FrameHeader.initControl(ctrl, @intCast(body_len));

    const header_size = protocol.frame.OPEN_HEADER_SIZE;
    _ = try header.encode(frame_buf[0..header_size]);
    @memcpy(frame_buf[header_size..][0..body_len], body_buf[0..body_len]);
    return frame_buf[0 .. header_size + body_len];
}

// 组播的成员权威在后端：join 只能由后端 → 网关的控制交换驱动，网关自己没有判据。
test "a backend can put a connection into a multicast group" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));
    const transport = BackendTransport.init(StreamRecorder, &recorder);

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();

    const member_ctx = try worker.conn_manager.addSession(quic.session.init(@ptrFromInt(0x1000)), test_realm);
    const token = worker.conn_manager.tokenFor(member_ctx.session_handle).?;

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const join = try testGroupFrame(&frame_buf, &body_buf, .join_group, 777, &[_]u128{token.encode()});
    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x31, join));
    try std.testing.expectEqual(@as(usize, 1), worker.conn_manager.groupCount(test_realm, 777));

    const leave = try testGroupFrame(&frame_buf, &body_buf, .leave_group, 777, &[_]u128{token.encode()});
    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x35, leave));
    try std.testing.expectEqual(@as(usize, 0), worker.conn_manager.groupCount(test_realm, 777));
}

// 与 kick 同源的授权洞：realm A 的后端不能把 realm B 的连接塞进自己的组，
// 否则它就能收走那个组的全部广播。
test "a cross-realm group join is refused" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));
    const transport = BackendTransport.init(StreamRecorder, &recorder);

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();

    const victim_realm: foundation.realm.RealmId = 7;
    const victim_ctx = try worker.conn_manager.addSession(quic.session.init(@ptrFromInt(0x1000)), victim_realm);
    const token = worker.conn_manager.tokenFor(victim_ctx.session_handle).?;

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const join = try testGroupFrame(&frame_buf, &body_buf, .join_group, 777, &[_]u128{token.encode()});
    // 从 realm 0（test_realm）的后端发来，目标在 realm 7。
    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x39, join));

    try std.testing.expectEqual(@as(usize, 0), worker.conn_manager.groupCount(test_realm, 777));
    try std.testing.expectEqual(@as(usize, 0), worker.conn_manager.groupCount(victim_realm, 777));
}

// 组播的投递回报只能表达"本位置一个成员都没有"——别的位置有没有成员，发起方无从得知。
// 这正是组播省下 O(成员数) 的代价。
test "a multicast push to an empty group reports the group back" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));
    const transport = BackendTransport.init(StreamRecorder, &recorder);

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const push = try testMulticastFrame(
        &frame_buf,
        &body_buf,
        &[_]u64{ 500, 600 },
        "state",
        .{ .eof = true, .report = true },
    );

    const backend_stream: u64 = 0x41;
    egress.handlePush(&worker, transport, test_realm, testPushEvent(backend_stream, push));

    const report = try codec.parseExactFrame(recorder.lastWrite());
    const missed = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 2), missed.count);
    try std.testing.expectEqual(@as(u64, 500), missed.get(0));
    try std.testing.expectEqual(@as(u64, 600), missed.get(1));
}

// 流式组播走的是与 `.peer` 完全同一条会话路径：组播只是"目标条目是组标识而不是
// dest_id"，冻结成员集合、按会话续传这两件事一模一样（§5.3）。
//
// 这里钉住"共用一条路径"这件事本身：组播的 OPEN 不带 eof 时也要建会话，而不是
// 走回一次性扇出。
test "a streaming multicast push opens a session on the same path as .peer" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));
    const transport = BackendTransport.init(StreamRecorder, &recorder);

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const head = try testMulticastFrame(&frame_buf, &body_buf, &[_]u64{500}, "state", .{ .report = true });

    const backend_stream: u64 = 0x45;
    egress.handlePush(&worker, transport, test_realm, testStreamEvent(backend_stream, head));

    try std.testing.expectEqual(@as(usize, 1), worker.egress.sessions.liveCount());

    // 组 500 在本位置一个成员都没有，所以它被回报为不可达——语义与一次性组播相同：
    // 回报只能说"本位置没有成员"，别的位置有没有，发起方无从得知。
    try std.testing.expectEqual(@as(usize, 1), recorder.appended);
    const report = try codec.parseExactFrame(recorder.lastWrite());
    const missed = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 1), missed.count);
    try std.testing.expectEqual(@as(u64, 500), missed.get(0));

    var data_buf: [64]u8 = undefined;
    var data_encoder = codec.FrameEncoder.init(&data_buf);
    const tail = try data_encoder.encodeData(protocol.frame.Flags.last(), "tail");
    egress.handlePush(&worker, transport, test_realm, testStreamEvent(backend_stream, tail));
    try std.testing.expectEqual(@as(usize, 0), worker.egress.sessions.liveCount());
}

// 跨 Worker 投递通路的回归：目标的 home 不是本 Worker 时，帧必须被交接出去，
// 并且回报要按"已受理"结算——而不是当成不可达让后端白转一次离线存储。
test "a push whose home is another worker is handed off, not reported unreachable" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinatorWithWorkers(allocator, 2);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));
    const transport = BackendTransport.init(StreamRecorder, &recorder);

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();
    try std.testing.expectEqual(foundation.placement.Strategy.affinity, worker.placement.view.strategy);

    // 找一个 home 落在 Worker 1 的 dest_id：选址是纯函数，所以这里能直接算。
    var elsewhere: u64 = 1;
    while (worker.placement.view.isHome(test_realm, elsewhere)) : (elsewhere += 1) {}

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const push = try testPushFrame(
        &frame_buf,
        &body_buf,
        &[_]u64{elsewhere},
        "hello",
        .{ .eof = true, .report = true },
    );

    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x51, push));

    // 帧进了 Worker 1 的应用消息队列，而不是被丢弃。
    const handed = coordinator.messageRouter().pop(1);
    try std.testing.expect(handed != null);
    try std.testing.expectEqual(test_realm, handed.?.realm);
    try std.testing.expectEqualSlices(u8, push, handed.?.bytes());

    // 回报里不该有它：已被 Worker 1 受理。
    const report = try codec.parseExactFrame(recorder.lastWrite());
    const missed = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 0), missed.count);
}

// 节点级 HRW 不能作为节点内连接目录。尤其是 WSS：TCP reuseport 在认证前已经决定
// 连接属于哪个 Worker，而认证后才知道 dest_id，也不能迁移已经建立的 TLS 状态。
// 因此即使 HRW 恰好说目标 home 是发起 Worker，也必须让其他 Worker 查自己的索引。
test "a peer push probes every local worker even when affinity home is this worker" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinatorWithWorkers(allocator, 2);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));
    const transport = BackendTransport.init(StreamRecorder, &recorder);

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();

    var local_home: u64 = 1;
    while (!worker.placement.view.isHome(test_realm, local_home)) : (local_home += 1) {}

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const push = try testPushFrame(
        &frame_buf,
        &body_buf,
        &[_]u64{local_home},
        "hello",
        .{ .eof = true, .report = true },
    );

    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x52, push));

    // 旧实现会因 `isHome == true` 只查 Worker 0，从而漏掉实际由 reuseport 放在
    // Worker 1 的 WSS/QUIC 连接。现在每个其他 Worker 都恰好收到一次交接。
    const handed = coordinator.messageRouter().pop(1);
    try std.testing.expect(handed != null);
    try std.testing.expectEqual(test_realm, handed.?.realm);
    try std.testing.expectEqualSlices(u8, push, handed.?.bytes());
    try std.testing.expect(coordinator.messageRouter().pop(1) == null);

    const report = try codec.parseExactFrame(recorder.lastWrite());
    const missed = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 0), missed.count);
}

// 转投过来的消息必须只做本地投递，绝不再转投——这是防环的全部机制。
test "a handed-off message is delivered locally and never re-routed" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinatorWithWorkers(allocator, 2);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();

    // 这个 dest_id 的 home 是另一个 Worker，本 Worker 上也没有它的连接。
    var elsewhere: u64 = 1;
    while (worker.placement.view.isHome(test_realm, elsewhere)) : (elsewhere += 1) {}

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const push = try testPushFrame(&frame_buf, &body_buf, &[_]u64{elsewhere}, "hello", .{ .eof = true, .report = true });

    egress.deliverHandoff(&worker, test_realm, 0, push);

    // 既没有再转投给任何 Worker（包括自己），也没有在后端流上回写任何东西
    // ——那条流属于发起方 Worker，本 Worker 没有它的句柄。
    try std.testing.expect(coordinator.messageRouter().pop(0) == null);
    try std.testing.expect(coordinator.messageRouter().pop(1) == null);
    try std.testing.expectEqual(@as(usize, 0), recorder.appended);
}
