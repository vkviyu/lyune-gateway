const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const quic = @import("../../quic/mod.zig");
const BackendTransport = backend.BackendTransport;
const TransportRegistry = backend.TransportRegistry;
const RouteId = backend.RouteId;
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const dispatch = @import("../ingress/dispatch.zig");
const egress = @import("../egress.zig");
const codec = protocol.codec;

const fixture = @import("fixture.zig");
const StreamRecorder = fixture.StreamRecorder;
const testWorker = fixture.testWorker;
const testCoordinator = fixture.testCoordinator;
const testCoordinatorWithWorkers = fixture.testCoordinatorWithWorkers;
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;
const test_scope = fixture.test_scope;
const testDetachedContext = fixture.testDetachedContext;

/// 造一条"从集群监听器进来"的连接上下文。
///
/// 生产路径上 `peer_node` 只由 `addPeerNode` 置位，而那只发生在集群监听器的新连接
/// 回调里；这里直接置位是为了在不起两个真实监听端口的情况下测分派语义。
fn testPeerContext(allocator: std.mem.Allocator, handle: usize) ConnectionContext {
    var ctx = testDetachedContext(allocator, handle, test_realm);
    ctx.peer_node = true;
    return ctx;
}

/// 拼一条对等节点会发的 `.peer` 帧：realm 放在 OPEN 的保留两字节里。
fn testPeerLinkFrame(
    frame_buf: []u8,
    body_buf: []u8,
    realm: u16,
    targets: []const u64,
    payload: []const u8,
    flags: protocol.frame.Flags,
) ![]const u8 {
    const list_len = try protocol.body.TargetList.encode(body_buf, targets);
    @memcpy(body_buf[list_len..][0..payload.len], payload);

    var encoder = codec.FrameEncoder.init(frame_buf);
    const route = RouteId.init(@intCast(realm >> 8), @intCast(realm & 0xFF));
    return encoder.encodeOpen(.peer, route, .none, flags, body_buf[0 .. list_len + payload.len]);
}

// 对等节点连接的权限与客户端正好相反：它能投递，但不能请求。
//
// 这条用例锁住的是那个反转本身——一旦有人为了省事把 peer_node 的分派并回客户端
// 那条路径，`.service` 就会被放行，等于任何一个节点都能借链路调别人的后端。
test "a peer node may deliver but may not request" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var recorder = StreamRecorder{};
    var registry = TransportRegistry.init(allocator);
    try registry.register(.direct, test_scope, BackendTransport.init(StreamRecorder, &recorder));

    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();

    var ctx = testPeerContext(allocator, 0x1000);
    defer ctx.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;

    // `.peer` 投递被接纳（目标不在线，所以只是查表落空，不写任何流）。
    const delivery = try testPeerLinkFrame(&frame_buf, &body_buf, test_realm, &[_]u64{77}, "hello", protocol.frame.Flags.last());
    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(delivery)),
    );
    // 没有登记交换：这一帧处理完这条流就结束了，留条目只会占额度。
    try std.testing.expectEqual(@as(usize, 0), ctx.inboundExchangeCount());

    // `.service` 越权：对等节点有自己的后端，借这条链路调别人的等于绕过路由与配额。
    var encoder = codec.FrameEncoder.init(&frame_buf);
    const request = try encoder.encodeOpen(.service, test_route, .required, protocol.frame.Flags.last(), "nope");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.close_connection,
        dispatch.dispatchFrame(&worker, &ctx, 8, try codec.parseExactFrame(request)),
    );
    // 一个后端流都不该被开出去。
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);

    // `.gateway` 同样越权：kick / 组成员变更的权威在后端，不在别的网关节点。
    const command = try encoder.encodeKickOff("nope");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.close_connection,
        dispatch.dispatchFrame(&worker, &ctx, 12, try codec.parseExactFrame(command)),
    );
}

// 对等节点的 realm 取自帧头那两个保留字节，而不是连接的 SNI。
//
// 这条锁住的是隔离边界：realm 8 的投递不能落到 realm 7 的连接上，即使两者的
// dest_id 是同一个数值。
test "a peer delivery is scoped by the realm in its frame header" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var registry = TransportRegistry.init(allocator);
    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();
    _ = &registry;

    // 一条 realm 7 的连接绑定 dest_id 42。本用例不解引用这个句柄——投递会在
    // realm 不匹配时就查不到链，根本走不到 streamWrite。
    const victim_ctx = try worker.conn_manager.addSession(quic.session.init(@ptrFromInt(0x2000)), 7);
    worker.conn_manager.bindDest(victim_ctx.session_handle, 42);
    try std.testing.expectEqual(@as(usize, 1), worker.conn_manager.destCount(7, 42));

    var ctx = testPeerContext(allocator, 0x1000);
    defer ctx.deinit();

    // 对等节点声称这是 realm 8 的投递，目标同样是 42。
    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const delivery = try testPeerLinkFrame(&frame_buf, &body_buf, 8, &[_]u64{42}, "hello", protocol.frame.Flags.last());
    const parsed = try codec.parseExactFrame(delivery);
    try std.testing.expectEqual(@as(u16, 8), parsed.header.realmHint().?);
    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, 4, parsed),
    );

    // realm 7 那条连接毫发无损：realm 8 的链上一个成员都没有。
    try std.testing.expectEqual(@as(usize, 0), worker.conn_manager.destCount(8, 42));
    try std.testing.expectEqual(@as(usize, 1), worker.conn_manager.destCount(7, 42));
}

// 跨节点一跳 + 节点内一跳，总跳数被结构性地限死在 2。
test "a peer delivery may take one intra-node hop but never leaves the node again" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinatorWithWorkers(allocator, 2);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var registry = TransportRegistry.init(allocator);
    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();
    _ = &registry;

    // 挑一个 home 在 Worker 1 的 dest_id，并让选址视图里有第二个节点——
    // 若 local_only 没生效，这一帧就会被同时发给那个节点。
    var elsewhere: u64 = 1;
    while (worker.placement.view.isHome(test_realm, elsewhere)) : (elsewhere += 1) {}
    worker.placement.current[0] = 1;
    worker.placement.current[1] = 2;
    worker.placement.view.nodes = worker.placement.current[0..2];

    var ctx = testPeerContext(allocator, 0x1000);
    defer ctx.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const delivery = try testPeerLinkFrame(&frame_buf, &body_buf, test_realm, &[_]u64{elsewhere}, "hello", protocol.frame.Flags.last());
    _ = dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(delivery));

    // 节点内那一跳发生了。
    const handed = coordinator.messageRouter().pop(1);
    try std.testing.expect(handed != null);
    try std.testing.expectEqual(test_realm, handed.?.realm);

    // 而它再被消费时不会又转投一次——`deliverHandoff` 只做本地投递。
    egress.deliverHandoff(&worker, handed.?.realm, handed.?.session, handed.?.bytes());
    try std.testing.expect(coordinator.messageRouter().pop(0) == null);
    try std.testing.expect(coordinator.messageRouter().pop(1) == null);
}

// 对等节点也能开流式会话：那条链路流就是会话身份（设计文档 §5.3）。
//
// 这条锁住的是"会话号走信封、不走帧"这件事：节点内转投的每一帧都带着同一个会话号，
// 而帧本身一个字节都没为它腾过位置。让目标 Worker 从帧里读会话号就等于把网关内部的
// 记账暴露成协议字段，而后端可以伪造它——伪造一个别人的会话号就能把自己的字节插进
// 别人的流。
test "a peer node streaming session carries its id in the envelope, not the frame" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinatorWithWorkers(allocator, 2);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var registry = TransportRegistry.init(allocator);
    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();
    _ = &registry;

    // 挑一个 home 在另一个 Worker 上的 dest_id，这样节点内那一跳一定发生。
    var elsewhere: u64 = 1;
    while (worker.placement.view.isHome(test_realm, elsewhere)) : (elsewhere += 1) {}

    var ctx = testPeerContext(allocator, 0x1100);
    defer ctx.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    // OPEN 不带 eof = 流式投递。以前这是协议违规，现在它开一个会话。
    const head = try testPeerLinkFrame(&frame_buf, &body_buf, test_realm, &[_]u64{elsewhere}, "head", .{});
    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(head)),
    );

    try std.testing.expectEqual(@as(usize, 1), worker.egress.sessions.liveCount());
    const session_id = ctx.inboundExchange(4).?.push_session;
    try std.testing.expect(session_id != 0);

    const first = coordinator.messageRouter().pop(1).?;
    try std.testing.expectEqual(session_id, first.session);

    // 续传帧沿同一个会话走。DATA 帧只有 4 字节头，里面装不下也不需要装会话号。
    var data_buf: [64]u8 = undefined;
    var data_encoder = codec.FrameEncoder.init(&data_buf);
    const tail = try data_encoder.encodeData(protocol.frame.Flags.last(), "tail");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(tail)),
    );

    const second = coordinator.messageRouter().pop(1).?;
    try std.testing.expectEqual(session_id, second.session);

    // eof 收掉会话；条目留着当"这条流用过了"的凭据，会话号清零，免得收尾路径
    // 再去作废一个已经正常结束的会话。
    try std.testing.expectEqual(@as(usize, 0), worker.egress.sessions.liveCount());
    try std.testing.expectEqual(@as(u64, 0), ctx.inboundExchange(4).?.push_session);
    try std.testing.expect(ctx.inboundExchange(4).?.input_complete);
}
