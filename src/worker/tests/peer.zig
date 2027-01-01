const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const quic = @import("../../quic/mod.zig");
const RouteId = backend.RouteId;
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const dispatch = @import("../ingress/dispatch.zig");
const egress = @import("../egress.zig");
const codec = protocol.codec;

const fixture = @import("fixture.zig");
const StreamRecorder = fixture.StreamRecorder;
const testWorker = fixture.testWorker;
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;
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
    const route = RouteId.init(@intCast(realm >> 8), @intCast(realm & 0xFF));
    return fixture.targetFrame(frame_buf, body_buf, .peer, route, targets, payload, flags);
}

// 对等节点连接的权限与客户端正好相反：它能投递，但不能请求。
//
// 这条用例锁住的是那个反转本身——一旦有人为了省事把 peer_node 的分派并回客户端
// 那条路径，`.service` 就会被放行，等于任何一个节点都能借链路调别人的后端。
test "a peer node may deliver but may not request" {
    const allocator = std.testing.allocator;

    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    var ctx = testPeerContext(allocator, 0x1000);
    defer ctx.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;

    // `.peer` 投递被接纳（目标不在线，所以只是查表落空，不写任何流）。
    const delivery = try testPeerLinkFrame(&frame_buf, &body_buf, test_realm, &[_]u64{77}, "hello", protocol.frame.Flags.last());
    try std.testing.expectEqual(
        dispatch.FrameOutcome.stop_stream,
        dispatch.dispatchFrame(&f.worker, &ctx, 4, try codec.parseExactFrame(delivery), true),
    );
    // 没有登记交换：这一帧处理完这条流就结束了，留条目只会占额度。
    try std.testing.expectEqual(@as(usize, 0), ctx.inboundExchangeCount());

    // `.service` 越权：对等节点有自己的后端，借这条链路调别人的等于绕过路由与配额。
    var encoder = codec.FrameEncoder.init(&frame_buf);
    const request = try encoder.encodeOpen(.service, test_route, .required, protocol.frame.Flags.last(), "nope");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.close_connection,
        dispatch.dispatchFrame(&f.worker, &ctx, 8, try codec.parseExactFrame(request), true),
    );
    // 一个后端流都不该被开出去。
    try std.testing.expectEqual(@as(usize, 0), f.recorder.opened);

    // `.gateway` 同样越权：kick / 组成员变更的权威在后端，不在别的网关节点。
    const command = try encoder.encodeControlFrame(.kick_off, "nope");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.close_connection,
        dispatch.dispatchFrame(&f.worker, &ctx, 12, try codec.parseExactFrame(command), true),
    );
}

// 对等节点的 realm 取自帧头那两个保留字节，而不是连接的 SNI。
//
// 这条锁住的是隔离边界：realm 8 的投递不能落到 realm 7 的连接上，即使两者的
// dest_id 是同一个数值。
test "a peer delivery is scoped by the realm in its frame header" {
    const allocator = std.testing.allocator;

    var f = fixture.DeliveryFixture{};
    try f.initLocal(1);
    defer f.deinit();

    // 一条 realm 7 的连接绑定 dest_id 42。本用例不解引用这个句柄——投递会在
    // realm 不匹配时就查不到链，根本走不到 streamWrite。
    const victim_ctx = try f.worker.conn_manager.addSession(quic.session.init(@ptrFromInt(0x2000)), 7);
    f.worker.conn_manager.bindDest(victim_ctx.session_handle, 42);
    try std.testing.expectEqual(@as(usize, 1), f.worker.conn_manager.destConnections(7, 42).count());

    var ctx = testPeerContext(allocator, 0x1000);
    defer ctx.deinit();

    // 对等节点声称这是 realm 8 的投递，目标同样是 42。
    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const delivery = try testPeerLinkFrame(&frame_buf, &body_buf, 8, &[_]u64{42}, "hello", protocol.frame.Flags.last());
    const parsed = try codec.parseExactFrame(delivery);
    try std.testing.expectEqual(@as(u16, 8), parsed.header.realmHint().?);
    try std.testing.expectEqual(
        dispatch.FrameOutcome.stop_stream,
        dispatch.dispatchFrame(&f.worker, &ctx, 4, parsed, true),
    );

    // realm 7 那条连接毫发无损：realm 8 的链上一个成员都没有。
    try std.testing.expectEqual(@as(usize, 0), f.worker.conn_manager.destConnections(8, 42).count());
    try std.testing.expectEqual(@as(usize, 1), f.worker.conn_manager.destConnections(7, 42).count());
}

// 跨节点一跳 + 节点内一跳，总跳数被结构性地限死在 2。
test "a peer delivery may take one intra-node hop but never leaves the node again" {
    const allocator = std.testing.allocator;

    var f = fixture.DeliveryFixture{};
    try f.initLocal(2);
    defer f.deinit();

    // 挑一个 home 在 Worker 1 的 dest_id，并让选址视图里有第二个节点——
    // 若 local_only 没生效，这一帧就会被同时发给那个节点。
    const elsewhere = try fixture.destinationForWorker(f.worker.placement.view, 1);
    f.worker.placement.current[0] = 1;
    f.worker.placement.current[1] = 2;
    f.worker.placement.view.nodes = f.worker.placement.current[0..2];

    var ctx = testPeerContext(allocator, 0x1000);
    defer ctx.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const delivery = try testPeerLinkFrame(&frame_buf, &body_buf, test_realm, &[_]u64{elsewhere}, "hello", protocol.frame.Flags.last());
    const parsed = try codec.parseExactFrame(delivery);
    // 即使有重复通知，也只允许交接一次。
    for (0..2) |_| {
        try std.testing.expectEqual(dispatch.FrameOutcome.stop_stream, dispatch.dispatchFrame(&f.worker, &ctx, 4, parsed, true));
    }

    // 节点内那一跳发生了。
    const handed = f.coordinator.messageRouter().pop(1);
    try std.testing.expect(handed != null);
    try std.testing.expectEqual(test_realm, handed.?.realm);

    // 而它再被消费时不会又转投一次——`deliverHandoff` 只做本地投递。
    egress.deliverHandoff(&f.worker, handed.?.realm, handed.?.session, handed.?.payload);
    try std.testing.expect(f.coordinator.messageRouter().pop(0) == null);
    try std.testing.expect(f.coordinator.messageRouter().pop(1) == null);
}

test "a completed peer delivery ignores another OPEN and closes its reply on a separate FIN or RESET" {
    const exchange = @import("exchange.zig");
    var f = exchange.Fixture{};
    try f.init();
    defer f.deinit();
    f.worker.conn_manager.removeSession(f.session);
    f.session = (try f.worker.conn_manager.addPeerNode(f.client.session())).session_handle;
    var sink = exchange.Trace{};
    const receiver = try f.handler.accept(sink.session(), null);
    f.worker.conn_manager.bindDest(receiver, 42);

    var frame_buf: [128]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    const delivery = try testPeerLinkFrame(&frame_buf, &body_buf, test_realm, &.{42}, "hello", .last());
    f.handler.streamData(f.session, 4, delivery, false);
    try sink.expect(.write, 1, delivery, true);
    try f.client.quiet();
    f.handler.streamData(f.session, 4, delivery, true);
    try sink.quiet();
    try f.client.expect(.write, 4, &.{}, true);
    f.handler.control(f.session, 4, .reset);
    try f.client.quiet();

    f.handler.streamData(f.session, 8, delivery, false);
    try sink.expect(.write, 5, delivery, true);
    f.handler.control(f.session, 8, .reset);
    try f.client.expect(.reset, 8, &.{}, false);
    f.handler.control(f.session, 8, .reset);
    f.handler.streamData(f.session, 8, "", true);
    try f.client.quiet();

    // A higher-numbered delivery can finish before this upload is reset.
    // Once it is outside the history window its reply is still open.
    f.handler.streamData(f.session, 12, delivery, false);
    try sink.expect(.write, 9, delivery, true);
    f.handler.streamData(f.session, 12 + 4 * 256, delivery, true);
    try sink.expect(.write, 13, delivery, true);
    try f.client.expect(.write, 12 + 4 * 256, &.{}, true);
    const peer = f.context();
    try std.testing.expectEqual(1, peer.inboundExchangeCount());
    f.handler.streamData(f.session, 12, delivery, false);
    try sink.quiet();
    f.handler.control(f.session, 12, .reset);
    try f.client.expect(.reset, 12, &.{}, false);
    try std.testing.expectEqual(0, peer.inboundExchangeCount());

    // Stream zero has had no OPEN. Its first event can still arrive after
    // higher-numbered single-frame pushes have left the history window.
    f.handler.control(f.session, 0, .reset);
    try f.client.expect(.reset, 0, &.{}, false);
    try f.client.quiet();
    try sink.quiet();
}

test "closing a peer aborts its push without canceling a client upload on the same stream ID" {
    const t = std.testing;
    const exchange = @import("exchange.zig");
    var f = exchange.Fixture{};
    try f.init();
    defer f.deinit();
    const manager = &f.worker.conn_manager;
    const request = try f.open(f.session, 4);
    manager.bindDest(f.session, 42);

    var sender = exchange.Trace{};
    const peer = (try manager.addPeerNode(sender.session())).session_handle;
    var frame: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPeerLinkFrame(&frame, &body, test_realm, &.{42}, "head", .{});
    f.handler.streamData(peer, 4, head, false);
    try f.client.expect(.write, 1, head, false);
    try t.expectEqual(1, f.worker.egress.sessions.liveCount());

    f.handler.closed(peer);
    try f.client.expect(.reset, 1, "", false);
    try t.expect(manager.getByHandle(peer) == null);
    try t.expectEqual(0, f.worker.egress.sessions.liveCount());
    try f.server.sent.quiet();
    try sender.quiet();
    try f.expectRoutes(1);
    try f.response(request, &f.client, 4, "ok", true);
    f.handler.streamData(f.session, 4, "", true);
    try f.server.sent.expect(.write, request.stream, "", true);
    try f.expectRoutes(0);
}

test "an idle Peer upload releases its input and spill without waiting for a transport FIN" {
    const exchange = @import("exchange.zig");
    const t = std.testing;
    const idle = @import("../push_session.zig").idle_timeout_us;
    var f = exchange.Fixture{};
    try f.init();
    defer f.deinit();
    const manager = &f.worker.conn_manager;
    manager.removeSession(f.session);
    const peer = try manager.addPeerNode(f.client.session());
    const handle = peer.session_handle;
    var sink = exchange.Trace{};
    manager.bindDest(try f.handler.accept(sink.session(), null), 42);

    var frame: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPeerLinkFrame(&frame, &body, test_realm, &.{42}, "head", .{});
    f.handler.streamData(handle, 4, head, false);
    try sink.expect(.write, 1, head, false);
    const id = peer.inboundExchange(4).?.input.peer;
    const opened = f.worker.egress.sessions.findById(id).?.last_active;
    var data: [32]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&data);
    const tail = try encoder.encodeData(.last(), "tail");
    f.handler.streamData(handle, 4, tail[0..2], false);
    egress.purgeExpiredSessions(&f.worker, opened + idle - 1);
    try t.expectEqual(1, peer.spills.count());
    try sink.quiet();
    try f.client.quiet();

    egress.purgeExpiredSessions(&f.worker, opened + idle);
    try sink.expect(.reset, 1, "", false);
    try t.expectEqual(0, f.worker.egress.sessions.liveCount());
    try t.expectEqual(0, peer.inboundExchangeCount());
    try t.expectEqual(0, peer.spills.count());
    try f.client.expect(.discard, 4, "", false);
    f.handler.streamData(handle, 4, tail[2..], true);
    f.handler.control(handle, 4, .reset);
    try f.client.quiet();
    try sink.quiet();

    f.handler.streamData(handle, 8, head, false);
    try sink.expect(.write, 5, head, false);
    f.handler.streamData(handle, 8, tail, true);
    try sink.expect(.write, 5, tail, true);
    try f.client.expect(.write, 8, "", true);
    try t.expectEqual(0, peer.inboundExchangeCount());
}

test "peer OPEN reserves any required input before local or worker delivery" {
    const t = std.testing;
    var f = fixture.DeliveryFixture{};
    try f.initLocal(2);
    defer f.deinit();
    var sink = @import("exchange.zig").Trace{};
    const receiver = try f.worker.acceptClientSession(sink.session(), null);
    f.worker.conn_manager.bindDest(receiver, 42);
    var ctx = testPeerContext(t.failing_allocator, 0x1100);
    defer ctx.deinit();

    var buf: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPeerLinkFrame(&buf, &body, test_realm, &.{42}, "head", .{});
    try t.expectEqual(.refused, dispatch.dispatchFrame(&f.worker, &ctx, 0, try codec.parseExactFrame(head), false));
    try sink.quiet();
    try t.expect(f.coordinator.messageRouter().pop(1) == null);
    try t.expectEqual(0, f.worker.egress.sessions.liveCount());
    try t.expectEqual(0, ctx.inboundExchangeCount());

    const next = try testPeerLinkFrame(&buf, &body, test_realm, &.{42}, "next", .last());
    try t.expectEqual(.refused, dispatch.dispatchFrame(&f.worker, &ctx, 8, try codec.parseExactFrame(next), false));
    try sink.quiet();
    try t.expect(f.coordinator.messageRouter().pop(1) == null);
    try t.expectEqual(.stop_stream, dispatch.dispatchFrame(&f.worker, &ctx, 4, try codec.parseExactFrame(next), true));
    try sink.expect(.write, 1, next, true);
    try t.expectEqualSlices(u8, next, f.coordinator.messageRouter().pop(1).?.payload);
}

// 对等节点也能开流式会话：那条链路流就是会话身份（设计文档 §5.3）。
//
// 这条锁住的是"会话号走信封、不走帧"这件事：节点内转投的每一帧都带着同一个会话号，
// 而帧本身一个字节都没为它腾过位置。让目标 Worker 从帧里读会话号就等于把网关内部的
// 记账暴露成协议字段，而后端可以伪造它——伪造一个别人的会话号就能把自己的字节插进
// 别人的流。
test "a peer node streaming session carries its id in the envelope, not the frame" {
    const allocator = std.testing.allocator;

    var f = fixture.DeliveryFixture{};
    try f.initLocal(2);
    defer f.deinit();

    // 挑一个 home 在另一个 Worker 上的 dest_id，这样节点内那一跳一定发生。
    const elsewhere = try fixture.destinationForWorker(f.worker.placement.view, 1);

    var ctx = testPeerContext(allocator, 0x1100);
    defer ctx.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    // OPEN 不带 eof = 流式投递。以前这是协议违规，现在它开一个会话。
    const head = try testPeerLinkFrame(&frame_buf, &body_buf, test_realm, &[_]u64{elsewhere}, "head", .{});
    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&f.worker, &ctx, 4, try codec.parseExactFrame(head), false),
    );

    try std.testing.expectEqual(@as(usize, 1), f.worker.egress.sessions.liveCount());
    const session_id = ctx.inboundExchange(4).?.input.peer;
    try std.testing.expect(session_id != 0);

    const first = f.coordinator.messageRouter().pop(1).?;
    try std.testing.expectEqual(session_id, first.session);

    // 续传帧沿同一个会话走。DATA 帧只有 4 字节头，里面装不下也不需要装会话号。
    var data_buf: [64]u8 = undefined;
    var data_encoder = codec.FrameEncoder.init(&data_buf);
    const tail = try data_encoder.encodeData(protocol.frame.Flags.last(), "tail");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.stop_stream,
        dispatch.dispatchFrame(&f.worker, &ctx, 4, try codec.parseExactFrame(tail), true),
    );

    const second = f.coordinator.messageRouter().pop(1).?;
    try std.testing.expectEqual(session_id, second.session);

    // EOF 后只能等待传输 FIN，不再持有已结束的推送会话。
    try std.testing.expectEqual(@as(usize, 0), f.worker.egress.sessions.liveCount());
    try std.testing.expect(ctx.inboundExchange(4).?.input == .complete);
}

test "on-demand and prewarmed peer links route high node IDs and recycle stream credit" {
    const ca = std.testing.environ.getPosix("LYUNE_PEER_TEST_CA") orelse return error.SkipZigTest;
    try exercisePeerDelivery(ca, false);
    try exercisePeerDelivery(ca, true);
}

fn exercisePeerDelivery(ca: [:0]const u8, prewarm: bool) !void {
    const t = std.testing;
    const xev = @import("xev");
    const foundation = @import("../../foundation/mod.zig");
    const Coordinator = @import("../../control/mod.zig").Coordinator;
    const Server = @import("../../reactor/mod.zig").server.ServerDriver;
    const PeerLinks = @import("../peer_link.zig").PeerLinks;
    const RouteSet = @import("../delivery/routes.zig").RouteSet;
    const remote = foundation.placement.Location{ .node_id = 1500, .worker_id = 0 };
    const local = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0);
    const bindings = @import("../bindings.zig");
    var destination: Coordinator = undefined;
    var receiver = try fixture.startWorker(&destination, 1, null);
    defer fixture.stopWorker(&receiver);
    var sink = @import("exchange.zig").Trace{};
    const target = try receiver.conn_manager.addSession(sink.session(), 0x1234);
    receiver.conn_manager.bindDest(target.session_handle, 42);
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var coordinator = try Coordinator.init(t.io, t.allocator, .{
        .cluster_enabled = true,
        .node_id = 1,
        .max_nodes = 2048,
        .worker_count = 1,
        .handoff_queue_capacity = 4,
        .secret = "0123456789abcdef",
        .advertise_address = local,
        .forward_address = local,
    });
    defer coordinator.deinit();
    var config = quic.Config{
        .cert_file = t.environ.getPosix("LYUNE_PEER_TEST_CERT") orelse return error.MissingPeerTestCertificate,
        .key_file = t.environ.getPosix("LYUNE_PEER_TEST_KEY") orelse return error.MissingPeerTestKey,
        .root_cert_file = ca,
        .bind_address = .{ 127, 0, 0, 1 },
        .require_client_auth = true,
        .initial_max_streams_bidi = 8,
        .max_connections = 2,
    };
    var server = try Server.init(t.allocator, config, remote.node_id, 0, &loop, null, &coordinator.packet_router, .peer);
    defer server.deinit();
    server.start(.{
        .context = &receiver,
        .on_ready = bindings.handlePeerConnection,
        .on_stream_data = bindings.handleStreamData,
        .on_stream_control = bindings.handleStreamControl,
        .on_close = bindings.handleConnectionClose,
    });
    const addr = server.io_loop.getLocalAddr();
    try coordinator.membership_runner.?.swim.addPeer(remote.node_id, addr);
    config.bind_port = addr.getPort();
    var links = try PeerLinks.init(t.allocator, &loop, &coordinator, 0, config);
    defer links.deinit();
    var worker = try testWorker(t.allocator, &coordinator, null);
    defer worker.deinit();
    worker.peer_links = &links;
    worker.placement.update(coordinator.nodeSnapshot(worker.placement.scratch), 1);

    const view = worker.placement.view;
    const routes = RouteSet.all(view, &worker.egress.target_nodes);
    try t.expect(routes.contains(view, remote));
    var frame: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const open = try testPeerLinkFrame(&frame, &body, 0, &.{42}, "push", .last());
    if (prewarm) {
        links.poll(quic.c.currentTime(), view);
        try t.expectEqual(1, links.prewarm_attempts);
        // With two slots one must remain available for demand, even while the
        // prewarmed connection is still handshaking.
        try coordinator.membership_runner.?.swim.addPeer(3, addr);
        var expanded = view;
        expanded.nodes = &.{ 1, 3, remote.node_id };
        for (0..4) |_| links.poll(quic.c.currentTime(), expanded);
        try t.expectEqual(1, links.prewarm_attempts);
        try t.expectEqual(0, links.sent);
        try t.expectEqual(0, links.refused);
    } else {
        // A cold send starts the connection without queueing a message for replay.
        const cold = routes.send(&worker, 0x1234, open, null);
        try t.expectEqual(0, cold.count());
        try t.expectEqual(1, links.refused);
        try t.expectEqual(0, links.prewarm_attempts);
    }
    var accepted = false;
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (!accepted and links.readyCount() != 0) {
            const sent = routes.send(&worker, 0x1234, open, null);
            accepted = sent.contains(view, remote);
            try t.expect(accepted);
        }
        if (sink.calls != 0) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expect(accepted and sink.fin);
    try t.expectEqual(1, links.sent);
    try t.expectEqual(@as(u64, @intFromBool(!prewarm)), links.refused);
    try t.expectEqual(1, receiver.conn_manager.stats().peers);
    try t.expectEqual(1, receiver.conn_manager.clientCount());
    const incoming = try codec.parseExactFrame(sink.bytes[0..sink.len]);
    try t.expectEqual(0x1234, incoming.header.realmHint().?);
    try t.expectEqualSlices(u8, (try codec.parseExactFrame(open)).body, incoming.body);

    // A warm peer link can accept a write, but controls must never use it.
    {
        var recorder = StreamRecorder{};
        const token = connection.ConnToken{ .node_id = remote.node_id, .worker_id = 0, .slot = 42, .generation = 1 };
        var cmd_buf: [128]u8 = undefined;
        var payload: [64]u8 = undefined;
        const kick = try fixture.testControlFrame(&cmd_buf, &payload, .kick_off, &.{token.encode()}, .{ .eof = true, .report = true });
        egress.handlePush(&worker, recorder.transport(), 0x1234, fixture.testPushEvent(1, kick));
        const report = try codec.parseExactFrame(recorder.lastWrite());
        const missed = try protocol.body.TokenList.decode(report.body);
        try t.expectEqual(1, missed.count);
        try t.expectEqual(token.encode(), missed.get(0));
        const len = try protocol.body.GroupBinding.encode(&payload, 42, &.{token.encode()});
        var control = codec.FrameEncoder.init(&cmd_buf);
        for ([_]protocol.frame.ControlType{ .join_group, .leave_group }, 0..) |ctrl, i| {
            const cmd = try control.encodeControlFrame(ctrl, payload[0..len]);
            egress.handlePush(&worker, recorder.transport(), 0x1234, fixture.testPushEvent(5 + i * 4, cmd));
        }
        try t.expectEqual(1, links.sent);
    }

    // A single delivery cannot prove credit is returned. Use the production
    // receiver and cross multiple windows with both single and streaming OPENs.
    const cnx = links.links[0].cnx orelse return error.MissingPeerConnection;
    const params = quic.c.c.picoquic_get_transport_parameters(cnx, 0);
    try t.expectEqual(config.initial_max_streams_bidi, params.*.initial_max_stream_id_bidir);
    var head_buf: [128]u8 = undefined;
    const head = try testPeerLinkFrame(&head_buf, &body, 0, &.{42}, "head", .{});
    var tail_buf: [32]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&tail_buf);
    const tail = try encoder.encodeData(.last(), "tail");
    const rounds = 24;
    for (0..rounds) |_| {
        var batch = links.prepare(0x1234, open, true).?;
        try t.expect(batch.send(remote.node_id) != null);
        batch = links.prepare(0x1234, head, false).?;
        const session = batch.send(remote.node_id) orelse return error.PeerUnavailable;
        try t.expect(links.sendOn(session, tail, true));
    }
    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (sink.calls == 1 + rounds * 3) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expectEqual(1 + rounds * 3, sink.calls);
    try t.expectEqual(0, receiver.egress.sessions.liveCount());
    try t.expectEqual(cnx, links.links[0].cnx.?);
    coordinator.requestShutdown();
    var final = links.prepare(0x1234, open, true).?;
    try t.expect(final.send(3) == null);
    try t.expectEqual(0, links.links[1].node_id);
}

test "drain hints an alternate live node once without closing the client's current connection" {
    const t = std.testing;
    const net = @import("../../foundation/mod.zig").net;
    const local = net.initIp4(.{ 127, 0, 0, 1 }, 0);
    var coordinator = try @import("../../control/mod.zig").Coordinator.init(t.io, t.allocator, .{
        .cluster_enabled = true,
        .node_id = 1,
        .max_nodes = 8,
        .worker_count = 1,
        .handoff_queue_capacity = 4,
        .secret = "0123456789abcdef",
        .advertise_address = local,
        .forward_address = local,
    });
    defer coordinator.deinit();
    coordinator.node_state.store(.draining, .release);
    var plane = try testWorker(t.allocator, &coordinator, null);
    defer plane.deinit();
    plane.redirect_ports.raw_quic = 8443;
    var sink = @import("exchange.zig").Trace{};
    const client = try plane.conn_manager.addSession(sink.session(), test_realm);
    plane.conn_manager.bindDest(client.session_handle, 17);
    var maintenance = @import("../maintenance.zig").Maintenance.init(256, 10);
    maintenance.tick(&plane, 1);
    try sink.quiet();
    try coordinator.membership_runner.?.swim.addPeer(2, net.initIp4(.{ 127, 0, 0, 2 }, 7946));
    maintenance.tick(&plane, 2);
    try t.expectEqual(1, sink.calls);
    try t.expectEqual(.write, sink.op);
    try t.expect(sink.fin);
    const parsed = try codec.parseExactFrame(sink.bytes[0..sink.len]);
    try t.expect(parsed.header.controlType().? == .redirect);
    const hint = try protocol.body.RedirectHint.decode(parsed.body);
    try t.expectEqualStrings("127.0.0.2:8443", hint.address);
    for (3..300) |now| maintenance.tick(&plane, now);
    try t.expectEqual(1, sink.calls);
    try t.expectEqual(1, plane.conn_manager.clientCount());
}
