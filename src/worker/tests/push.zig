const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const quic = @import("../../quic/mod.zig");
const BackendTransport = backend.BackendTransport;
const TransportRegistry = backend.TransportRegistry;
const connection = @import("../connection.zig");
const egress = @import("../egress.zig");
const push_session = @import("../push_session.zig");
const codec = protocol.codec;

const fixture = @import("fixture.zig");
const StreamRecorder = fixture.StreamRecorder;
const testWorker = fixture.testWorker;
const testCoordinator = fixture.testCoordinator;
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;
const test_scope = fixture.test_scope;
const testPushFrame = fixture.testPushFrame;
const testControlFrame = fixture.testControlFrame;
const testPushEvent = fixture.testPushEvent;
const testStreamEvent = fixture.testStreamEvent;

// 投递回报的端到端回归：目标全都不在线时，网关必须在后端那条流上回写不可达列表。
//
// 这是后端触发离线存储的唯一信号。漏了它，离线消息会静默丢失——而且只在收件人
// 恰好不在线时发生，是最难在测试环境复现的一类问题。
test "a push to offline targets reports them back on the backend stream" {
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
    const push = try testPushFrame(
        &frame_buf,
        &body_buf,
        &[_]u64{ 11, 22 },
        "hello",
        .{ .eof = true, .report = true },
    );

    const backend_stream: u64 = 0x5;
    egress.handlePush(&worker, transport, test_realm, testPushEvent(backend_stream, push));

    // 没有任何连接绑定过 11 / 22，因此两个都不可达，回报写在同一条后端流上。
    try std.testing.expectEqual(@as(usize, 1), recorder.appended);
    try std.testing.expectEqual(@as(?u64, backend_stream), recorder.last_handle);

    const report = try codec.parseExactFrame(recorder.lastWrite());
    try std.testing.expectEqual(protocol.frame.FrameType.data, report.header.frame_type);
    const unreachable_list = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 2), unreachable_list.count);
    try std.testing.expectEqual(@as(u64, 11), unreachable_list.get(0));
    try std.testing.expectEqual(@as(u64, 22), unreachable_list.get(1));
}

// 不置 report 位就不该有任何回程写入——游戏状态广播这类场景靠它省掉回程带宽。
test "a push without the report flag writes nothing back" {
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
    const push = try testPushFrame(&frame_buf, &body_buf, &[_]u64{7}, "hi", .{ .eof = true });

    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x9, push));

    try std.testing.expectEqual(@as(usize, 0), recorder.appended);
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);
}

// 流式推送：OPEN 不带 eof 时冻结成员集合，后续 DATA 沿会话续传（设计文档 §5.3）。
//
// 这里钉住三件事：会话确实建起来了、回报在 OPEN 那一刻就结算完（后续 DATA 上没有
// 目标列表，再没有第二次结算的机会）、带 eof 的续传帧把会话收掉。
test "a streaming push settles its report at OPEN and closes the session on eof" {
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
    const head = try testPushFrame(&frame_buf, &body_buf, &[_]u64{7}, "head", .{ .report = true });

    const backend_stream: u64 = 0xD;
    egress.handlePush(&worker, transport, test_realm, testStreamEvent(backend_stream, head));

    // 目标 7 没有任何连接，所以回报就在 OPEN 这一刻写回后端流。
    try std.testing.expectEqual(@as(usize, 1), recorder.appended);
    const report = try codec.parseExactFrame(recorder.lastWrite());
    const unreachable_list = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 1), unreachable_list.count);
    try std.testing.expectEqual(@as(u64, 7), unreachable_list.get(0));

    // 会话留在表里等后续 DATA。
    try std.testing.expectEqual(@as(usize, 1), worker.egress.sessions.liveCount());

    var data_buf: [64]u8 = undefined;
    var data_encoder = codec.FrameEncoder.init(&data_buf);
    const tail = try data_encoder.encodeData(protocol.frame.Flags.last(), "tail");
    egress.handlePush(&worker, transport, test_realm, testStreamEvent(backend_stream, tail));

    // eof 之后会话被回收，而且回报不写第二遍。
    try std.testing.expectEqual(@as(usize, 0), worker.egress.sessions.liveCount());
    try std.testing.expectEqual(@as(usize, 1), recorder.appended);
}

// 目标数超过上限的流式推送整个被拒，不留会话、不投一帧。
//
// 这一道是后端能控制的（列表是它编的），所以必须硬拒：截断成前 N 个会让后端以为
// 全都发出去了。放行则意味着一条流在网关里被复制几十份，出口带宽跟着乘几十倍。
test "a streaming push beyond the target cap is refused outright" {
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

    var targets: [push_session.max_list_targets + 1]u64 = undefined;
    for (&targets, 0..) |*target, i| target.* = i + 1;

    var frame_buf: [512]u8 = undefined;
    var body_buf: [512]u8 = undefined;
    const head = try testPushFrame(&frame_buf, &body_buf, &targets, "head", .{ .report = true });

    egress.handlePush(&worker, transport, test_realm, testStreamEvent(0xE, head));

    try std.testing.expectEqual(@as(usize, 0), worker.egress.sessions.liveCount());
    try std.testing.expectEqual(@as(usize, 0), recorder.appended);
}

// 后端把推送流关了却从没发过 eof：会话必须就地作废。
//
// 留着它等于让下游客户端一直等一段永远不来的尾巴，而客户端没有任何方式发现这件事。
test "a push stream that ends without eof voids its session" {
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
    const head = try testPushFrame(&frame_buf, &body_buf, &[_]u64{7}, "head", .{});

    // 带 fin 的事件 = 后端关了这条流。
    egress.handlePush(&worker, transport, test_realm, testPushEvent(0xF, head));

    try std.testing.expectEqual(@as(usize, 0), worker.egress.sessions.liveCount());
}

// 后端 → 网关的 kick：踢不到的目标必须回报，不能让后端以为踢成功了。
//
// 这是 kick 与推送的分水岭：推送丢了是消息没到，业务层能补；kick 没生效是安全动作
// 静默失效，被踢的人还在线。
test "a kick reports every target it could not reach" {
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

    // 两个 token：一个指向别的节点（跨节点通路尚未建），一个槽位号根本不存在。
    const elsewhere = connection.ConnToken{ .node_id = 99, .worker_id = 0, .slot = 0, .generation = 1 };
    const stale = connection.ConnToken{ .node_id = 1, .worker_id = 0, .slot = 4096, .generation = 1 };

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const kick = try testControlFrame(
        &frame_buf,
        &body_buf,
        .kick_off,
        &[_]u128{ elsewhere.encode(), stale.encode() },
        .{ .eof = true, .report = true },
    );

    const backend_stream: u64 = 0x21;
    egress.handlePush(&worker, transport, test_realm, testPushEvent(backend_stream, kick));

    try std.testing.expectEqual(@as(usize, 1), recorder.appended);
    try std.testing.expectEqual(@as(?u64, backend_stream), recorder.last_handle);

    const report = try codec.parseExactFrame(recorder.lastWrite());
    const missed = try protocol.body.TokenList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 2), missed.count);
    try std.testing.expectEqual(elsewhere.encode(), missed.get(0));
    try std.testing.expectEqual(stale.encode(), missed.get(1));
}

// 后端能指挥网关做什么必须是封闭集合：白名单之外的控制类型一律拒绝。
//
// 否则将来给客户端方向新增一个控制类型，就顺带把它变成了后端的一项权限。
test "a control type outside the backend whitelist is refused" {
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
    // disconnect 是客户端方向的控制类型，后端不该能用它。
    const forged = try testControlFrame(
        &frame_buf,
        &body_buf,
        .disconnect,
        &[_]u128{1},
        .{ .eof = true, .report = true },
    );

    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x25, forged));

    // 连回报都不该写：这一帧整体无效，不是"目标不可达"。
    try std.testing.expectEqual(@as(usize, 0), recorder.appended);
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);
}

// 跨 realm 的 kick 必须被拒，且目标连接的准入状态一个字节都不能动。
//
// 这是 §12.2 在 kick 路径上的落点：token 只定位、不授权，realm 要单独比对。少了这一
// 道，realm A 的后端拿一个猜中的 token 就能踢掉 realm B 的用户。
test "a kick from another realm is refused and leaves the target admitted" {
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

    // 目标连接属于 realm 7；本用例不会解引用这个句柄——kick 在 realm 校验处就返回了。
    const victim_realm: foundation.realm.RealmId = 7;
    const ctx = try worker.conn_manager.addSession(quic.session.init(@ptrFromInt(0x1000)), victim_realm);
    ctx.authenticated = true;
    worker.conn_manager.bindDest(ctx.session_handle, 42);

    const token = worker.conn_manager.tokenFor(ctx.session_handle).?;

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const kick = try testControlFrame(
        &frame_buf,
        &body_buf,
        .kick_off,
        &[_]u128{token.encode()},
        .{ .eof = true, .report = true },
    );

    // 从 realm 0 的后端发来（test_realm），目标在 realm 7。
    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x29, kick));

    // 回报成"没踢到"。
    const report = try codec.parseExactFrame(recorder.lastWrite());
    const missed = try protocol.body.TokenList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 1), missed.count);
    try std.testing.expectEqual(token.encode(), missed.get(0));

    // 关键断言：目标仍然被准入、仍然可被本 realm 寻址。
    try std.testing.expect(ctx.authenticated);
    try std.testing.expectEqual(@as(u64, 42), ctx.dest_id);
    try std.testing.expectEqual(@as(usize, 1), worker.conn_manager.destCount(victim_realm, 42));
}

// 后端在下行寻址 .service 没有意义，必须被拒而不是当成推送。
test "a backend push addressed at a service is rejected" {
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
    var encoder = codec.FrameEncoder.init(&frame_buf);
    const push = try encoder.encodeOpen(.service, test_route, .required, protocol.frame.Flags.last(), "nope");

    egress.handlePush(&worker, transport, test_realm, testPushEvent(0x11, push));

    try std.testing.expectEqual(@as(usize, 0), recorder.appended);
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);
}

test "a handed-off kick with tokens on several workers stays local" {
    const allocator = std.testing.allocator;
    var coordinator = try fixture.testCoordinatorWithWorkers(allocator, 2);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();
    var plane = try testWorker(allocator, &coordinator, TransportRegistry.init(allocator));
    defer plane.deinit();

    const here = connection.ConnToken{ .node_id = 1, .worker_id = 0, .slot = 42, .generation = 1 };
    const other = connection.ConnToken{ .node_id = 1, .worker_id = 1, .slot = 43, .generation = 1 };
    var frame_buf: [128]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    const kick = try testControlFrame(&frame_buf, &body_buf, .kick_off, &.{ here.encode(), other.encode() }, .{ .eof = true, .report = true });

    // Only the originating backend may perform the cross-worker fanout.
    var recorder = StreamRecorder{};
    const transport = BackendTransport.init(StreamRecorder, &recorder);
    egress.handlePush(&plane, transport, test_realm, testPushEvent(0x25, kick));
    const forwarded = coordinator.messageRouter().pop(1) orelse return error.ExpectedHandoff;
    try std.testing.expectEqualSlices(u8, kick, forwarded.bytes());
    try std.testing.expect(coordinator.messageRouter().pop(1) == null);
    const report = try codec.parseExactFrame(recorder.lastWrite());
    const missed = try protocol.body.TokenList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 1), missed.count);
    try std.testing.expectEqual(here.encode(), missed.get(0));

    // Every recipient sees the entire token list, including non-local tokens.
    egress.deliverHandoff(&plane, test_realm, 0, kick);
    try std.testing.expect(coordinator.messageRouter().pop(1) == null);
    try std.testing.expect(coordinator.messageRouter().pop(0) == null);
}
