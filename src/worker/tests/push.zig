const std = @import("std");
const StreamHandle = @import("../../backend/mod.zig").transport.StreamHandle;
const foundation = @import("../../foundation/mod.zig");
const protocol = @import("../../protocol/mod.zig");
const quic = @import("../../quic/mod.zig");
const connection = @import("../connection.zig");
const egress = @import("../egress.zig");
const push_session = @import("../push_session.zig");
const codec = protocol.codec;

const fixture = @import("fixture.zig");
const StreamRecorder = fixture.StreamRecorder;
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;
const testPushFrame = fixture.testPushFrame;
const testControlFrame = fixture.testControlFrame;
const testPushEvent = fixture.testPushEvent;
const testStreamEvent = fixture.testStreamEvent;

// 投递回报的端到端回归：目标全都不在线时，网关必须在后端那条流上回写不可达列表。
//
// 这是后端触发离线存储的唯一信号。漏了它，离线消息会静默丢失——而且只在收件人
// 恰好不在线时发生，是最难在测试环境复现的一类问题。
test "a push reports expired and offline targets before the next sweep" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();
    var client = @import("exchange.zig").Trace{};
    const ctx = try f.worker.conn_manager.addSession(client.session(), test_realm);
    ctx.authenticated = true;
    ctx.auth_expires_at = 1;
    f.worker.conn_manager.bindDest(ctx.session_handle, 11);

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const push = try testPushFrame(
        &frame_buf,
        &body_buf,
        &[_]u64{ 11, 22 },
        "hello",
        .{ .eof = true, .report = true },
    );

    const backend_stream: StreamHandle = (@as(StreamHandle, 11) << 64) | 5;
    f.push(testPushEvent(backend_stream, push));
    try client.quiet();

    // 11 的准入已过期，22 没有连接，回报应同时包含这两个目标。
    try std.testing.expectEqual(@as(usize, 1), f.recorder.appended);
    try std.testing.expectEqual(@as(?StreamHandle, backend_stream), f.recorder.last_handle);

    const report = try codec.parseExactFrame(f.recorder.lastWrite());
    try std.testing.expectEqual(protocol.frame.FrameType.data, report.header.frame_type);
    const unreachable_list = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 2), unreachable_list.count);
    try std.testing.expectEqual(@as(u64, 11), unreachable_list.get(0));
    try std.testing.expectEqual(@as(u64, 22), unreachable_list.get(1));
}

// 不置 report 位就不该有任何回程写入——游戏状态广播这类场景靠它省掉回程带宽。
test "a push without the report flag produces no application reply" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const push = try testPushFrame(&frame_buf, &body_buf, &[_]u64{7}, "hi", .{ .eof = true });

    f.push(testPushEvent(0x9, push));

    try std.testing.expectEqual(@as(usize, 0), f.recorder.appended);
    try std.testing.expectEqual(@as(usize, 0), f.recorder.opened);
}

// 流式推送：OPEN 不带 eof 时冻结成员集合，后续 DATA 沿会话续传（设计文档 §5.3）。
//
// 这里钉住三件事：会话确实建起来了、回报在 OPEN 那一刻就结算完（后续 DATA 上没有
// 目标列表，再没有第二次结算的机会）、带 eof 的续传帧把会话收掉。
test "a streaming push settles its report at OPEN and closes the session on eof" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    var frame_buf: [256]u8 = undefined;
    var body_buf: [128]u8 = undefined;
    const head = try testPushFrame(&frame_buf, &body_buf, &[_]u64{7}, "head", .{ .report = true });

    const backend_stream: StreamHandle = 0xD;
    f.push(testStreamEvent(backend_stream, head));

    // 目标 7 没有任何连接，所以回报就在 OPEN 这一刻写回后端流。
    try std.testing.expectEqual(@as(usize, 1), f.recorder.appended);
    const report = try codec.parseExactFrame(f.recorder.lastWrite());
    const unreachable_list = try protocol.body.TargetList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 1), unreachable_list.count);
    try std.testing.expectEqual(@as(u64, 7), unreachable_list.get(0));

    // Declining the optional report cannot discard the pending DATA.
    var stop = testStreamEvent(backend_stream, &.{});
    stop.kind = .stop_sending;
    f.recorder.incoming = stop;
    @import("../responses.zig").drain(&f.worker, f.recorder.transport(), test_realm);
    try std.testing.expectEqual(@as(usize, 1), f.worker.egress.sessions.liveCount());

    var data_buf: [64]u8 = undefined;
    var data_encoder = codec.FrameEncoder.init(&data_buf);
    const tail = try data_encoder.encodeData(protocol.frame.Flags.last(), "tail");
    f.push(testStreamEvent(backend_stream, tail));

    // eof 之后会话被回收，而且回报不写第二遍。
    try std.testing.expectEqual(@as(usize, 0), f.worker.egress.sessions.liveCount());
    try std.testing.expectEqual(@as(usize, 1), f.recorder.appended);

    // A sender RESET, on the other hand, makes the body incomplete.
    const next = backend_stream + 4;
    f.push(testStreamEvent(next, head));
    try std.testing.expectEqual(@as(usize, 1), f.worker.egress.sessions.liveCount());
    var reset = testStreamEvent(next, &.{});
    reset.kind = .stream_reset;
    f.recorder.incoming = reset;
    @import("../responses.zig").drain(&f.worker, f.recorder.transport(), test_realm);
    try std.testing.expectEqual(@as(usize, 0), f.worker.egress.sessions.liveCount());
}

test "a full local streaming session still accounts for later targets and worker handoffs" {
    const t = std.testing;
    const Trace = @import("exchange.zig").Trace;
    for ([_]u16{ 1, 2 }) |workers| {
        var f = fixture.DeliveryFixture{};
        try f.init(workers);
        defer f.deinit();
        var delivered = Trace{};
        var overflow = Trace{};
        const manager = &f.worker.conn_manager;
        for (0..push_session.max_local_targets) |_| {
            const ctx = try manager.addSession(delivered.session(), test_realm);
            manager.bindDest(ctx.session_handle, 7);
        }
        const next = try manager.addSession(overflow.session(), test_realm);
        manager.bindDest(next.session_handle, 8);
        var bytes: [128]u8 = undefined;
        var body: [64]u8 = undefined;
        const head = try testPushFrame(&bytes, &body, &.{ 7, 8, 9 }, "head", .{ .report = true });
        f.push(testStreamEvent(1, head));
        try t.expectEqual(push_session.max_local_targets, delivered.calls);
        try overflow.quiet();
        try t.expectEqual(1, f.recorder.appended);
        const report = try codec.parseExactFrame(f.recorder.lastWrite());
        const missed = try protocol.body.TargetList.decodeExact(report.body);
        if (workers == 1) {
            try t.expectEqual(2, missed.count);
            try t.expectEqual(8, missed.get(0));
            try t.expectEqual(9, missed.get(1));
        } else {
            try t.expectEqual(0, missed.count);
            const sent = f.coordinator.messageRouter().pop(1).?;
            try t.expect(sent.session != 0);
            try t.expectEqualSlices(u8, head, sent.payload);
        }
    }
}

// 目标数超过上限的流式推送整个被拒，不留会话、不投一帧。
//
// 这一道是后端能控制的（列表是它编的），所以必须硬拒：截断成前 N 个会让后端以为
// 全都发出去了。放行则意味着一条流在网关里被复制几十份，出口带宽跟着乘几十倍。
test "a streaming push beyond the target cap is refused outright" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    var targets: [push_session.max_list_targets + 1]u64 = undefined;
    for (&targets, 0..) |*target, i| target.* = i + 1;

    var frame_buf: [512]u8 = undefined;
    var body_buf: [512]u8 = undefined;
    const head = try testPushFrame(&frame_buf, &body_buf, &targets, "head", .{ .report = true });

    f.push(testStreamEvent(0xE, head));

    try std.testing.expectEqual(@as(usize, 0), f.worker.egress.sessions.liveCount());
    try std.testing.expectEqual(@as(usize, 0), f.recorder.appended);
}

// 后端把推送流关了却从没发过 eof：会话必须就地作废。
//
// 留着它等于让下游客户端一直等一段永远不来的尾巴，而客户端没有任何方式发现这件事。
test "a push stream that ends without eof voids its session" {
    var f = @import("exchange.zig").Fixture{};
    try f.init();
    defer f.deinit();
    var frame_buf: [128]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    const head = try testPushFrame(&frame_buf, &body_buf, &.{7}, "head", .{});
    egress.handlePush(&f.worker, f.server.transport(), test_realm, testPushEvent(1, head));
    try std.testing.expectEqual(0, f.worker.egress.sessions.liveCount());
    try f.server.sent.expect(.invalidate, 1, "", false);
    egress.handlePush(&f.worker, f.server.transport(), test_realm, testPushEvent(5, head[0..2]));
    try std.testing.expectEqual(0, f.worker.egress.pushes.count());
    try f.server.sent.expect(.invalidate, 5, "", false);
}

test "invalid backend push headers and control bodies cannot deliver or change membership" {
    const t = std.testing;
    var f = @import("exchange.zig").Fixture{};
    try f.init();
    defer f.deinit();
    f.worker.conn_manager.bindDest(f.session, 7);
    const transport = f.server.transport();
    var buf: [128]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const size = try protocol.body.TargetList.encode(&body_buf, &.{7});
    const request = try encoder.encodeOpen(.peer, .{}, .required, .last(), body_buf[0..size]);
    egress.handlePush(&f.worker, transport, test_realm, testPushEvent(1, request));
    try f.client.quiet();
    try f.server.sent.expect(.invalidate, 1, "", false);
    const wrong_kind = try encoder.encodeOpen(.peer, .{}, .none, .{ .unreliable = true, .eof = true }, body_buf[0..size]);
    egress.handlePush(&f.worker, transport, test_realm, testPushEvent(5, wrong_kind));
    try f.client.quiet();
    try f.server.sent.expect(.invalidate, 5, "", false);
    const streamed = try encoder.encodeOpen(.multicast, .{}, .none, .{ .unreliable = true }, body_buf[0..size]);
    egress.handlePush(&f.worker, transport, test_realm, testStreamEvent(9, streamed));
    try f.server.sent.expect(.invalidate, 9, "", false);
    try t.expectEqual(0, f.worker.egress.sessions.liveCount());

    const token = f.worker.conn_manager.tokenFor(f.session).?.encode();
    const n = try protocol.body.GroupBinding.encode(&body_buf, 777, &.{token});
    const group = protocol.frame.RouteId.init(0, @intFromEnum(protocol.frame.ControlType.join_group));
    const with_report = try encoder.encodeOpen(.gateway, group, .none, .{ .eof = true, .report = true }, body_buf[0..n]);
    egress.handlePush(&f.worker, transport, test_realm, testPushEvent(13, with_report));
    try f.server.sent.expect(.invalidate, 13, "", false);
    body_buf[n] = 42;
    const trailing = try encoder.encodeOpen(.gateway, group, .none, .last(), body_buf[0 .. n + 1]);
    egress.handlePush(&f.worker, transport, test_realm, testPushEvent(17, trailing));
    try f.server.sent.expect(.invalidate, 17, "", false);
    try t.expectEqual(0, f.worker.conn_manager.groupConnections(test_realm, 777).count());

    const valid = try encoder.encodeOpen(.gateway, group, .none, .last(), body_buf[0..n]);
    egress.handlePush(&f.worker, transport, test_realm, testPushEvent(21, valid));
    try t.expectEqual(1, f.worker.conn_manager.groupConnections(test_realm, 777).count());
    try f.server.sent.quiet();
}

// 后端 → 网关的 kick：踢不到的目标必须回报，不能让后端以为踢成功了。
//
// 这是 kick 与推送的分水岭：推送丢了是消息没到，业务层能补；kick 没生效是安全动作
// 静默失效，被踢的人还在线。
test "a kick reports every target it could not reach" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    // 两个 token：控制消息不跨节点，另一个本地槽位号根本不存在。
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

    const backend_stream: StreamHandle = 0x21;
    f.push(testPushEvent(backend_stream, kick));

    try std.testing.expectEqual(@as(usize, 1), f.recorder.appended);
    try std.testing.expectEqual(@as(?StreamHandle, backend_stream), f.recorder.last_handle);

    const report = try codec.parseExactFrame(f.recorder.lastWrite());
    const missed = try protocol.body.TokenList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 2), missed.count);
    try std.testing.expectEqual(elsewhere.encode(), missed.get(0));
    try std.testing.expectEqual(stale.encode(), missed.get(1));
}

// 后端能指挥网关做什么必须是封闭集合：白名单之外的控制类型一律拒绝。
//
// 否则将来给客户端方向新增一个控制类型，就顺带把它变成了后端的一项权限。
test "a control type outside the backend whitelist is refused" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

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

    f.push(testPushEvent(0x25, forged));

    // 连回报都不该写：这一帧整体无效，不是"目标不可达"。
    try std.testing.expectEqual(@as(usize, 0), f.recorder.appended);
    try std.testing.expectEqual(@as(usize, 0), f.recorder.opened);
}

// 跨 realm 的 kick 必须被拒，且目标连接的准入状态一个字节都不能动。
//
// 这是 §12.2 在 kick 路径上的落点：token 只定位、不授权，realm 要单独比对。少了这一
// 道，realm A 的后端拿一个猜中的 token 就能踢掉 realm B 的用户。
test "a kick from another realm is refused and leaves the target admitted" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    // 目标连接属于 realm 7；本用例不会解引用这个句柄——kick 在 realm 校验处就返回了。
    const victim_realm: foundation.realm.RealmId = 7;
    const ctx = try f.worker.conn_manager.addSession(quic.session.init(@ptrFromInt(0x1000)), victim_realm);
    ctx.authenticated = true;
    f.worker.conn_manager.bindDest(ctx.session_handle, 42);

    const token = f.worker.conn_manager.tokenFor(ctx.session_handle).?;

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
    f.push(testPushEvent(0x29, kick));

    // 回报成"没踢到"。
    const report = try codec.parseExactFrame(f.recorder.lastWrite());
    const missed = try protocol.body.TokenList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 1), missed.count);
    try std.testing.expectEqual(token.encode(), missed.get(0));

    // 关键断言：目标仍然被准入、仍然可被本 realm 寻址。
    try std.testing.expect(ctx.authenticated);
    try std.testing.expectEqual(@as(u64, 42), ctx.dest_id);
    try std.testing.expectEqual(@as(usize, 1), f.worker.conn_manager.destConnections(victim_realm, 42).count());
}

// 后端在下行寻址 .service 没有意义，必须被拒而不是当成推送。
test "a backend push addressed at a service is rejected" {
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    var frame_buf: [256]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&frame_buf);
    const push = try encoder.encodeOpen(.service, test_route, .required, protocol.frame.Flags.last(), "nope");

    f.push(testPushEvent(0x11, push));

    try std.testing.expectEqual(@as(usize, 0), f.recorder.appended);
    try std.testing.expectEqual(@as(usize, 0), f.recorder.opened);
}

test "a handed-off kick with tokens on several workers stays local" {
    var f = fixture.DeliveryFixture{};
    try f.initLocal(2);
    defer f.deinit();

    const here = connection.ConnToken{ .node_id = 1, .worker_id = 0, .slot = 42, .generation = 1 };
    const other = connection.ConnToken{ .node_id = 1, .worker_id = 1, .slot = 43, .generation = 1 };
    const remote = connection.ConnToken{ .node_id = 2, .worker_id = 1, .slot = 43, .generation = 1 };
    var frame_buf: [128]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    const kick = try testControlFrame(&frame_buf, &body_buf, .kick_off, &.{ remote.encode(), other.encode(), here.encode() }, .{ .eof = true, .report = true });

    // Only the originating backend may perform the cross-worker fanout.
    f.push(testPushEvent(0x25, kick));
    const forwarded = f.coordinator.messageRouter().pop(1) orelse return error.ExpectedHandoff;
    try std.testing.expectEqualSlices(u8, kick, forwarded.payload);
    try std.testing.expect(f.coordinator.messageRouter().pop(1) == null);
    const report = try codec.parseExactFrame(f.recorder.lastWrite());
    const missed = try protocol.body.TokenList.decode(report.body);
    try std.testing.expectEqual(@as(u16, 2), missed.count);
    try std.testing.expectEqual(remote.encode(), missed.get(0));
    try std.testing.expectEqual(here.encode(), missed.get(1));

    // Every recipient sees the entire token list, including non-local tokens.
    egress.deliverHandoff(&f.worker, test_realm, 0, kick);
    try std.testing.expect(f.coordinator.messageRouter().pop(1) == null);
    try std.testing.expect(f.coordinator.messageRouter().pop(0) == null);

    const len = try protocol.body.GroupBinding.encode(&body_buf, 42, &.{ remote.encode(), other.encode(), other.encode() });
    var encoder = codec.FrameEncoder.init(&frame_buf);
    for ([_]protocol.frame.ControlType{ .join_group, .leave_group }, 0..) |ctrl, i| {
        const cmd = try encoder.encodeControlFrame(ctrl, body_buf[0..len]);
        f.push(testPushEvent(0x29 + i * 4, cmd));
        const message = f.coordinator.messageRouter().pop(1) orelse return error.ExpectedHandoff;
        try std.testing.expectEqualSlices(u8, cmd, message.payload);
        egress.deliverHandoff(&f.worker, test_realm, 0, message.payload);
        try std.testing.expect(f.coordinator.messageRouter().pop(1) == null);
    }
}

test "identical push handles on different transports reassemble and abort independently" {
    const t = std.testing;
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();
    var second = StreamRecorder{};

    var frame_buf: [128]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    const head = try testPushFrame(&frame_buf, &body_buf, &.{7}, "head", .{ .report = true });
    const stream = 5;
    f.push(testStreamEvent(stream, head[0..1]));
    egress.handlePush(&f.worker, second.transport(), test_realm, testStreamEvent(stream, head[0..5]));
    try t.expectEqual(2, f.worker.egress.pushes.count());

    f.push(testStreamEvent(stream, head[1..]));
    try t.expectEqual(1, f.recorder.appended);
    try t.expectEqual(0, second.appended);
    try t.expectEqual(1, f.worker.egress.sessions.liveCount());

    // A framing failure must terminate this session without waiting for the idle timer.
    const invalid = [_]u8{ 0xff, 0, 0, 0 };
    f.push(testStreamEvent(stream, &invalid));
    try t.expectEqual(0, f.worker.egress.sessions.liveCount());
    try t.expectEqual(1, f.worker.egress.pushes.count());

    egress.handlePush(&f.worker, second.transport(), test_realm, testStreamEvent(stream, head[5..]));
    try t.expectEqual(1, second.appended);
    try t.expectEqual(1, f.worker.egress.sessions.liveCount());
    try t.expectEqual(0, f.worker.egress.pushes.count());
    egress.handlePush(&f.worker, second.transport(), test_realm, testPushEvent(stream, &.{}));
    try t.expectEqual(0, f.worker.egress.sessions.liveCount());
}

test "one turn drains simultaneous replica failures and preserves a healthy push and a different transport" {
    const t = std.testing;
    var f = @import("exchange.zig").Fixture{};
    try f.init();
    defer f.deinit();
    const worker = &f.worker;
    const transport = f.server.transport();
    var other = StreamRecorder{};
    const sibling = other.transport();
    worker.conn_manager.bindDest(f.session, 7);

    var buf: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const open = try testPushFrame(&buf, &body, &.{7}, "head", .{});
    const generation: StreamHandle = 1 << 64;
    egress.handlePush(worker, transport, test_realm, testStreamEvent(generation + 1, open));
    const client_stream = f.client.stream;
    try f.client.expect(.write, client_stream, open, false);
    egress.handlePush(worker, transport, test_realm, testStreamEvent(1, open));
    const live_stream = f.client.stream;
    try f.client.expect(.write, live_stream, open, false);
    var data_buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&data_buf);
    const tail = try encoder.encodeData(.last(), "tail");
    egress.handlePush(worker, transport, test_realm, testStreamEvent(generation + 1, tail[0..2]));
    egress.handlePush(worker, transport, test_realm, testStreamEvent(generation + 5, open[0..3]));
    egress.handlePush(worker, transport, test_realm, testStreamEvent(1, tail[0..2]));
    egress.handlePush(worker, sibling, test_realm, testStreamEvent(generation + 5, open[0..3]));
    const second_replica: StreamHandle = 2 << 80;
    egress.handlePush(worker, transport, test_realm, testStreamEvent(second_replica + 1, open[0..3]));
    try t.expectEqual(5, worker.egress.pushes.count());
    try t.expectEqual(2, worker.egress.sessions.liveCount());

    const mask = @as(StreamHandle, 0xffff_ffff) << 64;
    try f.failBackends(&.{
        .{ .mask = mask, .value = generation },
        .{ .mask = mask, .value = second_replica },
    });
    try t.expectEqual(2, worker.egress.pushes.count());
    try t.expectEqual(1, worker.egress.sessions.liveCount());
    try f.client.expect(.reset, client_stream, "", false);
    try t.expect(worker.egress.pushes.get(.{ .transport = sibling.id(), .stream = generation + 5 }) != null);
    egress.handlePush(worker, transport, test_realm, testPushEvent(1, tail[2..]));
    try f.client.expect(.write, live_stream, tail, true);
    try t.expectEqual(0, worker.egress.sessions.liveCount());
    try t.expectEqual(1, worker.egress.pushes.count());
}

test "a full push buffer table rejects only new fragments, not complete frames or continuations" {
    const t = std.testing;
    var f = fixture.DeliveryFixture{};
    try f.init(1);
    defer f.deinit();

    var frame_buf: [128]u8 = undefined;
    var body_buf: [64]u8 = undefined;
    const push = try testPushFrame(&frame_buf, &body_buf, &.{7}, "msg", .{ .report = true, .eof = true });
    const limit = @import("../frame_buffers.zig").PushBuffers.max_partial_frames;
    for (0..limit) |i| {
        f.push(testStreamEvent(i * 4 + 1, push[0..3]));
    }
    f.push(testPushEvent(limit * 4 + 1, push));
    try t.expectEqual(limit, f.worker.egress.pushes.count());
    try t.expectEqual(1, f.recorder.appended);
    f.push(testStreamEvent(limit * 4 + 9, push[0..3]));
    try t.expectEqual(limit, f.worker.egress.pushes.count());
    f.push(testPushEvent(1, push[3..]));
    try t.expectEqual(limit - 1, f.worker.egress.pushes.count());
    try t.expectEqual(2, f.recorder.appended);
    f.push(testStreamEvent(limit * 4 + 5, push[0..3]));
    try t.expectEqual(limit, f.worker.egress.pushes.count());
}

test "a worker missing a DATA frame receives cancellation instead of the final chunk" {
    const t = std.testing;
    var f = fixture.DeliveryFixture{};
    try f.init(3);
    defer f.deinit();
    const router = f.coordinator.messageRouter();

    var bytes: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPushFrame(&bytes, &body, &.{7}, "head", .{});
    f.push(testStreamEvent(1, head));
    const id = (router.pop(1) orelse return error.MissingHandoff).session;
    try t.expect(id != 0);
    try t.expectEqual(id, router.pop(2).?.session);

    for (0..f.coordinator.config.message_queue_capacity) |_| {
        try router.send(1, .{ .payload = "busy", .realm = test_realm });
    }
    var encoder = codec.FrameEncoder.init(&bytes);
    const middle = try encoder.encodeData(.{}, "middle");
    f.push(testStreamEvent(1, middle));
    try t.expectEqualSlices(u8, middle, router.pop(2).?.payload);
    while (router.pop(1)) |msg| try t.expectEqualStrings("busy", msg.payload);

    const tail = try encoder.encodeData(.{ .eof = true }, "end");
    f.push(testPushEvent(1, tail));
    try t.expectEqualSlices(u8, tail, router.pop(2).?.payload);
    const cancel = router.pop(1) orelse return error.MissingAbort;
    try t.expectEqual(id, cancel.session);
    try t.expectEqual(0, cancel.payload.len);
    try t.expect(router.pop(1) == null);
    try t.expectEqual(0, f.worker.egress.sessions.liveCount());
}

fn expectWriteFailure(ctx: foundation.err.ErrorContext) void {
    std.debug.assert(ctx.raw_error == error.StreamWriteFailed);
}

test "a handed-off push releases the slot as soon as its last recipient leaves" {
    const t = std.testing;
    const End = enum { stop, revoked, closed, write_failed };
    for (std.enums.values(End)) |end| {
        var f = @import("exchange.zig").Fixture{};
        try f.init();
        defer f.deinit();
        const worker = &f.worker;
        worker.conn_manager.bindDest(f.session, 7);
        const id = (@as(u64, 1) << 56) | 1;
        var bytes: [128]u8 = undefined;
        var body: [64]u8 = undefined;
        const head = try testPushFrame(&bytes, &body, &.{7}, "head", .{});
        egress.deliverHandoff(worker, test_realm, id, head);
        try f.client.expect(.write, 1, head, false);
        try t.expectEqual(1, worker.egress.sessions.liveCount());
        var encoder = codec.FrameEncoder.init(&bytes);
        switch (end) {
            .stop => f.handler.control(f.session, 1, .stop),
            .revoked => @import("../lifecycle.zig").revokeAdmission(worker, worker.conn_manager.getByHandle(f.session).?, .admission_expired),
            .closed => f.handler.closed(f.session),
            .write_failed => {
                f.client.fail_next_write = true;
                foundation.err.setHandler(expectWriteFailure);
                defer foundation.err.setHandler(null);
                egress.deliverHandoff(worker, test_realm, id, try encoder.encodeData(.{}, "chunk"));
            },
        }
        if (end != .closed) try f.client.expect(.reset, 1, "", false);
        try t.expectEqual(0, worker.egress.sessions.liveCount());
        egress.deliverHandoff(worker, test_realm, id, try encoder.encodeData(.last(), "tail"));
        egress.deliverHandoff(worker, test_realm, id, "");
        try f.client.quiet();
    }
}

test "a missed local push chunk resets only the failed recipient and excludes it from EOF" {
    const exchange = @import("exchange.zig");
    var f = exchange.Fixture{};
    try f.init();
    defer f.deinit();
    var failed = exchange.Trace{};
    const other = try f.handler.accept(failed.session(), null);
    f.worker.conn_manager.bindDest(f.session, 7);
    f.worker.conn_manager.bindDest(other, 7);
    const transport = f.server.transport();

    var bytes: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPushFrame(&bytes, &body, &.{7}, "head", .{});
    egress.handlePush(&f.worker, transport, test_realm, testStreamEvent(1, head));
    try f.client.expect(.write, 1, head, false);
    try failed.expect(.write, 1, head, false);

    var encoder = codec.FrameEncoder.init(&bytes);
    const middle = try encoder.encodeData(.{}, "middle");
    failed.fail_next_write = true;
    {
        foundation.err.setHandler(expectWriteFailure);
        defer foundation.err.setHandler(null);
        egress.handlePush(&f.worker, transport, test_realm, testStreamEvent(1, middle));
    }
    try f.client.expect(.write, 1, middle, false);
    try failed.expect(.reset, 1, "", false);

    const tail = try encoder.encodeData(.{ .eof = true }, "end");
    egress.handlePush(&f.worker, transport, test_realm, testPushEvent(1, tail));
    try f.client.expect(.write, 1, tail, true);
    try failed.quiet();
}

test "renewal keeps a live push but a new admission cannot inherit its remaining frames" {
    const exchange = @import("exchange.zig");
    const lifecycle = @import("../lifecycle.zig");
    const Change = enum { expired, reauthenticated, replaced };
    for (std.enums.values(Change)) |change| {
        var f = exchange.Fixture{};
        try f.init();
        defer f.deinit();
        var sibling = exchange.Trace{};
        const other = try f.handler.accept(sibling.session(), null);
        const ctx = f.context();
        const grant = protocol.body.AuthGrant{ .dest_id = 7, .ttl_seconds = 60 };
        lifecycle.admit(&f.worker, ctx, grant);
        f.worker.conn_manager.bindDest(other, 7);
        const transport = f.server.transport();
        var buf: [128]u8 = undefined;
        var body: [64]u8 = undefined;
        const head = try testPushFrame(&buf, &body, &.{7}, "head", .{});
        egress.handlePush(&f.worker, transport, test_realm, testStreamEvent(1, head));
        try f.client.expect(.write, 1, head, false);
        try sibling.expect(.write, 1, head, false);

        lifecycle.admit(&f.worker, ctx, grant);
        try f.client.quiet();
        if (change != .replaced) ctx.auth_expires_at = 1;
        if (change != .expired) {
            lifecycle.admit(&f.worker, ctx, .{ .dest_id = if (change == .replaced) 9 else 7, .ttl_seconds = 60 });
            try f.client.expect(.reset, 1, "", false);
        }
        var encoder = codec.FrameEncoder.init(&buf);
        const tail = try encoder.encodeData(.last(), "tail");
        egress.handlePush(&f.worker, transport, test_realm, testPushEvent(1, tail));
        try sibling.expect(.write, 1, tail, true);
        if (change == .expired) try f.client.expect(.reset, 1, "", false);
        try f.client.quiet();
        try std.testing.expectEqual(0, f.worker.egress.sessions.liveCount());
    }
}

test "STOP detaches only the matching recipient of a streaming push" {
    const exchange = @import("exchange.zig");
    var f = exchange.Fixture{};
    try f.init();
    defer f.deinit();
    var sibling = exchange.Trace{};
    const other = try f.handler.accept(sibling.session(), null);
    f.worker.conn_manager.bindDest(f.session, 7);
    f.worker.conn_manager.bindDest(other, 7);
    const transport = f.server.transport();

    var bytes: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPushFrame(&bytes, &body, &.{7}, "head", .{});
    egress.handlePush(&f.worker, transport, test_realm, testStreamEvent(1, head));
    try f.client.expect(.write, 1, head, false);
    try sibling.expect(.write, 1, head, false);
    f.handler.control(f.session, 1, .stop);
    try f.client.expect(.reset, 1, "", false);
    f.handler.control(f.session, 1, .stop);

    var encoder = codec.FrameEncoder.init(&bytes);
    const tail = try encoder.encodeData(.last(), "end");
    egress.handlePush(&f.worker, transport, test_realm, testPushEvent(1, tail));
    try sibling.expect(.write, 1, tail, true);
    f.handler.control(other, 1, .stop);
    try sibling.quiet();
    try f.client.quiet();
    try std.testing.expectEqual(0, f.worker.egress.sessions.liveCount());
}

test "backend EOF suppresses a second OPEN in the same batch and until FIN" {
    const t = std.testing;
    var f = @import("exchange.zig").Fixture{};
    try f.init();
    defer f.deinit();
    const worker = &f.worker;
    const transport = f.server.transport();
    worker.conn_manager.bindDest(f.session, 7);
    var buf: [256]u8 = undefined;
    var body: [64]u8 = undefined;
    const push = try testPushFrame(buf[0..128], &body, &.{7}, "once", .last());
    @memcpy(buf[push.len..][0..push.len], push);
    // The first OPEN straddles callbacks and the second is already complete.
    egress.handlePush(worker, transport, test_realm, testStreamEvent(1, push[0..2]));
    egress.handlePush(worker, transport, test_realm, testStreamEvent(1, buf[2 .. 2 * push.len]));
    try f.client.expect(.write, 1, push, true);
    try t.expectEqual(0, worker.egress.pushes.count());
    try t.expectEqual(1, worker.egress.waiting_fin.count());
    egress.handlePush(worker, transport, test_realm, testStreamEvent(1, push));
    egress.handlePush(worker, transport, test_realm, testPushEvent(1, push));
    try f.client.quiet();
    try t.expectEqual(0, worker.egress.waiting_fin.count());

    // A streaming EOF has the same terminal semantics as a one-shot OPEN.
    var head_buf: [128]u8 = undefined;
    const head = try testPushFrame(&head_buf, &body, &.{7}, "head", .{});
    egress.handlePush(worker, transport, test_realm, testStreamEvent(5, head));
    try f.client.expect(.write, 5, head, false);
    var tail_buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&tail_buf);
    const tail = try encoder.encodeData(.last(), "tail");
    @memcpy(tail_buf[tail.len..][0..push.len], push);
    egress.handlePush(worker, transport, test_realm, testStreamEvent(5, tail_buf[0 .. tail.len + push.len]));
    try f.client.expect(.write, 5, tail, true);
    egress.handlePush(worker, transport, test_realm, testPushEvent(5, push));
    try f.client.quiet();
    try f.server.sent.quiet();
    try t.expectEqual(0, worker.egress.sessions.liveCount());
    try t.expectEqual(0, worker.egress.waiting_fin.count());
}

const Clock = struct {
    threadlocal var now: u64 = 0;
    fn read() u64 {
        return now;
    }
};

test "idle backend pushes expire partial OPENs, partial DATA and missing FINs independently" {
    const t = std.testing;
    var f = @import("exchange.zig").Fixture{};
    try f.init();
    defer f.deinit();
    const worker = &f.worker;
    worker.nowUs = Clock.read;
    const transport = f.server.transport();
    worker.conn_manager.bindDest(f.session, 7);
    var buf: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPushFrame(&buf, &body, &.{7}, "head", .{});
    Clock.now = 1;
    egress.handlePush(worker, transport, test_realm, testStreamEvent(1, head[0..2]));
    Clock.now = 2;
    egress.handlePush(worker, transport, test_realm, testStreamEvent(5, head));
    try f.client.expect(.write, 1, head, false);
    var tail_buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&tail_buf);
    const tail = try encoder.encodeData(.last(), "tail");
    Clock.now = 3;
    egress.handlePush(worker, transport, test_realm, testStreamEvent(5, tail[0..1]));
    const done = try testPushFrame(&buf, &body, &.{7}, "done", .last());
    egress.handlePush(worker, transport, test_realm, testStreamEvent(9, done));
    try f.client.expect(.write, 5, done, true);
    try t.expectEqual(2, worker.egress.pushes.count());
    try t.expectEqual(1, worker.egress.waiting_fin.count());

    const idle = push_session.idle_timeout_us;
    egress.purgeExpiredSessions(worker, idle);
    try f.server.sent.quiet();
    egress.purgeExpiredSessions(worker, idle + 1);
    try f.server.sent.expect(.invalidate, 1, "", false);
    try t.expectEqual(1, worker.egress.pushes.count());
    try f.client.quiet();
    egress.purgeExpiredSessions(worker, idle + 2);
    try f.client.expect(.reset, 1, "", false);
    try f.server.sent.expect(.invalidate, 5, "", false);
    try t.expectEqual(0, worker.egress.pushes.count());
    try t.expectEqual(0, worker.egress.sessions.liveCount());
    egress.purgeExpiredSessions(worker, idle + 3);
    try f.server.sent.expect(.invalidate, 9, "", false);
    try t.expectEqual(0, worker.egress.waiting_fin.count());
    try f.client.quiet();
}

test "waiting for backend FIN is bounded separately and scoped by connection" {
    const t = std.testing;
    var f = @import("exchange.zig").Fixture{};
    try f.init();
    defer f.deinit();
    const worker = &f.worker;
    const transport = f.server.transport();
    worker.conn_manager.bindDest(f.session, 7);
    const generation: StreamHandle = 1 << 64;
    const limit = @import("../push_state.zig").Egress.max_waiting_fin;
    var buf: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const push = try testPushFrame(&buf, &body, &.{7}, "once", .last());
    for (0..limit) |i| {
        const id = generation + 4 * i + 1;
        egress.handlePush(worker, transport, test_realm, testStreamEvent(id, push));
        try f.client.expect(.write, 4 * i + 1, push, true);
    }
    try t.expectEqual(limit, worker.egress.waiting_fin.count());
    try t.expectEqual(0, worker.egress.pushes.count());
    egress.handlePush(worker, transport, test_realm, testStreamEvent(1, push));
    try f.server.sent.expect(.invalidate, 1, "", false);
    try f.client.quiet();
    egress.handlePush(worker, transport, test_realm, testPushEvent(5, push));
    try f.client.expect(.write, 4 * limit + 1, push, true);

    egress.abortBackendPush(worker, .{ .transport = transport.id(), .stream = generation + 1 });
    try t.expectEqual(limit - 1, worker.egress.waiting_fin.count());
    egress.handlePush(worker, transport, test_realm, testStreamEvent(9, push));
    try f.client.expect(.write, 4 * limit + 5, push, true);
    try f.failBackends(&.{.{ .mask = @as(StreamHandle, 0xffff_ffff) << 64, .value = generation }});
    try t.expectEqual(1, worker.egress.waiting_fin.count());
    egress.handlePush(worker, transport, test_realm, testPushEvent(9, &.{}));
    try t.expectEqual(0, worker.egress.waiting_fin.count());
}

test "the Worker drains an already queued push tail before expiring idle sessions" {
    const t = std.testing;
    var f = @import("exchange.zig").Fixture{};
    try f.init();
    defer f.deinit();
    const worker = &f.worker;
    Clock.now = 1;
    worker.nowUs = Clock.read;
    worker.conn_manager.bindDest(f.session, 7);
    var buf: [128]u8 = undefined;
    var body: [64]u8 = undefined;
    const head = try testPushFrame(&buf, &body, &.{7}, "head", .{});
    egress.handlePush(worker, f.server.transport(), test_realm, testStreamEvent(1, head));
    try f.client.expect(.write, 1, head, false);
    Clock.now += push_session.idle_timeout_us;
    var encoder = codec.FrameEncoder.init(&buf);
    const tail = try encoder.encodeData(.last(), "tail");
    f.server.pending = testStreamEvent(1, tail);
    f.server.pending.?.is_fin = true;
    @import("../worker.zig").finishTurn(worker, true);
    try f.client.expect(.write, 1, tail, true);
    try f.server.sent.quiet();
    try t.expectEqual(1, f.server.released);
    try t.expectEqual(0, worker.egress.sessions.liveCount());
}
