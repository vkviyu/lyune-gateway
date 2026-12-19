const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const quic = @import("../../quic/mod.zig");
const QUICConnection = quic.connection.Connection;
const TransportRegistry = backend.TransportRegistry;
const channels = @import("../ingress/channels.zig");
const codec = protocol.codec;
const bindings = @import("../bindings.zig");

const fixture = @import("fixture.zig");
const testWorker = fixture.testWorker;
const testCoordinator = fixture.testCoordinator;
const testCoordinatorWithWorkers = fixture.testCoordinatorWithWorkers;
const test_realm = fixture.test_realm;

// 通道绑定的授权判据是"后端已经把你放进那个组"（设计文档 §6.1）。
//
// 这条锁住的是权限模型本身：客户端不能靠自称获得往任意组发状态包的能力。放开它就等于
// 给了 §5.4 明确禁止的那条通路一个不可靠版本——绕过后端的反垃圾与定序直接骚扰他人。
test "binding a datagram channel is refused unless the backend put you in that group" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var registry = TransportRegistry.init(allocator);
    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();
    _ = &registry;

    const ctx = try worker.conn_manager.addSession(quic.session.init(@ptrFromInt(0x1000)), test_realm);
    ctx.authenticated = true;

    var frame_buf: [128]u8 = undefined;
    var body_buf: [16]u8 = undefined;
    const body_len = try protocol.body.ChannelBinding.encode(&body_buf, 2, 777);
    var encoder = codec.FrameEncoder.init(&frame_buf);
    const bind = try encoder.encodeControlFrame(.bind_channel, body_buf[0..body_len]);
    const parsed = try codec.parseExactFrame(bind);

    // 没进过组 → 绑定被拒。
    try std.testing.expectEqual(channels.BindOutcome.not_a_member, channels.resolveBind(&worker, ctx, parsed));
    try std.testing.expect(ctx.channelGroup(2) == null);

    // 后端把它放进 777（这是唯一能建立成员关系的路径），再绑就通了。
    try worker.conn_manager.joinGroup(ctx.session_handle, 777);
    try std.testing.expectEqual(channels.BindOutcome.bound, channels.resolveBind(&worker, ctx, parsed));
    try std.testing.expectEqual(@as(u64, 777), ctx.channelGroup(2).?);

    // 组标识变了但连接没进那个组 → 依旧被拒，而已有的绑定不受影响。
    const other_len = try protocol.body.ChannelBinding.encode(&body_buf, 5, 888);
    var other_encoder = codec.FrameEncoder.init(&frame_buf);
    const other = try other_encoder.encodeControlFrame(.bind_channel, body_buf[0..other_len]);
    try std.testing.expectEqual(
        channels.BindOutcome.not_a_member,
        channels.resolveBind(&worker, ctx, try codec.parseExactFrame(other)),
    );
    try std.testing.expect(ctx.channelGroup(5) == null);
    try std.testing.expectEqual(@as(u64, 777), ctx.channelGroup(2).?);
}

// 上行 datagram 的每一种拒绝都必须被计数。
//
// 逐包路径上不能记日志（60Hz × N 个玩家会把磁盘写满），所以计数器是这条路径**唯一**的
// 可观测手段。少了它，"某些玩家偶发卡顿"就没有任何入手点。
test "every rejected datagram is counted instead of vanishing" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinator(allocator);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var registry = TransportRegistry.init(allocator);
    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();
    _ = &registry;

    var conn = QUICConnection{ .inner = @ptrFromInt(0x2000) };

    // 1. 连接不在管理器里（drain 期间刚被拒的连接）。
    bindings.handleDatagram(&worker, &conn, &[_]u8{ 0x02, 0x01 });
    try std.testing.expectEqual(@as(u64, 1), worker.datagrams_in);
    try std.testing.expectEqual(@as(u64, 1), worker.datagrams_dropped);

    const ctx = try worker.conn_manager.addSession(quic.session.init(conn.inner), test_realm);
    ctx.authenticated = true;

    // 2. 通道没绑：客户端抢跑，或者绑定已被吊销。
    bindings.handleDatagram(&worker, &conn, &[_]u8{ 0x02, 0x01 });
    try std.testing.expectEqual(@as(u64, 2), worker.datagrams_dropped);

    // 3. 头畸形（第一个字节不是 DATAGRAM）——很可能是有人把流帧塞进了不可靠通路。
    bindings.handleDatagram(&worker, &conn, &[_]u8{ 0x00, 0x01 });
    try std.testing.expectEqual(@as(u64, 3), worker.datagrams_dropped);

    // 4. 短于 2 字节头。
    bindings.handleDatagram(&worker, &conn, &[_]u8{0x02});
    try std.testing.expectEqual(@as(u64, 4), worker.datagrams_dropped);
    try std.testing.expectEqual(@as(u64, 4), worker.datagrams_in);
}

// 不可靠组播必须走遍所有位置，和一次性 `.multicast` 完全同一套选路。
//
// 这条锁住的是"标志位跟着帧走"这个设计的收益：客户端上行的 datagram 被重编成一个带
// `unreliable` 的 `.multicast` 帧之后，跨 Worker、跨节点的转投一行代码都不用改。
// 反过来说，如果哪天有人为不可靠通路另写一条选路，这条用例会先失败。
test "an uplink datagram fans out through the same routing as a reliable multicast" {
    const allocator = std.testing.allocator;

    var coordinator = try testCoordinatorWithWorkers(allocator, 2);
    defer coordinator.deinit();
    try coordinator.start();
    defer coordinator.stop();

    var registry = TransportRegistry.init(allocator);
    var worker = try testWorker(allocator, &coordinator, registry);
    defer worker.deinit();
    _ = &registry;

    var conn = QUICConnection{ .inner = @ptrFromInt(0x3000) };
    const ctx = try worker.conn_manager.addSession(quic.session.init(conn.inner), test_realm);
    ctx.authenticated = true;
    try worker.conn_manager.joinGroup(ctx.session_handle, 555);
    ctx.bindChannel(1, 555);

    bindings.handleDatagram(&worker, &conn, &[_]u8{ 0x02, 0x01, 'x', 'y' });
    try std.testing.expectEqual(@as(u64, 0), worker.datagrams_dropped);

    // 同机另一个 Worker 收到了一条应用消息，而它是一个带 unreliable 的 `.multicast` 帧。
    const handed = coordinator.messageRouter().pop(1).?;
    try std.testing.expectEqual(test_realm, handed.realm);
    // 会话号必须是 0：不可靠投递是一次性的，不是流式会话。
    try std.testing.expectEqual(@as(u64, 0), handed.session);

    const parsed = try codec.parseExactFrame(handed.bytes());
    try std.testing.expectEqual(protocol.frame.DestKind.multicast, parsed.header.dest_kind);
    try std.testing.expect(parsed.header.flags.unreliable);
    try std.testing.expect(parsed.header.isLast());

    // body = 单个组标识 + 原始负载，负载一个字节都没被改动。
    const list = try protocol.body.TargetList.decode(parsed.body);
    try std.testing.expectEqual(@as(u16, 1), list.count);
    try std.testing.expectEqual(@as(u64, 555), list.get(0));
    try std.testing.expectEqualStrings("xy", parsed.body[list.prefixLen()..]);
}
