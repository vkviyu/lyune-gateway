const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const dispatch = @import("../ingress/dispatch.zig");
const codec = protocol.codec;
const test_route = @import("fixture.zig").test_route;
const Fixture = @import("exchange.zig").Fixture;

fn dispatchBytes(f: *Fixture, stream: u64, bytes: []const u8) !dispatch.FrameOutcome {
    return dispatch.dispatchFrame(&f.worker, f.context(), stream, try codec.parseExactFrame(bytes), false);
}

// 一次交换的接线回归测试。
//
// 关键不变量是"客户端一条流 = 后端一条流"：OPEN 开流，DATA 沿同一句柄追加，
// 只有 eof 才 fin。任何一环接错，后端拿到的都是拼不起来的字节流，
// 而这种错误在单元测试之外要等真实流式业务上线才会暴露。
test "one exchange rides one backend stream and finishes on eof" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();

    const client_stream: u64 = 4;
    const backend_stream = 12;
    f.server.next_stream = backend_stream;
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    const open = try encoder.encodeOpen(.service, test_route, .required, .{}, "head");
    try std.testing.expectEqual(dispatch.FrameOutcome.continue_stream, try dispatchBytes(&f, client_stream, open));
    try f.server.sent.expect(.open, backend_stream, open, false);
    try std.testing.expectEqual(backend_stream, f.context().inboundExchange(client_stream).?.input.service.key.stream);

    const middle = try encoder.encodeData(.{}, "body");
    _ = try dispatchBytes(&f, client_stream, middle);
    try f.server.sent.expect(.write, backend_stream, middle, false);

    const end = try encoder.encodeData(protocol.frame.Flags.last(), "tail");
    _ = try dispatchBytes(&f, client_stream, end);
    try f.server.sent.expect(.write, backend_stream, end, true);

    // eof 之后句柄就该丢掉（后端流已 fin），但条目留着当"这条流用过了"的凭据；
    // 回程映射也要留着等后端响应，且只登记一次。
    const finished = f.context().inboundExchange(client_stream).?;
    try std.testing.expect(finished.input == .complete);
    try f.expectRoutes(1);
}

// eof 之后这条流上又来帧：无歧义的编码器错误，必须关整条连接。
test "a frame after eof closes the connection" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    // 一次性交换：OPEN 直接带 eof，开流并 fin。
    const once = try encoder.encodeOpen(.service, test_route, .required, protocol.frame.Flags.last(), "only");
    _ = try dispatchBytes(&f, 4, once);
    try f.server.sent.expect(.open, 0, once, true);

    const extra = try encoder.encodeData(.{}, "after-eof");
    try std.testing.expectEqual(dispatch.FrameOutcome.close_connection, try dispatchBytes(&f, 4, extra));
}

// 一条流上两次 OPEN：放行会让同一条客户端流挂两条后端流，响应交错回来无法区分。
test "a second OPEN on a live stream closes the connection" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    const first = try encoder.encodeOpen(.service, test_route, .required, .{}, "head");
    _ = try dispatchBytes(&f, 4, first);
    try f.server.sent.expect(.open, 0, first, false);

    const second = try encoder.encodeOpen(.service, test_route, .required, .{}, "again");
    try std.testing.expectEqual(dispatch.FrameOutcome.close_connection, try dispatchBytes(&f, 4, second));
    try f.server.sent.quiet();
}

// 客户端寻址 .peer / .multicast 是越权：可靠广播必须经过后端，
// 否则落库、反垃圾、定序这些业务逻辑全被绕过。
test "a client may not address peers or multicast groups" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    inline for ([_]protocol.frame.DestKind{ .peer, .multicast }, 0..) |dest, i| {
        const frame_data = try encoder.encodeOpen(dest, test_route, .required, protocol.frame.Flags.last(), "blast");
        try std.testing.expectEqual(dispatch.FrameOutcome.close_connection, try dispatchBytes(&f, 4 + i * 4, frame_data));
    }
    try f.server.sent.quiet();
}

// 查不到交换的 DATA 帧只能丢弃，不能升级为协议违规。
//
// 网关分不清"客户端真的先发了 DATA"和"这次交换刚被业务级理由拒掉、条目没留"，
// 而后者在正常运行中就会发生（客户端收到错误帧时后面的分片早在路上）。
// 升级会让一次配额拒绝顺带杀掉整条连接。
test "FIN without OPEN resets only the empty or DATA-only stream" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const orphan = try encoder.encodeData(.{}, "orphan");

    f.handler.streamData(f.session, 8, orphan, false);
    try f.client.quiet();
    for ([_]u64{ 0, 8 }) |id| {
        f.handler.streamData(f.session, id, "", true);
        try f.client.expect(.reset, id, "", false);
        f.handler.control(f.session, id, .stop);
    }
    f.handler.streamData(f.session, 12, orphan, true);
    try f.client.expect(.reset, 12, "", false);
    try std.testing.expectEqual(0, f.context().spills.count());
    try f.server.sent.quiet();
    try std.testing.expect(f.context().inboundExchange(8) == null);
    try f.expectRoutes(0);
}

// 控制交换（`.gateway`）就地处理，不碰后端，但仍要留下交换记录。
//
// 记录是必要的：没有它，客户端可以在一条流上塞两个 auth_request。
test "a control exchange is handled locally and still leaves a record" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const heartbeat = try encoder.encodeControlFrame(.heartbeat, &.{});

    try std.testing.expectEqual(dispatch.FrameOutcome.continue_stream, try dispatchBytes(&f, 4, heartbeat));
    try f.server.sent.quiet();
    try f.client.expect(.write, 4, try encoder.encodeControlReply(.heartbeat_ack, &.{}), true);
    try std.testing.expect(f.context().inboundExchange(4).?.input == .complete);

    // 同一条流上再来一个控制交换必须被判违规。
    const again = try encoder.encodeControlFrame(.heartbeat, &.{});
    try std.testing.expectEqual(dispatch.FrameOutcome.close_connection, try dispatchBytes(&f, 4, again));
}

// 路由不存在是业务失败：回错误帧，连接与其他流不受影响，也不留交换条目。
test "an unknown route fails the exchange without touching the connection" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const stray = try encoder.encodeOpen(.service, .init(0x99, 0x99), .required, protocol.frame.Flags.last(), "nowhere");

    try std.testing.expectEqual(dispatch.FrameOutcome.refused, try dispatchBytes(&f, 4, stray));
    try f.client.expect(.write, 4, try encoder.encodeControlReply(.gateway_error, "route not found"), true);
    try std.testing.expect(f.context().inboundExchange(4) == null);
    const retry = try encoder.encodeOpen(.service, test_route, .required, .last(), "valid");
    try std.testing.expectEqual(dispatch.FrameOutcome.stop_stream, try dispatchBytes(&f, 4, retry));
    try f.server.sent.quiet();
    try std.testing.expectEqual(dispatch.FrameOutcome.continue_stream, try dispatchBytes(&f, 8, retry));
    try f.server.sent.expect(.open, 0, retry, true);
}
