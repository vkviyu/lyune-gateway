const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const BackendTransport = backend.BackendTransport;
const TransportRegistry = backend.TransportRegistry;
const RouteId = backend.RouteId;
const dispatch = @import("../ingress/dispatch.zig");
const codec = protocol.codec;

const fixture = @import("fixture.zig");
const StreamRecorder = fixture.StreamRecorder;
const testWorker = fixture.testWorker;
const testCoordinator = fixture.testCoordinator;
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;
const test_scope = fixture.test_scope;
const testDetachedContext = fixture.testDetachedContext;

// 一次交换的接线回归测试。
//
// 关键不变量是"客户端一条流 = 后端一条流"：OPEN 开流，DATA 沿同一句柄追加，
// 只有 eof 才 fin。任何一环接错，后端拿到的都是拼不起来的字节流，
// 而这种错误在单元测试之外要等真实流式业务上线才会暴露。
test "one exchange rides one backend stream and finishes on eof" {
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

    // 伪造连接上下文：本用例只走上行转发，不会解引用这个句柄。
    var ctx = testDetachedContext(allocator, 0x1000, test_realm);
    defer ctx.deinit();

    const client_stream: u64 = 4;
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    const open = try encoder.encodeOpen(.service, test_route, .required, .{}, "head");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, client_stream, try codec.parseExactFrame(open)),
    );
    try std.testing.expectEqual(@as(usize, 1), recorder.opened);
    try std.testing.expectEqual(@as(usize, 0), recorder.fins);
    try std.testing.expectEqual(StreamRecorder.opened_handle, ctx.inboundExchange(client_stream).?.backend.?.key.stream);

    const middle = try encoder.encodeData(.{}, "body");
    _ = dispatch.dispatchFrame(&worker, &ctx, client_stream, try codec.parseExactFrame(middle));
    try std.testing.expectEqual(@as(usize, 1), recorder.opened);
    try std.testing.expectEqual(@as(usize, 1), recorder.appended);
    try std.testing.expectEqual(@as(?u64, StreamRecorder.opened_handle), recorder.last_handle);
    try std.testing.expectEqual(@as(usize, 0), recorder.fins);

    const end = try encoder.encodeData(protocol.frame.Flags.last(), "tail");
    _ = dispatch.dispatchFrame(&worker, &ctx, client_stream, try codec.parseExactFrame(end));
    try std.testing.expectEqual(@as(usize, 2), recorder.appended);
    try std.testing.expectEqual(@as(usize, 1), recorder.fins);

    // eof 之后句柄就该丢掉（后端流已 fin），但条目留着当"这条流用过了"的凭据；
    // 回程映射也要留着等后端响应，且只登记一次。
    const finished = ctx.inboundExchange(client_stream).?;
    try std.testing.expect(finished.input_complete);
    try std.testing.expect(finished.backend == null);
    try std.testing.expectEqual(@as(u32, 1), worker.inflight.routeCount());
}

// eof 之后这条流上又来帧：无歧义的编码器错误，必须关整条连接。
test "a frame after eof closes the connection" {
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

    var ctx = testDetachedContext(allocator, 0x1000, test_realm);
    defer ctx.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    // 一次性交换：OPEN 直接带 eof，开流并 fin。
    const once = try encoder.encodeOpen(.service, test_route, .required, protocol.frame.Flags.last(), "only");
    _ = dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(once));
    try std.testing.expectEqual(@as(usize, 1), recorder.opened);
    try std.testing.expectEqual(@as(usize, 1), recorder.fins);

    const extra = try encoder.encodeData(.{}, "after-eof");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.close_connection,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(extra)),
    );
}

// 一条流上两次 OPEN：放行会让同一条客户端流挂两条后端流，响应交错回来无法区分。
test "a second OPEN on a live stream closes the connection" {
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

    var ctx = testDetachedContext(allocator, 0x1000, test_realm);
    defer ctx.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    const first = try encoder.encodeOpen(.service, test_route, .required, .{}, "head");
    _ = dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(first));
    try std.testing.expectEqual(@as(usize, 1), recorder.opened);

    const second = try encoder.encodeOpen(.service, test_route, .required, .{}, "again");
    try std.testing.expectEqual(
        dispatch.FrameOutcome.close_connection,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(second)),
    );
    // 第二次 OPEN 不得开出第二条后端流。
    try std.testing.expectEqual(@as(usize, 1), recorder.opened);
}

// 客户端寻址 .peer / .multicast 是越权：可靠广播必须经过后端，
// 否则落库、反垃圾、定序这些业务逻辑全被绕过。
test "a client may not address peers or multicast groups" {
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

    var ctx = testDetachedContext(allocator, 0x1000, test_realm);
    defer ctx.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);

    inline for ([_]protocol.frame.DestKind{ .peer, .multicast }, 0..) |dest, i| {
        const frame_data = try encoder.encodeOpen(dest, test_route, .required, protocol.frame.Flags.last(), "blast");
        try std.testing.expectEqual(
            dispatch.FrameOutcome.close_connection,
            dispatch.dispatchFrame(&worker, &ctx, 4 + i * 4, try codec.parseExactFrame(frame_data)),
        );
    }
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);
}

// 查不到交换的 DATA 帧只能丢弃，不能升级为协议违规。
//
// 网关分不清"客户端真的先发了 DATA"和"这次交换刚被业务级理由拒掉、条目没留"，
// 而后者在正常运行中就会发生（客户端收到错误帧时后面的分片早在路上）。
// 升级会让一次配额拒绝顺带杀掉整条连接。
test "a DATA frame with no live exchange is dropped, not escalated" {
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

    var ctx = testDetachedContext(allocator, 0x1000, test_realm);
    defer ctx.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const orphan = try encoder.encodeData(.{}, "orphan");

    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, 8, try codec.parseExactFrame(orphan)),
    );
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);
    try std.testing.expectEqual(@as(usize, 0), recorder.appended);
    try std.testing.expect(ctx.inboundExchange(8) == null);
    try std.testing.expectEqual(@as(u32, 0), worker.inflight.routeCount());
}

// 控制交换（`.gateway`）就地处理，不碰后端，但仍要留下交换记录。
//
// 记录是必要的：没有它，客户端可以在一条流上塞两个 auth_request。
test "a control exchange is handled locally and still leaves a record" {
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

    var ctx = testDetachedContext(allocator, 0x1000, test_realm);
    defer ctx.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const heartbeat = try encoder.encodeHeartbeat();

    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(heartbeat)),
    );
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);
    try std.testing.expect(ctx.inboundExchange(4).?.input_complete);
    try std.testing.expect(ctx.inboundExchange(4).?.backend == null);

    // 同一条流上再来一个控制交换必须被判违规。
    const again = try encoder.encodeHeartbeat();
    try std.testing.expectEqual(
        dispatch.FrameOutcome.close_connection,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(again)),
    );
}

// 路由不存在是业务失败：回错误帧，连接与其他流不受影响，也不留交换条目。
test "an unknown route fails the exchange without touching the connection" {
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

    var ctx = testDetachedContext(allocator, 0x1000, test_realm);
    defer ctx.deinit();

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const stray = try encoder.encodeOpen(.service, RouteId.init(0x99, 0x99), .required, protocol.frame.Flags.last(), "nowhere");

    try std.testing.expectEqual(
        dispatch.FrameOutcome.continue_stream,
        dispatch.dispatchFrame(&worker, &ctx, 4, try codec.parseExactFrame(stray)),
    );
    try std.testing.expectEqual(@as(usize, 0), recorder.opened);
    // 不留条目：后续分片会走"查不到交换"那条丢弃路径，而不是被判违规。
    try std.testing.expect(ctx.inboundExchange(4) == null);
}
