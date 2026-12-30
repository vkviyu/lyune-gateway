//! Deterministic Worker-side tests. The publisher is deliberately never started.
const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const Channel = @import("channel.zig");
const StreamHandle = @import("../transport.zig").StreamHandle;
const Transport = @import("transport.zig");
const wire = @import("wire.zig");
const Subject = wire.Subject;
const Header = protocol.frame.FrameHeader;

const test_session = "0123456789abcdef0123456789abcdef".*;

/// Hold the writer stopped so limits and FIFO ordering do not depend on scheduling.
fn testChannel(pending: *usize) Channel {
    return .{
        .client = .{
            .allocator = std.testing.allocator,
            .io = std.testing.io,
            .notify = undefined,
            .config = .{
                .name = "test",
                .servers = &.{"nats://localhost:4222"},
                .prefix = "test",
                .connect_timeout_ms = 100,
                .reconnect_wait_ms = 100,
                .idle_timeout_ms = 100,
                .max_pending_messages = 4,
                .max_pending_bytes = 256,
                .max_inflight = 2,
            },
            .inbound = .{ .session = test_session },
            .max_payload = protocol.frame.MAX_FRAME_SIZE,
        },
        .inbox = Subject.inbox("test", test_session),
        .session = test_session,
        .pending_routes = pending,
    };
}

fn testTransport(channel: *Channel) Transport {
    return .{ .channel = channel, .token = test_session, .subject = Subject.init("test.req.0.1.0", .{}) };
}

test "NATS preserves the initial resolve notification across maintenance and reconnect" {
    const Probe = @import("../testing.zig").ResolveProbe;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    ch.session = null;
    var tr = testTransport(&ch);
    defer tr.deinit();
    const backend = tr.asTransport();
    var first = Probe{};
    var second = Probe{};
    backend.resolve(first.callback());
    backend.resolve(null);
    backend.resolve(second.callback());
    try std.testing.expectEqual(0, first.count);
    try std.testing.expectEqual(1, second.count);
    try std.testing.expectEqual(error.ResolvePending, second.err.?);

    ch.session = test_session;
    tr.notifyIfReady();
    tr.lost();
    tr.notifyIfReady();
    try std.testing.expectEqual(1, first.count);
    try std.testing.expectEqual(null, first.err);
    try std.testing.expectEqual(1, second.count);
    backend.resolve(second.callback());
    try std.testing.expectEqual(2, second.count);
    try std.testing.expectEqual(null, second.err);
}

test "binding releases upload chunks exactly once and preserves FIFO and raw FIN" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.deinit();
    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .required, .{}, "head");
    const id: u64 = @intCast(try tr.sendStreamImpl(null, open, false));
    const foreign = (@as(StreamHandle, 1) << 64) | id;
    try t.expectError(error.Closed, tr.sendStreamImpl(foreign, &.{}, true));
    tr.invalidateStreamImpl(foreign);
    try t.expectEqual(1, ch.active);
    for ([_][]const u8{ "one", "two" }) |chunk| {
        const part = try encoder.encodeData(.{}, chunk);
        _ = try tr.sendStreamImpl(id, part, false);
    }
    _ = try tr.sendStreamImpl(id, &.{}, true);
    try t.expectEqual(3, ch.waiting.messages);
    try t.expectEqual(1, ch.client.tx.messages);
    const req = tr.requests.getPtr(id).?;
    const dest = Subject.init("test.in.{s}.{s}", .{ test_session, test_session });
    try req.bind(&ch, ch.inbox.response(tr.token, id), dest);
    try t.expectEqual(0, ch.waiting.messages);
    try t.expectEqual(0, ch.waiting.bytes);
    try t.expectEqual(4, ch.client.tx.messages);
    try t.expectError(error.SendFailed, req.bind(&ch, ch.inbox.response(tr.token, id), dest));
    var item = ch.client.outbound.first.?;
    try t.expectEqualStrings(tr.subject.text(), item.subject.text());
    for ([_][]const u8{ "one", "two" }) |chunk| {
        item = item.next.?;
        try t.expectEqualStrings(dest.text(), item.subject.text());
        try t.expectEqualStrings(chunk, (try protocol.codec.parseExactFrame(item.bytes)).body);
    }
    try t.expectEqual(0, item.next.?.bytes.len);
    try t.expect(item.next.?.reply != null);
    // A full producer queue must still allow local invalidation and release.
    tr.invalidateStreamImpl(id);
    try t.expectEqual(0, ch.active);
}

test "separate routes share waiting limits and never send a stale generation" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var first = testTransport(&ch);
    defer first.deinit();
    var second = testTransport(&ch);
    defer second.deinit();
    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .required, .{}, "head");
    const a = try first.sendStreamImpl(null, open, false);
    const b = try second.sendStreamImpl(null, open, false);
    try t.expectError(error.SendFailed, first.sendStreamImpl(null, open, false));
    ch.client.config.max_pending_messages = 1;
    const part = try encoder.encodeData(.{}, "data");
    _ = try first.sendStreamImpl(a, part, false);
    try t.expectError(error.SendFailed, second.sendStreamImpl(b, part, false));
    first.invalidateStreamImpl(a);
    try t.expectEqual(0, ch.waiting.bytes);
    _ = try second.sendStreamImpl(b, part, false);
    second.lost();
    try t.expectEqual(1, pending);
    try t.expectEqual(.unavailable, (try second.receiveImpl()).?.kind);
    try t.expect(try second.receiveImpl() == null);
    try t.expectEqual(0, pending);
    try t.expectEqual(0, ch.waiting.messages);
    ch.client.inbound.session = "ffffffffffffffffffffffffffffffff".*;
    try t.expectError(error.ConnectionFailed, ch.publish(first.subject, null, "late"));
    ch.client.inbound.session = null;
    try t.expectError(error.ConnectionFailed, ch.publish(first.subject, null, "offline"));
}

test "one-way completion is local and an over-budget OPEN has no side effects" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.deinit();
    var buf: [128]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .none, .{ .eof = true }, "presence");
    ch.client.config.max_pending_bytes = @intCast(open.len - 1);
    try t.expectError(error.SendFailed, tr.sendStreamImpl(null, open, true));
    try t.expectEqual(0, ch.active);
    try t.expectEqual(0, pending);
    ch.client.config.max_pending_bytes = @intCast(open.len);
    const id = try tr.sendStreamImpl(null, open, true);
    const event = (try tr.receiveImpl()).?;
    try t.expectEqual(id, event.stream_id);
    try t.expect(event.is_fin and event.data.len == 0);
    try t.expect(try tr.receiveImpl() == null);
    try t.expectEqual(0, ch.active);
    try t.expectEqual(0, pending);
}

test "STOP releases buffered FIN, keeps the response readable and is idempotent" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.deinit();
    var buf: [64]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .required, .{}, "head");
    const id = try tr.sendStreamImpl(null, open, false);
    _ = try tr.sendStreamImpl(id, &.{}, true);
    const req = tr.requests.getPtr(@intCast(id)).?;
    try t.expectEqual(1, ch.waiting.messages);
    const reply = Header.initOpen(.gateway, .{}, .none, .last(), 0);
    try t.expectError(error.SendFailed, req.acceptResponse(reply));
    try t.expect(req.stop(&ch));
    try t.expect(!req.stop(&ch));
    try t.expectEqual(0, ch.waiting.messages);
    try t.expectError(error.Closed, tr.sendStreamImpl(id, &.{}, true));
    try req.acceptResponse(reply);
    try t.expectEqual(.retire, req.completion());
}

fn trackPush(tr: *Transport, serial: usize, seen_ms: i64) !u64 {
    var id: wire.Token = undefined;
    _ = try std.fmt.bufPrint(&id, "{x:0>32}", .{serial});
    const ch = tr.channel;
    const handle = ch.nextHandle(.push);
    try ch.acquire();
    errdefer ch.release();
    try tr.pushes.streams.putNoClobber(ch.client.allocator, id, .{ .handle = handle, .seen_ms = seen_ms });
    return handle;
}

test "expiry visits mixed push ages exactly once and keeps fresh streams" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.deinit();
    ch.client.config.max_inflight = 8;
    for (0..8) |i| _ = try trackPush(&tr, i, if (i % 2 == 0) 100 else 101);
    tr.maintain(200);
    try t.expectEqual(1, pending);
    var count: usize = 0;
    while (try tr.receiveImpl()) |recv| {
        defer tr.releaseRecvImpl(recv);
        try t.expectEqual(.stream_reset, recv.kind);
        try t.expect(recv.peer_initiated);
        count += 1;
    }
    try t.expectEqual(4, count);
    try t.expectEqual(4, ch.active);
    for (tr.pushes.streams.values()) |stream| try t.expectEqual(101, stream.seen_ms);
    try t.expectEqual(0, pending);
    tr.maintain(201);
    while (try tr.receiveImpl()) |recv| tr.releaseRecvImpl(recv);
    try t.expectEqual(0, ch.active);
    try t.expectEqual(0, pending);
}

test "disconnect drains all handles before readiness in either reconnect order" {
    try exerciseReconnect(false);
    try exerciseReconnect(true);
}

fn exerciseReconnect(reconnect_first: bool) !void {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.deinit();
    const count = 1024;
    ch.client.config.max_inflight = count;
    ch.client.config.max_pending_messages = count;
    ch.client.config.max_pending_bytes = count * 64;
    var buf: [64]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .required, .last(), "head");
    for (0..count / 2) |i| {
        const id = try tr.sendStreamImpl(null, open, true);
        if (i % 2 == 0) try tr.requests.getPtr(@intCast(id)).?.acceptResponse(Header.initOpen(.service, .{}, .none, .{}, 0));
        _ = try trackPush(&tr, i, 0);
    }
    try t.expectEqual(count, ch.active);
    tr.maintain(200);
    const next_session = "ffffffffffffffffffffffffffffffff".*;
    ch.session = if (reconnect_first) next_session else null;
    ch.client.inbound.session = ch.session;
    tr.lost();
    // A connection may already be restored when the route sees the disconnect.
    var probe = @import("../testing.zig").ResolveProbe{};
    tr.resolveImpl(probe.callback());
    tr.notifyIfReady();
    try t.expectEqual(0, probe.count);
    try t.expectError(error.ConnectionFailed, tr.sendStreamImpl(null, open, true));
    var seen = std.StaticBitSet(count).initEmpty();
    while (try tr.receiveImpl()) |event| {
        defer tr.releaseRecvImpl(event);
        try t.expectEqual(0, probe.count);
        const index: usize = @intCast((event.stream_id >> 1) - 1);
        try t.expect(!seen.isSet(index));
        seen.set(index);
        try t.expectEqual(index % 2 == 1, event.peer_initiated);
        if (!event.peer_initiated and index % 4 == 2) {
            try t.expectEqual(.unavailable, event.kind);
        } else try t.expectEqual(.stream_reset, event.kind);
        try t.expect(event.is_fin);
    }
    try t.expectEqual(count, seen.count());
    if (!reconnect_first) {
        try t.expectEqual(0, probe.count);
        ch.session = next_session;
        ch.client.inbound.session = next_session;
        tr.notifyIfReady();
    }
    try t.expectEqual(1, probe.count);
    tr.notifyIfReady();
    try t.expectEqual(1, probe.count);
    try t.expectEqual(null, probe.err);
    try t.expectEqual(0, pending);
    try t.expectEqual(0, ch.active);
    try t.expectEqual(0, ch.waiting.messages);
    _ = try tr.sendStreamImpl(null, open, true);
}

test "rejected sends allocate nothing and subscription completion closes admission immediately" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    var failing = t.FailingAllocator.init(t.allocator, .{ .fail_index = 0 });
    ch.client.allocator = failing.allocator();
    defer ch.client.deinit();
    const subject = Subject.init("test.req.0.1.0", .{});
    ch.client.config.max_pending_bytes = 1;
    try t.expectError(error.SendFailed, ch.publish(subject, null, "too large"));
    ch.client.onComplete();
    try t.expectError(error.ConnectionFailed, ch.publish(subject, null, "x"));
    try t.expect(!failing.has_induced_failure);
    try t.expectEqual(0, ch.client.stats().outgoing);
    try t.expectEqual(1, ch.client.stats().rejected);
}

fn checkOneWayAdmission(allocator: std.mem.Allocator) !void {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    ch.client.allocator = allocator;
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.deinit();
    var buf: [64]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .none, .last(), "presence");

    const id = tr.sendStreamImpl(null, open, true) catch |err| {
        try t.expectEqual(0, ch.client.stats().outgoing);
        try t.expectEqual(0, ch.active);
        try t.expectEqual(0, pending);
        return err;
    };
    try t.expectEqual(1, ch.client.stats().outgoing);
    try t.expectEqual(id, (try tr.receiveImpl()).?.stream_id);
    try t.expect(try tr.receiveImpl() == null);
}

test "a rejected one-way OPEN cannot leave a publication in the writer queue" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, checkOneWayAdmission, .{});
}

test "cancelled notifications do not consume the next batch of local FINs" {
    const t = std.testing;
    var pending: usize = 0;
    var ch = testChannel(&pending);
    ch.client.config.max_inflight = 24;
    ch.client.config.max_pending_messages = 64;
    ch.client.config.max_pending_bytes = 4096;
    defer ch.client.deinit();
    var tr = testTransport(&ch);
    defer tr.deinit();
    var buf: [64]u8 = undefined;
    var encoder = protocol.codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, .{}, .none, .last(), "presence");
    for (0..40) |_| {
        const id = try tr.sendStreamImpl(null, open, true);
        tr.invalidateStreamImpl(id);
        try t.expectEqual(0, tr.completed.count());
    }
    var live = std.AutoHashMapUnmanaged(StreamHandle, void).empty;
    defer live.deinit(t.allocator);
    for (0..24) |i| {
        const id = try tr.sendStreamImpl(null, open, true);
        if (i % 3 == 1) {
            tr.invalidateStreamImpl(id);
        } else try live.putNoClobber(t.allocator, id, {});
    }
    try t.expectEqual(live.count(), tr.completed.count());
    while (try tr.receiveImpl()) |event| {
        defer tr.releaseRecvImpl(event);
        try t.expect(live.remove(event.stream_id));
        try t.expect(event.is_fin and event.data.len == 0);
    }
    try t.expectEqual(0, live.count());
    try t.expectEqual(0, pending);
    try t.expectEqual(0, ch.active);
}
