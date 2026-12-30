const std = @import("std");
const Client = @import("client.zig").Client;
const envelope = @import("../wss/mod.zig").envelope;
const codec = @import("../protocol/mod.zig").codec;
const events = @import("events.zig");

fn feed(client: *Client, r: envelope.Record) !void {
    var buffer: [256]u8 = undefined;
    try client.feed(try envelope.encode(&buffer, r));
}

test "fragmented responses and push remain associated with their bidi streams" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    const first = try c.request(.service, .init(1, 2), .required, "first");
    const second = try c.request(.service, .init(1, 2), .none, "second");
    var scratch: [80]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const open = try enc.encodeOpen(.service, .init(1, 2), .required, .{}, "hello");
    try feed(&c, .{ .record_type = .stream, .stream_id = first, .payload = open[0..3] });
    try feed(&c, .{ .record_type = .stream, .stream_id = second, .fin = true });
    try feed(&c, .{ .record_type = .stream, .stream_id = first, .payload = open[3..] });
    const push = try enc.encodeOpen(.peer, .{}, .none, .last(), "\x00\x00push");
    try feed(&c, .{ .record_type = .stream, .stream_id = 1, .payload = push, .fin = true });
    const data = try enc.encodeData(.last(), " world");
    try feed(&c, .{ .record_type = .stream, .stream_id = first, .payload = data });
    try feed(&c, .{ .record_type = .stream, .stream_id = first, .fin = true });
    // Consume both outbound frames before observing the responses.
    c.pop();
    c.pop();
    try std.testing.expectEqual(events.Kind.accepted, c.peek().?.kind);
    try std.testing.expectEqual(second, c.peek().?.id);
    c.pop();
    try std.testing.expectEqual(events.Kind.push, c.peek().?.kind);
    try std.testing.expectEqualStrings("push", c.peek().?.data);
    c.pop();
    const ack = try envelope.decode(c.peek().?.data);
    try std.testing.expect(ack.fin and ack.stream_id == 1 and ack.payload.len == 0);
    c.pop();
    try std.testing.expectEqualStrings("hello world", c.peek().?.data);
    try std.testing.expectEqual(first, c.peek().?.id);
    try std.testing.expectEqual(0, c.session.streams.count());
}

test "cancel frees one request, late FIN is ignored and STOP preserves the other response" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    const a = try c.request(.service, .{}, .required, "a");
    const b = try c.request(.service, .{}, .none, "b");
    try c.cancel(a);
    try feed(&c, .{ .record_type = .stream, .stream_id = a, .fin = true });
    try feed(&c, .{ .record_type = .stop, .stream_id = b, .app_error_code = 17 });
    for (0..3) |_| c.pop();
    const reset = try envelope.decode(c.peek().?.data);
    c.pop();
    try std.testing.expectEqual(envelope.RecordType.reset, reset.record_type);
    try std.testing.expectEqual(17, reset.app_error_code);
    var scratch: [80]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const refused = try enc.encodeControlFrame(.gateway_error, "busy");
    try feed(&c, .{ .record_type = .stream, .stream_id = b, .fin = true, .payload = refused });
    try std.testing.expectEqual(events.Kind.rejected, c.peek().?.kind);
    try std.testing.expectEqualStrings("busy", c.peek().?.data);
    try std.testing.expectEqual(0, c.session.streams.count());
}

test "incomplete required response and response after EOF cannot be delivered" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    const a = try c.request(.service, .{}, .required, "");
    try std.testing.expectError(error.MissingOpen, feed(&c, .{ .record_type = .stream, .stream_id = a, .fin = true }));
    const b = try c.request(.service, .{}, .required, "");
    var scratch: [80]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const done = try enc.encodeOpen(.service, .{}, .required, .last(), "x");
    try feed(&c, .{ .record_type = .stream, .stream_id = b, .payload = done });
    try std.testing.expectError(error.UnexpectedFrame, feed(&c, .{ .record_type = .stream, .stream_id = b, .payload = done, .fin = true }));
    try std.testing.expectEqual(2, c.session.events.count);
}

test "a terminal failure preserves the first cause and queued events" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    try std.testing.expect(try c.poll());
    const id = try c.request(.service, .{}, .required, "hello");
    try feed(&c, .{ .record_type = .reset, .stream_id = id, .app_error_code = 41 });
    c.fail(error.InvalidStreamId);
    c.fail(error.ConnectionClosed);
    try std.testing.expectError(error.InvalidStreamId, c.poll());
    try std.testing.expectError(error.InvalidStreamId, c.request(.service, .{}, .required, "x"));
    try std.testing.expectEqual(events.Kind.wire, c.peek().?.kind);
    c.pop();
    try std.testing.expectEqual(events.Kind.reset, c.peek().?.kind);
    try std.testing.expectEqual(41, c.peek().?.code);
    c.pop();
    try std.testing.expect(c.peek() == null);
}

test "backpressure rolls back the request and a drained queue can be reused" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    for (0..events.Queue.capacity) |_| try c.sendDatagram(0, "status");
    try std.testing.expectError(error.EventQueueFull, c.request(.service, .{}, .required, "x"));
    try std.testing.expectEqual(0, c.session.streams.count());
    c.pop();
    const id = try c.request(.service, .{}, .required, "x");
    for (1..events.Queue.capacity) |_| c.pop();
    try std.testing.expectEqual(id, c.peek().?.id);
    try std.testing.expectEqual(events.Kind.wire, c.peek().?.kind);
}

test "a stopped push is delivered once without an extra FIN" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    var scratch: [64]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const push = try enc.encodeOpen(.peer, .{}, .none, .last(), "\x00\x00event");
    try feed(&c, .{ .record_type = .stream, .stream_id = 1, .payload = push });
    try feed(&c, .{ .record_type = .stop, .stream_id = 1, .app_error_code = 5 });
    try feed(&c, .{ .record_type = .stream, .stream_id = 1, .fin = true });
    const reset = try envelope.decode(c.peek().?.data);
    try std.testing.expectEqual(envelope.RecordType.reset, reset.record_type);
    c.pop();
    try std.testing.expectEqualStrings("event", c.peek().?.data);
    c.pop();
    try std.testing.expect(c.peek() == null);
}

test "incremental replies wait for transport FIN only for the last chunk and allow late upload" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    const id = try c.openStream(.init(1, 2), .required, "first", false);
    const open = try envelope.decode(c.peek().?.data);
    try std.testing.expect(!open.fin);
    try std.testing.expect(!(try codec.parseExactFrame(open.payload)).header.isLast());
    c.pop();

    var scratch: [96]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const head = try enc.encodeOpen(.service, .init(1, 2), .none, .{}, "start");
    for (head) |b| try feed(&c, .{ .record_type = .stream, .stream_id = id, .payload = &.{b} });
    try std.testing.expectEqual(events.Kind.chunk, c.peek().?.kind);
    try std.testing.expectEqualStrings("start", c.peek().?.data);
    c.pop();
    const end = try enc.encodeData(.last(), "end");
    try feed(&c, .{ .record_type = .stream, .stream_id = id, .payload = end });
    try std.testing.expect(c.peek() == null);
    try feed(&c, .{ .record_type = .stream, .stream_id = id, .fin = true });
    try std.testing.expectEqual(events.Kind.stream_end, c.peek().?.kind);
    try std.testing.expectEqualStrings("end", c.peek().?.data);
    c.pop();

    try c.writeStream(id, "late", true);
    const sent = try envelope.decode(c.peek().?.data);
    try std.testing.expect(sent.fin);
    const tail = try codec.parseExactFrame(sent.payload);
    try std.testing.expect(tail.header.isLast());
    try std.testing.expectEqualStrings("late", tail.body);
    try std.testing.expectEqual(0, c.session.streams.count());
    try std.testing.expectError(error.UnknownStream, c.writeStream(id, "extra", true));
}

test "STOP closes an active upload but preserves its reply" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    const id = try c.openStream(.{}, .required, "", false);
    c.pop();
    try feed(&c, .{ .record_type = .stop, .stream_id = id, .app_error_code = 77 });
    try std.testing.expectEqual(events.Kind.stopped, c.peek().?.kind);
    try std.testing.expectEqual(77, c.peek().?.code);
    c.pop();
    try std.testing.expectEqual(envelope.RecordType.reset, (try envelope.decode(c.peek().?.data)).record_type);
    c.pop();
    try std.testing.expectError(error.UploadStopped, c.writeStream(id, "more", true));
    var scratch: [32]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const reply = try enc.encodeOpen(.service, .{}, .none, .last(), "reply");
    try feed(&c, .{ .record_type = .stream, .stream_id = id, .payload = reply, .fin = true });
    try std.testing.expectEqual(events.Kind.stream_end, c.peek().?.kind);
    try std.testing.expectEqualStrings("reply", c.peek().?.data);
    try std.testing.expectEqual(0, c.session.streams.count());
}

test "a multi-group prefix is removed only once and push mode is fixed by OPEN" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    c.streamPushes(true);
    var scratch: [80]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const targets = "\x00\x02" ++ "\x00\x00\x00\x00\x00\x00\x00\x03" ++ "\x00\x00\x00\x00\x00\x00\x00\x04";
    const head = try enc.encodeOpen(.multicast, .{}, .none, .{}, targets ++ "first");
    try feed(&c, .{ .record_type = .stream, .stream_id = 1, .payload = head });
    try std.testing.expectEqual(events.Kind.push_chunk, c.peek().?.kind);
    try std.testing.expectEqualStrings("first", c.peek().?.data);
    c.pop();
    c.streamPushes(false);
    const last = try enc.encodeData(.last(), "last");
    try feed(&c, .{ .record_type = .stream, .stream_id = 1, .payload = last, .fin = true });
    try std.testing.expectEqual(events.Kind.push_end, c.peek().?.kind);
    try std.testing.expectEqualStrings("last", c.peek().?.data);
    c.pop();
    try std.testing.expect((try envelope.decode(c.peek().?.data)).fin);
    c.pop();
    try std.testing.expectEqual(0, c.session.streams.count());
}

test "incremental frames outlive the aggregate cap and overflow stays local" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    const id = try c.openStream(.{}, .required, "start", false);
    const sibling = try c.request(.service, .{}, .none, "side");
    c.pop();
    c.pop();
    var scratch: [33000]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const head = try enc.encodeOpen(.service, .{}, .none, .{}, "first");
    _ = try c.session.receive(id, head, false);
    c.pop();
    const chunk = try enc.encodeData(.{}, &(@as([32768]u8, @splat('s'))));
    for (0..10) |_| {
        _ = try c.session.receive(id, chunk, false);
        try std.testing.expectEqual(32768, c.peek().?.data.len);
        c.pop();
    }
    const empty = try enc.encodeData(.{}, "");
    for (0..events.Queue.capacity - 3) |_| try feed(&c, .{ .record_type = .stream, .stream_id = id, .payload = empty });
    try feed(&c, .{ .record_type = .stream, .stream_id = id, .payload = empty });
    for (0..events.Queue.capacity - 3) |_| c.pop();
    try std.testing.expectEqual(events.Kind.overflow, c.peek().?.kind);
    try std.testing.expectEqual(id, c.peek().?.id);
    c.pop();
    c.pop();
    c.pop();
    try feed(&c, .{ .record_type = .stream, .stream_id = id, .fin = true });
    try feed(&c, .{ .record_type = .stream, .stream_id = sibling, .fin = true });
    try std.testing.expectEqual(events.Kind.accepted, c.peek().?.kind);
    try std.testing.expectEqual(sibling, c.peek().?.id);
    try std.testing.expectEqual(0, c.session.streams.count());
}

test "unreliable input reserves reliable capacity and validates the channel" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    try std.testing.expectError(error.InvalidChannel, c.bindChannel(8, 7));
    try std.testing.expectError(error.InvalidChannel, c.unbindChannel(8));
    try std.testing.expectError(error.InvalidChannel, c.sendDatagram(8, ""));
    try std.testing.expectError(error.DatagramTooLarge, c.sendDatagram(1, &(@as([1199]u8, @splat(0)))));
    try feed(&c, .{ .record_type = .ephemeral, .payload = "\x02\x08bad" });
    try std.testing.expect(c.peek() == null);
    for (0..events.Queue.capacity * 2) |_| try feed(&c, .{ .record_type = .ephemeral, .payload = "\x02\x03status" });
    try std.testing.expectEqual(events.Kind.ephemeral, c.peek().?.kind);
    try std.testing.expect(c.session.events.count < events.Queue.capacity);
    _ = try c.bindChannel(3, 7);
}

test "the client control helper selects the response contract" {
    var c = Client.initWss(std.testing.allocator);
    defer c.deinit();
    try std.testing.expectError(error.InvalidClientControl, c.control(.kick_off, ""));
    _ = try c.authenticate("token");
    const auth = try codec.parseExactFrame((try envelope.decode(c.peek().?.data)).payload);
    try std.testing.expect(auth.header.controlType() == .auth_request);
    try std.testing.expect(auth.header.response_mode == .required);
    c.pop();
    _ = try c.ping("alive");
    const ping = try codec.parseExactFrame((try envelope.decode(c.peek().?.data)).payload);
    try std.testing.expect(ping.header.controlType() == .ping);
    try std.testing.expectEqualStrings("alive", ping.body);
    c.pop();
    _ = try c.control(.disconnect, "");
    const close = try codec.parseExactFrame((try envelope.decode(c.peek().?.data)).payload);
    try std.testing.expect(close.header.response_mode == .none);
}

test "invalid stream IDs cannot address the active upload or create a push" {
    const t = std.testing;
    const limit = @import("../session/mod.zig").StreamType.limit;
    var client = Client.initWss(t.allocator);
    defer client.deinit();
    const id = try client.session.begin(.required, false, false);
    for ([_]u64{ 2, 3, limit, limit + 1 }) |invalid| {
        try t.expectError(error.InvalidStreamId, client.writeStream(invalid, "wrong", true));
        try t.expectError(error.InvalidStreamId, client.session.receive(invalid, "", true));
        try t.expectEqual(1, client.session.streams.count());
    }
    try client.session.checkWrite(id);
}

test "WSS cancel with zero or one free slot preserves the request for retry" {
    const t = std.testing;
    var c = Client.initWss(t.allocator);
    defer c.deinit();
    const id = try c.openStream(.{}, .required, "start", false);
    const borrowed = c.peek().?.data;
    const q = &c.session.events;
    while (q.count < events.Queue.capacity) try q.push(t.allocator, .{ .id = 7, .kind = .accepted });
    try t.expectError(error.EventQueueFull, c.cancel(id));
    try t.expectEqual(borrowed.ptr, c.peek().?.data.ptr);
    c.pop();
    try t.expectError(error.EventQueueFull, c.cancel(id));
    try t.expectEqual(events.Queue.capacity - 1, q.count);
    try t.expectEqual(0, q.bytes);
    try c.session.checkWrite(id);
    c.pop();
    try c.cancel(id);
    try t.expectEqual(0, c.session.streams.count());
    try t.expectEqual(events.Queue.capacity, q.count);
    while (q.count > 2) c.pop();
    for ([_]envelope.RecordType{ .reset, .stop }) |kind| {
        const record = try envelope.decode(c.peek().?.data);
        try t.expectEqual(kind, record.record_type);
        try t.expectEqual(id, record.stream_id);
        c.pop();
    }
    try t.expectEqual(0, q.bytes);
}

test "allocation failure on the second control rolls back the first" {
    const t = std.testing;
    var failing = t.FailingAllocator.init(t.allocator, .{});
    var c = Client.initWss(failing.allocator());
    defer c.deinit();
    const id = try c.openStream(.{}, .required, "start", false);
    const bytes = c.session.events.bytes;
    failing.fail_index = failing.alloc_index + 1;
    try t.expectError(error.OutOfMemory, c.cancel(id));
    try t.expectEqual(1, c.session.events.count);
    try t.expectEqual(bytes, c.session.events.bytes);
    try c.session.checkWrite(id);
    failing.fail_index = std.math.maxInt(usize);
    try c.cancel(id);
    try t.expectEqual(3, c.session.events.count);
}

test "push over the stream limit does not interrupt requests or reopen on late DATA" {
    const t = std.testing;
    var c = Client.initWss(t.allocator);
    defer c.deinit();
    const limit = @import("session.zig").max_streams;
    for (0..limit) |_| {
        _ = try c.request(.service, .{}, .none, "pending");
        c.pop();
    }
    try t.expectError(error.TooManyStreams, c.request(.service, .{}, .none, "more"));
    try feed(&c, .{ .record_type = .stream, .stream_id = 1, .payload = "a" });
    try t.expectEqual(events.Kind.overflow, c.peek().?.kind);
    try t.expectEqual(1, c.peek().?.id);
    c.pop();
    for ([_]envelope.RecordType{ .reset, .stop }) |kind| {
        try t.expectEqual(kind, (try envelope.decode(c.peek().?.data)).record_type);
        c.pop();
    }
    try t.expectEqual(limit, c.session.streams.count());
    try feed(&c, .{ .record_type = .stream, .stream_id = 0, .fin = true });
    try t.expectEqual(events.Kind.accepted, c.peek().?.kind);
    c.pop();
    try feed(&c, .{ .record_type = .stream, .stream_id = 1, .payload = "tail", .fin = true });
    try t.expect(c.peek() == null);
    var scratch: [80]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const push = try enc.encodeOpen(.peer, .{}, .none, .last(), "\x00\x00next");
    try feed(&c, .{ .record_type = .stream, .stream_id = 5, .payload = push, .fin = true });
    try t.expectEqualStrings("next", c.peek().?.data);
    try t.expect(try c.poll());
}
