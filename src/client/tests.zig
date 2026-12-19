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
    for (0..events.Queue.capacity) |_| try feed(&c, .{ .record_type = .ephemeral, .payload = "status" });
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
