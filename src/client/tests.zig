const std = @import("std");
const Client = @import("client.zig").Client;
const envelope = @import("../wss/envelope.zig");
const codec = @import("../protocol/codec.zig");
const abi = @import("session.zig");

fn feed(client: *Client, r: envelope.Record) !void {
    var buffer: [256]u8 = undefined;
    try client.feed(try envelope.encode(&buffer, r));
}

test "fragmented responses and push remain associated with their bidi streams" {
    var c = Client.init(std.testing.allocator);
    defer c.deinit();
    c.ready = true;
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
    const events = c.events.items;
    try std.testing.expectEqual(abi.Kind.accepted, events[2].kind);
    try std.testing.expectEqual(second, events[2].id);
    try std.testing.expectEqual(abi.Kind.push, events[3].kind);
    try std.testing.expectEqualStrings("push", events[3].data);
    const ack = try envelope.decode(events[4].data);
    try std.testing.expect(ack.fin and ack.stream_id == 1 and ack.payload.len == 0);
    try std.testing.expectEqualStrings("hello world", events[5].data);
    try std.testing.expectEqual(first, events[5].id);
    try std.testing.expectEqual(0, c.session.streams.count());
}

test "cancel frees one request, late FIN is ignored and STOP preserves the other response" {
    var c = Client.init(std.testing.allocator);
    defer c.deinit();
    c.ready = true;
    const a = try c.request(.service, .{}, .required, "a");
    const b = try c.request(.service, .{}, .none, "b");
    try c.cancel(a);
    try feed(&c, .{ .record_type = .stream, .stream_id = a, .fin = true });
    try feed(&c, .{ .record_type = .stop, .stream_id = b, .app_error_code = 17 });
    const reset = try envelope.decode(c.events.items[3].data);
    try std.testing.expectEqual(envelope.RecordType.reset, reset.record_type);
    try std.testing.expectEqual(17, reset.app_error_code);
    var scratch: [80]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const refused = try enc.encodeControlFrame(.gateway_error, "busy");
    try feed(&c, .{ .record_type = .stream, .stream_id = b, .fin = true, .payload = refused });
    try std.testing.expectEqual(abi.Kind.rejected, c.events.items[4].kind);
    try std.testing.expectEqualStrings("busy", c.events.items[4].data);
    try std.testing.expectEqual(0, c.session.streams.count());
}

test "incomplete required response and response after EOF cannot be delivered" {
    var c = Client.init(std.testing.allocator);
    defer c.deinit();
    c.ready = true;
    const a = try c.request(.service, .{}, .required, "");
    try std.testing.expectError(error.MissingOpen, feed(&c, .{ .record_type = .stream, .stream_id = a, .fin = true }));
    const b = try c.request(.service, .{}, .required, "");
    var scratch: [80]u8 = undefined;
    var enc = codec.FrameEncoder.init(&scratch);
    const done = try enc.encodeOpen(.service, .{}, .required, .last(), "x");
    try feed(&c, .{ .record_type = .stream, .stream_id = b, .payload = done });
    try std.testing.expectError(error.UnexpectedFrame, feed(&c, .{ .record_type = .stream, .stream_id = b, .payload = done, .fin = true }));
    try std.testing.expectEqual(2, c.events.items.len);
}
