//! TransportSession 的 WSS 出站适配。可靠记录入队失败时关闭连接，
//! 瞬时记录允许在压力下丢弃。TLS 与 socket 进度由 Connection 负责。
const std = @import("std");

const protocol = @import("../protocol/mod.zig");
const client_session = @import("../session/mod.zig");
const transport = client_session.transport;
const TransportSession = client_session.TransportSession;
const envelope = @import("envelope.zig");

const Connection = @import("connection.zig").Connection;
const close_normal: u16 = 1000;
const close_protocol_error: u16 = 1002;
const close_internal_error: u16 = 1011;

pub const vtable: TransportSession.VTable = .{
    .input_ended = inputEnded,
    .claim_inbound_exchange = transportClaimInboundExchange,
    .write = transportWrite,
    .congested = congested,
    .send_ephemeral = transportEphemeral,
    .reset_send = transportReset,
    .stop_receive = transportStop,
    .discard = transportDiscard,
    .close = transportClose,
};

fn cast(ptr: *anyopaque) *Connection {
    return @ptrCast(@alignCast(ptr));
}

// A WSS connection shares one output queue. Do not suspend TCP reads:
// acknowledgements and independent logical streams use the same socket.
fn congested(ptr: *anyopaque, _: u64, paused: bool) bool {
    const out = &cast(ptr).output;
    const divisor: usize = if (paused) 4 else 2;
    return out.queuedBytes() > out.bytes.len / divisor or out.entry_count > out.entries.len / divisor;
}

fn inputEnded(ptr: *anyopaque, id: u64) bool {
    return cast(ptr).streams.claimed(id);
}

fn transportClaimInboundExchange(ptr: *anyopaque, stream_id: u64) bool {
    const conn = cast(ptr);
    return conn.canSend() and conn.streams.claim(stream_id);
}

fn transportWrite(ptr: *anyopaque, stream_id: u64, bytes: []const u8, fin: bool) transport.TransportError!void {
    const conn = cast(ptr);
    if (!conn.canSend()) return error.StreamWriteFailed;
    if (!conn.streams.noteWrite(stream_id)) {
        conn.beginImmediateClose();
        return error.StreamWriteFailed;
    }
    try reliable(conn, .{ .record_type = .stream, .stream_id = stream_id, .fin = fin, .payload = bytes });
}

fn transportEphemeral(ptr: *anyopaque, bytes: []const u8) transport.TransportError!void {
    const conn = cast(ptr);
    if (!conn.canSend()) return error.EphemeralSendFailed;
    const result = conn.output.enqueueRecord(.{ .record_type = .ephemeral, .payload = bytes }, .ephemeral) catch return error.EphemeralSendFailed;
    if (result == .dropped or !flush(conn)) return error.EphemeralSendFailed;
}

fn transportReset(ptr: *anyopaque, stream_id: u64, app_error_code: u64) void {
    directionControl(cast(ptr), .reset, stream_id, app_error_code);
}

fn transportStop(ptr: *anyopaque, stream_id: u64, app_error_code: u64) void {
    directionControl(cast(ptr), .stop, stream_id, app_error_code);
}

fn transportDiscard(ptr: *anyopaque, stream_id: u64, app_error_code: u64) void {
    const conn = cast(ptr);
    if (!conn.canSend()) return;
    // STOP and RESET must enter the bounded queue together.
    conn.output.enqueueDiscard(stream_id, narrowAppError(app_error_code)) catch return conn.beginImmediateClose();
    _ = flush(conn);
}

fn transportClose(ptr: *anyopaque, app_error_code: u64) void {
    const conn = cast(ptr);
    if (!conn.canSend()) return;
    conn.protocolClose(websocketCloseCode(app_error_code));
    _ = flush(conn);
}

fn directionControl(conn: *Connection, kind: envelope.RecordType, stream_id: u64, code: u64) void {
    if (!conn.canSend()) return;
    reliable(conn, .{ .record_type = kind, .stream_id = stream_id, .app_error_code = narrowAppError(code) }) catch return;
}

fn reliable(conn: *Connection, record: envelope.Record) transport.TransportError!void {
    _ = conn.output.enqueueRecord(record, .reliable) catch {
        conn.beginImmediateClose();
        return error.StreamWriteFailed;
    };
    if (!flush(conn)) return error.StreamWriteFailed;
}

fn flush(conn: *Connection) bool {
    conn.drive() catch {
        conn.beginImmediateClose();
        return false;
    };
    return true;
}

fn narrowAppError(value: u64) u32 {
    return @intCast(@min(value, std.math.maxInt(u32)));
}

fn websocketCloseCode(app_error_code: u64) u16 {
    return switch (app_error_code) {
        @intFromEnum(protocol.frame.AppError.no_error) => close_normal,
        @intFromEnum(protocol.frame.AppError.protocol_violation) => close_protocol_error,
        @intFromEnum(protocol.frame.AppError.kicked) => 4002,
        @intFromEnum(protocol.frame.AppError.redirected) => 4003,
        else => close_internal_error,
    };
}

test "Transport close preserves application reason in WebSocket close codes" {
    try std.testing.expectEqual(@as(u16, 1000), websocketCloseCode(0));
    try std.testing.expectEqual(@as(u16, 1002), websocketCloseCode(1));
    try std.testing.expectEqual(@as(u16, 4002), websocketCloseCode(2));
    try std.testing.expectEqual(@as(u16, 4003), websocketCloseCode(3));
    try std.testing.expectEqual(@as(u16, 1011), websocketCloseCode(99));
}

test "a dropped ephemeral record is not reported as delivered or fatal" {
    const t = std.testing;
    // Simulate a synchronous response while the outer TLS driver is busy.
    // drive() must only enqueue in this state.
    var conn: Connection = undefined;
    conn.state = .open;
    conn.driving = true;
    conn.output = try .init(t.allocator, 256, 1);
    defer conn.output.deinit();
    var session = TransportSession.init(.wss, &conn, &vtable, null);
    try session.sendEphemeral("first");
    const queued = conn.output.queuedBytes();
    try t.expectError(error.EphemeralSendFailed, session.sendEphemeral("dropped"));
    try t.expect(conn.canSend());
    try t.expectEqual(queued, conn.output.queuedBytes());
    conn.output.consume(queued);
    try session.sendEphemeral("recovered");
}
