//! The host owns the WebSocket and TLS. This adapter consumes complete binary
//! messages and queues outbound records for the host to send in FIFO order.
const envelope = @import("../wss/mod.zig").envelope;
const Session = @import("session.zig").Session;

pub fn write(session: *Session, id: u64, data: []const u8) !void {
    try queue(session, .{ .record_type = .stream, .stream_id = id, .payload = data, .fin = true });
}

pub fn cancel(session: *Session, id: u64) !void {
    // A one-shot request already sent FIN. Only the receive side remains.
    try queue(session, .{ .record_type = .stop, .stream_id = id });
}

pub fn feed(session: *Session, bytes: []const u8) !void {
    const record = try envelope.decode(bytes);
    const id = record.stream_id;
    switch (record.record_type) {
        .stream => if (try session.receive(id, record.payload, record.fin) == .finish_push) {
            try write(session, id, &.{});
        },
        .reset => try session.reset(id, record.app_error_code),
        .stop => {
            session.stop(id);
            try queue(session, .{ .record_type = .reset, .stream_id = id, .app_error_code = record.app_error_code });
        },
        .ephemeral => try session.events.push(session.allocator, .{ .kind = .ephemeral, .id = 0, .data = record.payload }),
    }
}

fn queue(session: *Session, record: envelope.Record) !void {
    var header: [envelope.header_size]u8 = undefined;
    try envelope.encodeHeader(&header, record);
    try session.events.pushWithPrefix(session.allocator, .{
        .kind = .wire,
        .id = record.stream_id,
        .data = record.payload,
    }, &header);
}
