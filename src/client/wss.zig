//! The host owns the WebSocket and TLS. This adapter consumes complete binary
//! messages and queues outbound records for the host to send in FIFO order.
const envelope = @import("../wss/mod.zig").envelope;
const session_mod = @import("session.zig");
const Session = session_mod.Session;

pub fn write(session: *Session, id: u64, data: []const u8, final: bool) !void {
    try queue(session, .{ .record_type = .stream, .stream_id = id, .payload = data, .fin = final });
}

pub fn datagram(session: *Session, data: []const u8) !void {
    try queue(session, .{ .record_type = .ephemeral, .payload = data });
}

pub fn apply(session: *Session, id: u64, action: session_mod.Action) !void {
    switch (action) {
        .none => {},
        .finish_push => try write(session, id, &.{}, true),
        .abort_upload, .abort_read, .abort_both => {
            if (action != .abort_read) try queue(session, .{ .record_type = .reset, .stream_id = id });
            if (action != .abort_upload) try queue(session, .{ .record_type = .stop, .stream_id = id });
        },
    }
}

pub fn feed(session: *Session, bytes: []const u8) !void {
    const record = try envelope.decode(bytes);
    const id = record.stream_id;
    switch (record.record_type) {
        .stream => try apply(session, id, try session.receive(id, record.payload, record.fin)),
        .reset => try apply(session, id, try session.reset(id, record.app_error_code)),
        .stop => {
            try session.stop(id, record.app_error_code);
            try queue(session, .{ .record_type = .reset, .stream_id = id, .app_error_code = record.app_error_code });
        },
        .ephemeral => session.datagram(record.payload),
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
