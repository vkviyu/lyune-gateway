//! WSS 只有一条有序字节流。记录两个方向已经出现的最高编号，
//! 可以拒绝重用的客户端 OPEN 和尚未发起的服务端流，无需长期保存已结束的流。
const std = @import("std");
const StreamType = @import("../session/mod.zig").StreamType;
const envelope = @import("envelope.zig");

pub const Streams = struct {
    client: ?u64 = null,
    server: ?u64 = null,

    pub fn claimed(self: *const Streams, id: u64) bool {
        return id <= (self.client orelse return false);
    }

    pub fn claim(self: *Streams, id: u64) bool {
        if (StreamType.fromStreamId(id) != .client_bidi or self.claimed(id)) return false;
        self.client = id;
        return true;
    }

    /// TransportSession 顺序分配 1、5、9……，已开始的推送允许后续 DATA。
    pub fn noteWrite(self: *Streams, id: u64) bool {
        const stream = StreamType.fromStreamId(id) orelse return false;
        if (stream == .client_bidi) return true;
        if (self.server) |previous| {
            if (id <= previous) return true;
            if (id != previous + 4) return false;
        } else if (id != 1) return false;
        self.server = id;
        return true;
    }

    /// envelope.decode 已验证流编号。客户端在推送反向只能发送空 FIN 或方向控制。
    pub fn accepts(self: *const Streams, record: envelope.Record) bool {
        if (record.record_type == .ephemeral) return true;
        const stream = StreamType.fromStreamId(record.stream_id) orelse return false;
        if (stream == .client_bidi) return true;
        const highest = self.server orelse return false;
        if (record.stream_id > highest) return false;
        return record.record_type != .stream or (record.fin and record.payload.len == 0);
    }
};

test "WSS logical stream identities cannot be reused or forged" {
    var streams = Streams{};
    try std.testing.expect(streams.claim(0));
    try std.testing.expect(streams.claim(4));
    try std.testing.expect(!streams.claim(4));
    try std.testing.expect(!streams.claim(0));
    try std.testing.expect(streams.claim(12));

    try std.testing.expect(!streams.noteWrite(5));
    try std.testing.expect(streams.noteWrite(1));
    try std.testing.expect(streams.noteWrite(1));
    try std.testing.expect(!streams.noteWrite(9));
    try std.testing.expect(streams.noteWrite(5));
}

test "only an existing push can receive an empty FIN, RESET or STOP" {
    var streams = Streams{};
    const ack = envelope.Record{ .record_type = .stream, .stream_id = 1, .fin = true };
    try std.testing.expect(!streams.accepts(ack));
    try std.testing.expect(streams.accepts(.{ .record_type = .ephemeral }));
    try std.testing.expect(!streams.accepts(.{ .record_type = .reset, .stream_id = 2 }));
    try std.testing.expect(!streams.accepts(.{ .record_type = .stop, .stream_id = StreamType.limit }));
    try std.testing.expect(!streams.claim(1));
    try std.testing.expect(!streams.claim(1 << 62));
    try std.testing.expect(streams.noteWrite(1));
    try std.testing.expect(streams.accepts(ack));
    try std.testing.expect(!streams.accepts(.{ .record_type = .stream, .stream_id = 1 }));
    try std.testing.expect(!streams.accepts(.{ .record_type = .stream, .stream_id = 1, .fin = true, .payload = "x" }));
    try std.testing.expect(streams.accepts(.{ .record_type = .reset, .stream_id = 1 }));
    try std.testing.expect(streams.accepts(.{ .record_type = .stop, .stream_id = 1 }));
    try std.testing.expect(!streams.accepts(.{ .record_type = .reset, .stream_id = 5 }));
    try std.testing.expect(streams.accepts(.{ .record_type = .stream, .stream_id = 4, .payload = "body" }));
}
