//! Both bindings use QUIC's low two bits and 62-bit stream ID space.
const std = @import("std");

pub const StreamType = enum(u2) {
    client_bidi = 0,
    server_bidi = 1,
    client_uni = 2,
    server_uni = 3,

    pub const limit: u64 = 1 << 62;

    pub fn fromStreamId(stream_id: u64) StreamType {
        return @enumFromInt(@as(u2, @truncate(stream_id)));
    }

    pub fn validBidi(id: u64) bool {
        return id < limit and id & 2 == 0;
    }
};

test "logical stream IDs preserve initiator and direction across bindings" {
    const t = std.testing;
    const last = StreamType.limit - 4;
    try t.expectEqual(StreamType.client_bidi, StreamType.fromStreamId(last));
    try t.expectEqual(StreamType.server_bidi, StreamType.fromStreamId(last + 1));
    try t.expect(StreamType.validBidi(last + 1));
    try t.expect(!StreamType.validBidi(last + 2));
    try t.expect(!StreamType.validBidi(last + 3));
    try t.expect(!StreamType.validBidi(StreamType.limit));
}
