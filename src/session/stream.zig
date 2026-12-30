//! Application streams use the same 62-bit bidirectional ID space in both bindings.
const std = @import("std");

pub const StreamType = enum {
    client_bidi,
    server_bidi,

    pub const limit: u64 = 1 << 62;

    /// Unidirectional or out-of-range IDs cannot carry a Lyune exchange.
    pub fn fromStreamId(id: u64) ?StreamType {
        if (id >= limit) return null;
        return switch (id & 3) {
            0 => .client_bidi,
            1 => .server_bidi,
            else => null,
        };
    }
};

test "classify only bidirectional streams in the 62-bit ID space" {
    const t = std.testing;
    for ([_]u64{ 0, 4, StreamType.limit - 4 }) |base| {
        try t.expectEqual(StreamType.client_bidi, StreamType.fromStreamId(base).?);
        try t.expectEqual(StreamType.server_bidi, StreamType.fromStreamId(base + 1).?);
        try t.expectEqual(null, StreamType.fromStreamId(base + 2));
        try t.expectEqual(null, StreamType.fromStreamId(base + 3));
    }
    try t.expectEqual(null, StreamType.fromStreamId(StreamType.limit));
    try t.expectEqual(null, StreamType.fromStreamId(StreamType.limit + 1));
}
