//! Worker-local datagram counters and reusable encoding storage. A per-client
//! channel rewrite must never modify the multicast frame handed to a peer.
const std = @import("std");
const protocol = @import("../protocol/mod.zig");
const frame = protocol.frame;
const datagram = protocol.datagram;
const Targets = protocol.body.TargetList;
const Datagrams = @This();

storage: []u8,
limit: usize,
received: u64 = 0,
dropped: u64 = 0,

pub fn init(allocator: std.mem.Allocator, limit: u16) !Datagrams {
    const headers = datagram.header_size + frame.OPEN_HEADER_SIZE + Targets.byteSize(1);
    return .{ .storage = try allocator.alloc(u8, headers + 2 * @as(usize, limit)), .limit = limit };
}

pub fn deinit(self: Datagrams, allocator: std.mem.Allocator) void {
    allocator.free(self.storage);
}

pub fn drop(self: *Datagrams) void {
    self.dropped +%= 1;
}

/// Copy once per group. The caller sets the channel for each recipient.
pub fn localFrame(self: Datagrams, payload: []const u8) ?[]u8 {
    if (payload.len > self.limit) return null;
    const out = self.storage[0 .. datagram.header_size + payload.len];
    _ = datagram.encode(out, 0, payload) catch unreachable;
    return out;
}

pub fn multicastFrame(self: Datagrams, group_id: u64, payload: []const u8) ?[]const u8 {
    const prefix = Targets.byteSize(1);
    if (payload.len > self.limit or payload.len > frame.MAX_BODY_SIZE - prefix) return null;
    const buf = self.storage[datagram.header_size + self.limit ..];
    const header = frame.FrameHeader.initOpen(.multicast, .{}, .none, .{ .eof = true, .unreliable = true }, @intCast(prefix + payload.len));
    const start = header.encode(buf) catch unreachable;
    _ = Targets.encode(buf[start..], &.{group_id}) catch unreachable;
    @memcpy(buf[start + prefix ..][0..payload.len], payload);
    return buf[0..header.frameSize()];
}

test "channel rewrites leave the forwarded group and payload intact at capacity" {
    const t = std.testing;
    const d = try Datagrams.init(t.allocator, 4);
    defer d.deinit(t.allocator);
    const bytes = d.multicastFrame(11, "data").?;
    const local = d.localFrame("next").?;
    local[1] = 7;
    try t.expectEqual(7, (try datagram.decode(local)).channel);
    const parsed = try protocol.codec.parseExactFrame(bytes);
    const targets = try Targets.decode(parsed.body);
    try t.expectEqual(11, targets.get(0));
    try t.expectEqualStrings("data", parsed.body[targets.prefixLen()..]);
    try t.expect(d.localFrame("large") == null);
    try t.expect(d.multicastFrame(11, "large") == null);
}
