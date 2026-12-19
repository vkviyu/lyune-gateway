//! Wire encoding shared by peer, group, streaming and kick delivery reports.
const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const body = protocol.body;
const frame = protocol.frame;
const backend = @import("../../backend/mod.zig");
const BackendTransport = backend.BackendTransport;

pub const ReportBuilder = Report(u64, body.max_targets);
pub const TokenReportBuilder = Report(u128, body.max_conn_tokens);

/// Reports contain a big-endian count and either destination IDs or connection
/// tokens. Build directly in the worker scratch buffer, including empty reports.
fn Report(comptime Id: type, comptime limit: usize) type {
    return struct {
        const Self = @This();
        const list_offset = frame.DATA_HEADER_SIZE + 2;
        const width = @sizeOf(Id);

        buf: []u8,
        count: usize = 0,

        pub fn add(self: *Self, id: Id) void {
            if (self.count == limit) return;
            const offset = list_offset + self.count * width;
            std.mem.writeInt(Id, self.buf[offset..][0..width], id, .big);
            self.count += 1;
        }

        fn finish(self: *Self) []const u8 {
            const body_len = 2 + self.count * width;
            std.mem.writeInt(u16, self.buf[frame.DATA_HEADER_SIZE..][0..2], @intCast(self.count), .big);
            const header = frame.FrameHeader.initData(frame.Flags.last(), @intCast(body_len));
            _ = header.encode(self.buf[0..frame.DATA_HEADER_SIZE]) catch unreachable;
            return self.buf[0 .. frame.DATA_HEADER_SIZE + body_len];
        }

        pub fn send(self: *Self, transport: BackendTransport, stream_id: u64) void {
            _ = transport.sendStream(.{}, stream_id, self.finish(), true) catch |err| {
                err_handler.reportError(.session, "Failed to write delivery report", err);
            };
        }
    };
}

test "ReportBuilder emits a DATA frame that decodes back to the unreachable list" {
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, frame.DATA_HEADER_SIZE + frame.MAX_BODY_SIZE);
    defer allocator.free(buf);

    var report = ReportBuilder{ .buf = buf };
    report.add(1);
    report.add(0xDEAD_BEEF_CAFE_BABE);
    report.add(3);

    const data = report.finish();
    const parsed = try codec.parseExactFrame(data);
    try std.testing.expectEqual(frame.FrameType.data, parsed.header.frame_type);
    // 带 eof：回报就是这条流回程方向的全部内容。
    try std.testing.expect(parsed.header.isLast());

    const list = try body.TargetList.decode(parsed.body);
    try std.testing.expectEqual(@as(u16, 3), list.count);
    try std.testing.expectEqual(@as(u64, 1), list.get(0));
    try std.testing.expectEqual(@as(u64, 0xDEAD_BEEF_CAFE_BABE), list.get(1));
    try std.testing.expectEqual(@as(u64, 3), list.get(2));
}

test "an empty report is still a well-formed frame" {
    // 全部投递成功时也要能编出一个合法的空回报——后端靠"收到回报"判断扇出结束。
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, frame.DATA_HEADER_SIZE + frame.MAX_BODY_SIZE);
    defer allocator.free(buf);

    var report = ReportBuilder{ .buf = buf };
    const data = report.finish();

    const parsed = try codec.parseExactFrame(data);
    const list = try body.TargetList.decode(parsed.body);
    try std.testing.expectEqual(@as(u16, 0), list.count);
}

test "ReportBuilder truncates instead of overflowing its buffer" {
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, frame.DATA_HEADER_SIZE + frame.MAX_BODY_SIZE);
    defer allocator.free(buf);

    var report = ReportBuilder{ .buf = buf };
    for (0..body.max_targets + 100) |i| report.add(@intCast(i + 1));

    try std.testing.expectEqual(body.max_targets, report.count);
    // 截断后仍然是一个能解出来的合法帧，而不是一段越界写坏的内存。
    const parsed = try codec.parseExactFrame(report.finish());
    const list = try body.TargetList.decode(parsed.body);
    try std.testing.expectEqual(@as(u16, @intCast(body.max_targets)), list.count);
}

test "kick report preserves all 128 bits and caps the count at the wire limit" {
    const allocator = std.testing.allocator;
    const buf = try allocator.alloc(u8, frame.DATA_HEADER_SIZE + frame.MAX_BODY_SIZE);
    defer allocator.free(buf);
    var report = TokenReportBuilder{ .buf = buf };
    const first: u128 = std.math.maxInt(u128);
    for (0..body.max_conn_tokens + 1) |i| report.add(first - @as(u128, i));
    const parsed = try codec.parseExactFrame(report.finish());
    const list = try body.TokenList.decode(parsed.body);
    try std.testing.expectEqual(body.max_conn_tokens, list.count);
    try std.testing.expectEqual(first, list.get(0));
    try std.testing.expectEqual(first - body.max_conn_tokens + 1, list.get(list.count - 1));
}
