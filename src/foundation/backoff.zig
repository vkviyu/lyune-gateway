//! Direct 和 Peer 共用的重连间隔。握手成功时由调用方清零失败次数。
const std = @import("std");

pub fn retryAt(now: u64, failures: *u32) u64 {
    failures.* +|= 1;
    const shift: u6 = @intCast(@min(failures.* - 1, 8));
    const base_us: u64 = 100 * std.time.us_per_ms;
    return now +| (base_us << shift);
}

test "reconnect doubles from 100ms through 25.6s and saturates" {
    var count: u32 = 0;
    try std.testing.expectEqual(100_007, retryAt(7, &count));
    try std.testing.expectEqual(200_007, retryAt(7, &count));
    count = 8;
    try std.testing.expectEqual(25_600_007, retryAt(7, &count));
    count = std.math.maxInt(u32);
    try std.testing.expectEqual(25_600_007, retryAt(7, &count));
    try std.testing.expectEqual(std.math.maxInt(u64), retryAt(std.math.maxInt(u64), &count));
}
