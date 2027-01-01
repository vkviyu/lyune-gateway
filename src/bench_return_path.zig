//! Run with zig run src/bench_return_path.zig -OReleaseSafe.
//! Time only the address operations. Exclude allocation, setup and verification.
const std = @import("std");
const net = @import("foundation/mod.zig").net;
const Tracker = @import("reactor/mod.zig").return_path.Tracker;

const capacity = 4096;
const Case = enum { fill, replace, expired, refresh, lookup, miss, miss_after_churn };

fn address(index: usize) net.Address {
    return net.initIp4(.{ 127, 0, 0, 1 }, @intCast(index + 1));
}

fn sample(io: std.Io, case: Case) !u64 {
    var tracker = try Tracker.init(std.heap.page_allocator, capacity, 10_000);
    defer tracker.deinit();
    if (case != .fill) {
        for (0..capacity) |i| tracker.rememberRoute(address(i), 1, 2, i);
    }

    if (case == .miss_after_churn) {
        // Cycle through 12 disjoint address sets. End midway through a set so
        // the measurement does not immediately follow a compaction.
        for (0..16 * capacity + capacity / 2) |i| {
            tracker.forgetRoute(address(i % (12 * capacity)));
            tracker.rememberRoute(address((i + capacity) % (12 * capacity)), 1, 2, 4_096);
        }
    }

    const count: usize = if (case == .replace) 256 else capacity;
    const offset: usize = if (case == .refresh or case == .lookup) 0 else capacity;
    const now: u64 = if (case == .expired) 20_000 else capacity;
    const start = std.Io.Clock.awake.now(io);
    switch (case) {
        .lookup => for (0..count) |i| {
            const peer = tracker.lookupRoute(address(i * 719 % capacity), 8_000) orelse return error.MissingRoute;
            std.mem.doNotOptimizeAway(peer);
        },
        .miss, .miss_after_churn => for (0..count) |i| {
            if (tracker.lookupRoute(address(offset + i * 719 % capacity), 8_000) != null) return error.UnexpectedRoute;
        },
        else => for (0..count) |i| tracker.rememberRoute(address(offset + i), 2, 1, now + i),
    }
    const ns = start.durationTo(std.Io.Clock.awake.now(io)).nanoseconds;

    if (case == .miss or case == .miss_after_churn) return @intCast(ns);
    const expected: u16 = if (case == .lookup) 1 else 2;
    for (0..count) |i| {
        const peer = tracker.lookupRoute(address(offset + i), now + count) orelse return error.MissingRoute;
        if (peer.node_id != expected) return error.WrongPeer;
    }
    return @intCast(ns);
}

pub fn main(init: std.process.Init) !void {
    for (std.enums.values(Case)) |case| {
        for (0..2) |_| _ = try sample(init.io, case);
        var samples: [13]u64 = undefined;
        for (&samples) |*ns| ns.* = try sample(init.io, case);
        std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
        std.debug.print("{s}: median {d} ns\n", .{ @tagName(case), samples[samples.len / 2] });
    }
}
