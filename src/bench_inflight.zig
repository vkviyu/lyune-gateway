//! Run with `zig run src/bench_inflight.zig -OReleaseSafe`.
//! Expiry includes finding the next deadline. Transport callbacks are excluded.
//! Warm up four rounds, then report median and p95 across 51 rounds per case.
const std = @import("std");
const inflight = @import("worker/mod.zig").inflight;

const n = inflight.max_requests;
const Case = enum { expire_all, expire_half, expire_one, expire_none, one_session, one_after_peak, stop_last, stop_miss, open_lookup_finish };

fn key(index: usize) inflight.StreamKey {
    return .{ .transport = 0x1000, .stream = index * 4 };
}

fn populate(tables: *inflight.Tables, case: Case) !void {
    for (0..n) |i| {
        try tables.reserve(.route, 7);
        tables.commitRoute(key(i), .{
            .owner = .{ .session = .{ .slot = @intCast(i), .generation = 1 }, .stream_id = 4 },
            .realm = 7,
            .last_active_at = switch (case) {
                .expire_half => i % 2,
                .expire_one, .expire_none => @intFromBool(i != 0),
                else => 0,
            },
        });
    }
    // A refreshed entry leaves an early deadline even when no route is due.
    if (case == .expire_none and !tables.touchRoute(key(0), 1)) return error.MissingRoute;
}

fn measure(tables: *inflight.Tables, case: Case) !void {
    if (case == .open_lookup_finish) {
        try populate(tables, case);
        for (0..n) |i| {
            if (tables.lookupRoute(key(i)) == null) return error.MissingRoute;
            tables.finish(key(i), .response, 3);
        }
        return;
    }
    if (case == .stop_last) {
        if (!tables.suppressClientResponse(.{ .slot = n - 1, .generation = 1 }, 4)) return error.MissingRoute;
        return;
    }
    if (case == .stop_miss) {
        if (tables.suppressClientResponse(.{ .slot = n - 1, .generation = 2 }, 4)) return error.StaleRoute;
        return;
    }
    var cursor = tables.sweep(switch (case) {
        .one_session, .one_after_peak => .{ .session = .{ .slot = n - 1, .generation = 1 } },
        else => .{ .expired_at = inflight.request_timeout_us },
    });
    var removed: usize = 0;
    while (cursor.nextRoute()) |item| {
        std.mem.doNotOptimizeAway(item);
        removed += 1;
    }
    if (cursor.filter == .expired_at) {
        if (cursor.nextAuth() != null) return error.UnexpectedAuth;
        cursor.finish();
        const next: ?u64 = if (case == .expire_all) null else inflight.request_timeout_us + 1;
        if (tables.next_expiry_at != next) return error.UnexpectedDeadline;
    }
    const expected: usize = switch (case) {
        .expire_all => n,
        .expire_half => n / 2,
        .expire_none => 0,
        else => 1,
    };
    if (removed != expected) return error.UnexpectedRemovalCount;
}

pub fn main(init: std.process.Init) !void {
    const warmup = 4;
    std.debug.print("Routes per round: {d}\n", .{n});
    for (std.enums.values(Case)) |case| {
        var tables = try inflight.Tables.init(std.heap.page_allocator);
        defer tables.deinit();
        var samples: [51]u64 = undefined;
        for (0..warmup + samples.len) |round| {
            if (case != .open_lookup_finish) try populate(&tables, case);
            if (case == .one_after_peak) for (0..n - 1) |i| tables.closeRoute(key(i));

            const start = std.Io.Clock.awake.now(init.io);
            try measure(&tables, case);
            const elapsed = start.durationTo(std.Io.Clock.awake.now(init.io));
            if (round >= warmup) samples[round - warmup] = @intCast(elapsed.nanoseconds);

            if (tables.routeCount() != 0) for (0..n) |i| tables.closeRoute(key(i));
            if (tables.routeCount() != 0 or tables.route_quota.total != 0) return error.CleanupFailed;
        }
        std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
        std.debug.print("{s}: median {d} ns, p95 {d} ns\n", .{ @tagName(case), samples[samples.len / 2], samples[samples.len * 95 / 100] });
    }
}
