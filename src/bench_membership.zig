//! Run with zig run src/bench_membership.zig -lc -OReleaseSafe.
//! Timed reads include a consistency check. Each UDP round starts fresh
//! protocol threads on loopback, with only the first address known to joiners.
const std = @import("std");
const membership = @import("control/mod.zig").membership;
const net = @import("foundation/mod.zig").net;
const Runner = membership.runner.Runner;

fn elapsedNs(io: std.Io, start: std.Io.Timestamp) u64 {
    return @intCast(start.durationTo(std.Io.Clock.awake.now(io)).nanoseconds);
}

fn sample(id: u16, version: u32) membership.Member {
    return .{
        .node_id = id,
        .incarnation = version,
        .status = .alive,
        .address = net.initIp4(.{ 127, 0, @truncate(version >> 16), @truncate(id) }, @truncate(version)),
    };
}

const Writer = struct {
    table: *membership.Table,
    width: u16,
    ready: std.atomic.Value(bool) = .init(false),
    done: std.atomic.Value(bool) = .init(false),
    updates: u64 = 0,

    fn run(self: *Writer) void {
        var id: u16 = 1;
        while (!self.done.load(.acquire)) {
            self.updates += 1;
            _ = self.table.upsert(sample(id, @truncate(self.updates))) catch unreachable;
            if (self.updates == 1) self.ready.store(true, .release);
            id = if (id == self.width) 1 else id + 1;
        }
    }
};

fn measureReads(io: std.Io, width: u16, update: bool) !void {
    var table = try membership.Table.init(std.heap.page_allocator, width + 1);
    defer table.deinit();
    for (1..width + 1) |id| _ = try table.upsert(sample(@intCast(id), 0));

    const batch_size = 1024;
    var timings: [513]u64 = undefined;
    var retries: u64 = 0;
    var retried: u64 = 0;
    var writer: Writer = .{ .table = &table, .width = width };
    {
        const thread = if (update) try std.Thread.spawn(.{}, Writer.run, .{&writer}) else null;
        defer if (thread) |t| {
            writer.done.store(true, .release);
            t.join();
        };
        if (update) while (!writer.ready.load(.acquire)) std.atomic.spinLoopHint();

        var id: u16 = 1;
        for (&timings) |*duration| {
            const start = std.Io.Clock.awake.now(io);
            for (0..batch_size) |_| {
                const before = retries;
                const value = table.lookupWithRetries(id, &retries) orelse return error.MissingSlot;
                if (!std.meta.eql(sample(id, value.incarnation), value)) return error.TornRead;
                if (retries != before) retried += 1;
                id = if (id == width) 1 else id + 1;
            }
            duration.* = elapsedNs(io, start);
        }
    }
    if (!update and retries != 0) return error.UnexpectedRetries;
    std.mem.sort(u64, &timings, {}, std.sort.asc(u64));
    std.debug.print("slots={} writes={} reads={} retried={} retries={} batch_ns_p50={} batch_ns_p95={}\n", .{
        width,                    writer.updates,                  timings.len * batch_size, retried, retries,
        timings[timings.len / 2], timings[timings.len * 95 / 100],
    });
}

const size: usize = 5;
const Cluster = [size]Runner;

fn converged(nodes: *const Cluster, last_status: membership.NodeStatus) bool {
    const observing = if (last_status == .alive) size else size - 1;
    for (nodes[0..observing], 0..) |*reader, i| {
        for (nodes, 0..) |*target, j| {
            if (i == j) continue;
            const value = reader.view().lookup(@intCast(j + 1)) orelse return false;
            const want: membership.NodeStatus = if (j == size - 1) last_status else .alive;
            if (value.status != want or !std.meta.eql(target.localAddress(), value.address)) return false;
        }
    }
    return true;
}

fn waitForViews(io: std.Io, nodes: *Cluster, status: membership.NodeStatus, start: std.Io.Timestamp) !u64 {
    while (!converged(nodes, status)) {
        if (elapsedNs(io, start) >= 5 * std.time.ns_per_s) return error.ConvergenceTimeout;
        try std.Io.sleep(io, .fromMilliseconds(1), .awake);
    }
    return elapsedNs(io, start);
}

const Departure = enum { graceful, silent };

fn round(io: std.Io, seed: u64, departure: Departure) !struct { join: u64, departure: u64 } {
    var nodes: Cluster = undefined;
    var initialized: usize = 0;
    defer for (nodes[0..initialized]) |*runner| runner.deinit();
    var seeds: [1]membership.runner.Seed = undefined;
    for (&nodes, 0..) |*runner, i| {
        runner.* = try Runner.init(std.heap.page_allocator, io, .{
            .node_id = @intCast(i + 1),
            .address = net.initIp4(.{ 127, 0, 0, 1 }, 0),
            .max_nodes = 16,
            .seed = seed * size + i + 1,
            .secret = "membership-benchmark",
            .params = .{ .protocol_period_ms = 50, .probe_timeout_ms = 20, .sync_interval_ms = 200 },
            .seeds = if (i == 0) &.{} else &seeds,
        });
        initialized += 1;
        if (i == 0) seeds[0] = .{ .node_id = 1, .address = runner.localAddress() };
    }
    const joining = std.Io.Clock.awake.now(io);
    for (&nodes) |*runner| try runner.start();
    const join = try waitForViews(io, &nodes, .alive, joining);
    const leaving = std.Io.Clock.awake.now(io);
    const last = &nodes[size - 1];
    const expected: membership.NodeStatus = switch (departure) {
        .graceful => blk: {
            while (!try last.pollLeave()) try std.Io.sleep(io, .fromMilliseconds(1), .awake);
            break :blk .left;
        },
        .silent => blk: {
            last.stop();
            break :blk .dead;
        },
    };
    return .{ .join = join, .departure = try waitForViews(io, &nodes, expected, leaving) };
}

fn measureConvergence(io: std.Io, departure: Departure) !void {
    var joins: [21]u64 = undefined;
    var leaves: [joins.len]u64 = undefined;
    for (&joins, &leaves, 0..) |*join, *leave, i| {
        const sample_times = try round(io, i, departure);
        join.* = sample_times.join;
        leave.* = sample_times.departure;
    }
    std.mem.sort(u64, &joins, {}, std.sort.asc(u64));
    std.mem.sort(u64, &leaves, {}, std.sort.asc(u64));
    const p50 = joins.len / 2;
    const p95 = joins.len * 95 / 100;
    std.debug.print("nodes={} rounds={} departure={s} join_ns_p50={} join_ns_p95={} departure_ns_p50={} departure_ns_p95={}\n", .{
        size, joins.len, @tagName(departure), joins[p50], joins[p95], leaves[p50], leaves[p95],
    });
}

pub fn main(init: std.process.Init) !void {
    for ([_]u16{ 256, 1 }) |width| {
        try measureReads(init.io, width, false);
        try measureReads(init.io, width, true);
    }
    try measureConvergence(init.io, .graceful);
    try measureConvergence(init.io, .silent);
}
