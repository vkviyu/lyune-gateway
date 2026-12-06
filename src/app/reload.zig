//! SIGHUP 允许追加 backend、realm、别名和普通路由。已有连接继续使用握手时的策略。
//! 文件整体验证和不可变项比对完成后，才向 Worker 发布新路由及域名。

const std = @import("std");
const builtin = @import("builtin");
const backend = @import("../backend/mod.zig");
const foundation = @import("../foundation/mod.zig");
const runtime = @import("config.zig");
const GatewayConfig = foundation.config.GatewayConfig;

/// 配置值按内容比较。两个独立 JSON 解析树的切片地址没有比较意义。
fn same(a: anytype, b: @TypeOf(a)) bool {
    return switch (@typeInfo(@TypeOf(a))) {
        .pointer => blk: {
            if (a.len != b.len) break :blk false;
            for (a, b) |x, y| if (!same(x, y)) break :blk false;
            break :blk true;
        },
        .optional => if (a) |x| if (b) |y| same(x, y) else false else b == null,
        .@"struct" => |info| blk: {
            inline for (info.fields) |f| if (!same(@field(a, f.name), @field(b, f.name))) break :blk false;
            break :blk true;
        },
        else => a == b,
    };
}

fn checkAppendOnly(old: GatewayConfig, new: GatewayConfig) !void {
    if (!same(old.runtime, new.runtime) or !same(old.listeners, new.listeners) or !same(old.cluster, new.cluster)) return error.RestartRequired;
    for (old.backends.map.keys(), old.backends.map.values()) |name, profile| {
        if (!same(profile, new.backends.map.get(name) orelse return error.BackendRemoved)) return error.BackendChanged;
    }
    for (old.realms) |previous| {
        const current = for (new.realms) |r| {
            if (r.id == previous.id) break r;
        } else return error.RealmRemoved;
        if (previous.default != current.default or previous.auth != current.auth or
            !same(try previous.policy(), try current.policy())) return error.RealmChanged;
        for (previous.server_names) |name| {
            for (current.server_names) |other| {
                if (std.ascii.eqlIgnoreCase(name, other)) break;
            } else return error.RealmRemoved;
        }
        for (previous.routes) |route| {
            for (current.routes) |other| {
                if (route.group != other.group or route.route_key != other.route_key) continue;
                if (!std.mem.eql(u8, route.backend, other.backend)) return error.RouteChanged;
                break;
            } else return error.RouteRemoved;
        }
    }
}

pub const Reloader = struct {
    io: std.Io,
    allocator: std.mem.Allocator,
    path: []const u8,
    initial: GatewayConfig,
    latest: ?foundation.config.LoadedConfig = null,
    realms: *foundation.realm.Table,
    routes: *backend.RouteCatalog,
    // 每一批只持有本次新增条目的数据，空加载不增加常驻内存。
    arenas: std.ArrayList(std.heap.ArenaAllocator) = .empty,
    stop: std.atomic.Value(bool) = .init(false),

    pub fn init(io: std.Io, allocator: std.mem.Allocator, path: []const u8, initial: GatewayConfig, realms: *foundation.realm.Table, routes: *backend.RouteCatalog) Reloader {
        return .{ .io = io, .allocator = allocator, .path = path, .initial = initial, .realms = realms, .routes = routes };
    }

    pub fn deinit(self: *Reloader) void {
        if (self.latest) |*loaded| loaded.deinit();
        for (self.arenas.items) |*arena| arena.deinit();
        self.arenas.deinit(self.allocator);
    }

    pub fn apply(self: *Reloader) !runtime.Additions {
        var loaded = try foundation.config.load(self.io, self.allocator, self.path);
        errdefer loaded.deinit();
        const config = loaded.value;
        try checkAppendOnly(if (self.latest) |last| last.value else self.initial, config);
        try self.arenas.ensureUnusedCapacity(self.allocator, 1);
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        errdefer arena.deinit();
        const added = try runtime.appendRouting(arena.allocator(), config, self.path, self.realms, self.routes);
        if (added.names_added + added.routes_added > 0) self.arenas.appendAssumeCapacity(arena) else arena.deinit();
        if (self.latest) |*previous| previous.deinit();
        self.latest = loaded;
        return added;
    }
};

// ============================================================================
// 信号线程
// ============================================================================

/// 屏蔽 SIGHUP。**必须在拉起任何线程之前调用**：屏蔽字由后续线程继承，
/// 漏掉这一步就会有别的线程抢到这个信号并按默认动作终止进程。
pub fn blockSignal() void {
    if (builtin.os.tag == .windows) return;
    var set = std.posix.sigemptyset();
    std.posix.sigaddset(&set, std.posix.SIG.HUP);
    std.posix.sigprocmask(std.posix.SIG.BLOCK, &set, null);
}

/// 起一条专职线程等 SIGHUP。
pub fn spawn(reloader: *Reloader) !std.Thread {
    return std.Thread.spawn(.{}, waitLoop, .{reloader});
}

/// 置停机标志并把等待中的线程叫醒，然后 join。
///
/// 用 `kill(getpid())` 而不是 `raise()`：`raise` 把信号投给**当前**线程，而当前线程
/// 正屏蔽着它，信号会一直挂在这条线程上，等待中的那条永远收不到。进程定向的信号在
/// 所有线程都屏蔽时进入进程级待决队列，正是 `sigwait` 能取到的那一份。
pub fn shutdown(reloader: *Reloader, thread: std.Thread) void {
    reloader.stop.store(true, .release);
    if (builtin.os.tag != .windows) {
        std.posix.kill(std.c.getpid(), std.posix.SIG.HUP) catch {};
    }
    thread.join();
}

fn waitLoop(reloader: *Reloader) void {
    if (builtin.os.tag == .windows) return;
    var set = std.posix.sigemptyset();
    std.posix.sigaddset(&set, std.posix.SIG.HUP);

    while (true) {
        var sig: c_int = 0;
        if (std.c.sigwait(&set, &sig) != 0) continue;
        if (reloader.stop.load(.acquire)) return;

        const summary = reloader.apply() catch |err| {
            // 热加载失败不影响运行中的服务：两张表一个字节都没动。
            std.log.err("[RELOAD] configuration reload failed: {s}", .{@errorName(err)});
            continue;
        };
        std.log.info("[RELOAD] applied: {} SNI name(s), {} route(s) added", .{ summary.names_added, summary.routes_added });
    }
}

const test_prefix =
    \\{"listeners":{"quic":{},"tls":{"certificate_file":"c","private_key_file":"k"}},
    \\"backends":{"r":{"transport":"quic","endpoints":[{"host":"localhost","port":9}],"tls":{"verify_certificate":false}}},
    \\"realms":[
;
const first_realm =
    \\{"id":7,"server_names":["one"],"auth":"disabled","routes":[]}
;
const second_realm =
    \\{"id":65535,"server_names":["two","alias"],"auth":"required","routes":[{"group":7,"route_key":9,"backend":"r","handles":["auth"]}]}
;
const initial_json = test_prefix ++ first_realm ++ "]}";
const appended_json = test_prefix ++ first_realm ++ "," ++ second_realm ++ "]}";

test "reload appends high realm, policy, aliases and routes once; rejection preserves admission" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var initial = try std.json.parseFromSlice(GatewayConfig, alloc, initial_json, .{});
    defer initial.deinit();
    try initial.value.validate();
    try tmp.dir.writeFile(io, .{ .sub_path = "gw.json", .data = appended_json });
    const path = try tmp.dir.realPathFileAlloc(io, "gw.json", alloc);
    defer alloc.free(path);
    var cfg = try runtime.prepare(alloc, initial.value, path);
    defer cfg.deinit();
    var reloader = Reloader.init(io, alloc, path, initial.value, &cfg.realms, &cfg.routes);
    defer reloader.deinit();
    var quota = try foundation.quota.Quota.init(alloc, 10, 70);
    defer quota.deinit(alloc);
    quota.acquire(cfg.realms.resolve("one").?);
    try std.testing.expectEqual(runtime.Additions{ .names_added = 2, .routes_added = 1 }, try reloader.apply());
    const entry = cfg.realms.match("ALIAS").?;
    try std.testing.expectEqual(@as(u16, 65535), entry.realm);
    try std.testing.expect(entry.policy.required);
    try std.testing.expect(cfg.routes.find(backend.ScopedRoute.scoped(entry.realm, entry.policy.route.?)) != null);
    for (0..6) |_| quota.acquire(entry.realm);
    try std.testing.expect(!quota.allows(entry.realm));
    try std.testing.expect(quota.allows(7));
    try std.testing.expectEqual(runtime.Additions{ .names_added = 0, .routes_added = 0 }, try reloader.apply());
    try std.testing.expectEqual(@as(usize, 1), reloader.arenas.items.len);
    try tmp.dir.writeFile(io, .{ .sub_path = "gw.json", .data = initial_json });
    try std.testing.expectError(error.RealmRemoved, reloader.apply());
    try std.testing.expectEqual(entry.realm, cfg.realms.resolve("two").?);
}

test "append capacity or allocation failure never publishes a partial realm" {
    var parsed = try std.json.parseFromSlice(GatewayConfig, std.testing.allocator, appended_json, .{});
    defer parsed.deinit();
    try parsed.value.validate();
    try std.testing.checkAllAllocationFailures(std.testing.allocator, appendAtCapacity, .{parsed.value});
}

fn appendAtCapacity(allocator: std.mem.Allocator, config: GatewayConfig) !void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var name_slots: [2]foundation.realm.Table.Entry = undefined;
    var route_slots: [1]backend.RouteEntry = undefined;
    var names = foundation.realm.Table{ .slots = &name_slots, .fallback = null };
    var routes = backend.RouteCatalog{ .slots = &route_slots };
    // The last alias is over capacity, after the backend profile and first names were staged.
    const result = runtime.appendRouting(arena.allocator(), config, "gateway.json", &names, &routes);
    try std.testing.expectEqual(@as(usize, 0), names.entries().len);
    try std.testing.expectEqual(@as(usize, 0), routes.entries().len);
    if (result) |_| return error.ExpectedCapacityFailure else |err| {
        if (err != error.TableFull) return err;
    }
}

test "reload rejects changes to routing, backend TLS, or static listener parameters" {
    const alloc = std.testing.allocator;
    var base = try std.json.parseFromSlice(GatewayConfig, alloc, appended_json, .{});
    defer base.deinit();
    inline for (.{
        .{ "\"backend\":\"r\"", "\"backend\":\"changed\"", error.RouteChanged },
        .{ "\"verify_certificate\":false", "\"verify_certificate\":true", error.BackendChanged },
        .{ "\"quic\":{}", "\"quic\":{\"port\":8445}", error.RestartRequired },
        .{ "\"required\"", "\"optional\"", error.RealmChanged },
    }) |example| {
        const json = try std.mem.replaceOwned(u8, alloc, appended_json, example[0], example[1]);
        defer alloc.free(json);
        var candidate = try std.json.parseFromSlice(GatewayConfig, alloc, json, .{});
        defer candidate.deinit();
        try std.testing.expectError(example[2], checkAppendOnly(base.value, candidate.value));
    }
}
