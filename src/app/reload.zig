//! SIGHUP 允许追加 backend、realm、别名和普通路由。已有连接继续使用握手时的策略。
//! 文件整体验证和不可变项比对完成后，才向 Worker 发布新路由及域名。

const std = @import("std");
const builtin = @import("builtin");
const backend = @import("../backend/mod.zig");
const foundation = @import("../foundation/mod.zig");
const runtime = @import("config.zig");
const GatewayConfig = foundation.config.GatewayConfig;

const RoutingPlan = @import("routing_plan.zig");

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
        var plan = try RoutingPlan.init(self.allocator, if (self.latest) |last| last.value else self.initial, config);
        defer plan.deinit();
        var added = runtime.Additions{ .names_added = 0, .routes_added = 0 };
        if (plan.names.items.len != 0 or plan.routes.items.len != 0) {
            try self.arenas.ensureUnusedCapacity(self.allocator, 1);
            var arena = std.heap.ArenaAllocator.init(self.allocator);
            errdefer arena.deinit();
            added = try runtime.appendRouting(arena.allocator(), &plan, self.path, self.realms, self.routes);
            self.arenas.appendAssumeCapacity(arena);
        }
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
            // 失败的批次不会发布，读者仍然只看到原有条目。
            std.log.err("[RELOAD] configuration reload failed: {s}", .{@errorName(err)});
            continue;
        };
        std.log.info("[RELOAD] applied: {} SNI name(s), {} route(s) added", .{ summary.names_added, summary.routes_added });
    }
}

const test_prefix =
    \\{"listeners":{"quic":{},"tls":{"certificate_file":"c","private_key_file":"k"}},
    \\"backends":{"r":{"transport":"quic","endpoints":[{"host":"localhost","port":9}],"tls":{"verify_certificate":true,"root_certificate_file":"ca","client_certificate_file":"c","client_private_key_file":"k"}}},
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
    const first = cfg.realms.entries()[0];
    quota.acquire(first.realm);
    try std.testing.expectEqual(runtime.Additions{ .names_added = 2, .routes_added = 1 }, try reloader.apply());
    const entry = cfg.realms.match("ALIAS").?;
    try std.testing.expectEqual(@as(u16, 65535), entry.realm);
    try std.testing.expect(entry.policy.required);
    const scope = backend.ScopedRoute.scoped(entry.realm, entry.policy.route.?);
    const endpoints = cfg.routes.find(scope).?.config.quic.unique_endpoints;
    try std.testing.expectEqualStrings("localhost", endpoints[0].host);
    try std.testing.expectEqual(first.sni.ptr, cfg.realms.match("one").?.sni.ptr);
    for (0..6) |_| quota.acquire(entry.realm);
    try std.testing.expect(!quota.allows(entry.realm));
    try std.testing.expect(quota.allows(7));
    try std.testing.expectEqual(runtime.Additions{ .names_added = 0, .routes_added = 0 }, try reloader.apply());
    try std.testing.expectEqual(@as(usize, 1), reloader.arenas.items.len);
    try tmp.dir.writeFile(io, .{ .sub_path = "gw.json", .data = initial_json });
    try std.testing.expectError(error.RealmRemoved, reloader.apply());
    try std.testing.expectEqual(entry.realm, cfg.realms.match("two").?.realm);
    try std.testing.expectEqual(endpoints.ptr, cfg.routes.find(scope).?.config.quic.unique_endpoints.ptr);
}

test "adding another realm preserves published routes and fails cleanly at capacity" {
    const alloc = std.testing.allocator;
    var initial = try std.json.parseFromSlice(GatewayConfig, alloc, test_prefix ++ second_realm ++ "]}", .{});
    defer initial.deinit();
    try initial.value.validate();
    var cfg = try runtime.prepare(alloc, initial.value, "gateway.json");
    defer cfg.deinit();
    const first = cfg.routes.entries()[0];

    var next = initial.value;
    next.realms = &.{ initial.value.realms[0], .{
        .id = 7,
        .server_names = &.{"one"},
        .auth = .disabled,
        .routes = &.{.{ .group = 7, .route_key = 9, .backend = "r" }},
    } };
    try next.validate();
    var plan = try RoutingPlan.init(alloc, initial.value, next);
    defer plan.deinit();

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var full = cfg.routes;
    full.slots = full.slots[0..1];
    try std.testing.expectError(error.CatalogFull, runtime.appendRouting(arena.allocator(), &plan, "gateway.json", &cfg.realms, &full));
    try std.testing.expect(cfg.realms.match("one") == null);
    try std.testing.expectEqual(1, full.entries().len);
    const added = try runtime.appendRouting(arena.allocator(), &plan, "gateway.json", &cfg.realms, &cfg.routes);
    try std.testing.expectEqual(runtime.Additions{ .names_added = 1, .routes_added = 1 }, added);
    try std.testing.expectEqual(first.config.quic.unique_endpoints.ptr, cfg.routes.find(first.route).?.config.quic.unique_endpoints.ptr);
    try std.testing.expect(cfg.routes.find(.init(7, 7, 9)) != null);
}

test "append capacity or allocation failure never publishes a partial realm" {
    var parsed = try std.json.parseFromSlice(GatewayConfig, std.testing.allocator, appended_json, .{});
    defer parsed.deinit();
    try parsed.value.validate();
    try std.testing.checkAllAllocationFailures(std.testing.allocator, appendWithFaults, .{parsed.value});
}

fn appendWithFaults(allocator: std.mem.Allocator, config: GatewayConfig) !void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var name_slots: [3]foundation.realm.Table.Entry = undefined;
    var route_slots: [1]backend.RouteEntry = undefined;
    var names = foundation.realm.Table{ .slots = name_slots[0..2] };
    var routes = backend.RouteCatalog{ .slots = &route_slots };
    var plan = try RoutingPlan.init(allocator, null, config);
    defer plan.deinit();
    try std.testing.expectError(error.TableFull, runtime.appendRouting(arena.allocator(), &plan, "gateway.json", &names, &routes));

    // Retry with enough room so the failure sweep also exercises compilation,
    // copying SNI names, and allocating the shared publication.
    names.slots = &name_slots;
    const result = runtime.appendRouting(arena.allocator(), &plan, "gateway.json", &names, &routes) catch |err| {
        try std.testing.expect(names.publication == null and routes.publication == null);
        try std.testing.expectEqual(0, routes.direct_connections);
        return err;
    };
    try std.testing.expectEqual(runtime.Additions{ .names_added = 3, .routes_added = 1 }, result);
    try std.testing.expectEqual(names.publication.?, routes.publication.?);
    try std.testing.expectEqual(1, routes.direct_connections);
    try std.testing.expectEqual(3, names.entries().len);
    try std.testing.expectEqual(1, routes.entries().len);
}

test "routing diff ignores order and SNI case, and rejects replacement at equal size" {
    const alloc = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(GatewayConfig, alloc, appended_json, .{});
    defer parsed.deinit();
    const old = parsed.value;
    try old.validate();
    var candidate = old;
    var realms = [_]GatewayConfig.Realm{ old.realms[1], old.realms[0] };
    candidate.realms = &realms;
    realms[0].server_names = &.{ "ALIAS", "TWO" };
    try candidate.validate();
    var reordered = try RoutingPlan.init(alloc, old, candidate);
    defer reordered.deinit();
    try std.testing.expectEqual(0, reordered.names.items.len);
    try std.testing.expectEqual(0, reordered.routes.items.len);

    realms[0].server_names = &.{ "alias", "new" };
    try candidate.validate();
    try std.testing.expectError(error.RealmRemoved, RoutingPlan.init(alloc, old, candidate));

    realms[0].server_names = &.{ "alias", "new", "Two" };
    realms[1].routes = &.{.{ .group = 3, .route_key = 4, .backend = "r" }};
    try candidate.validate();
    var added = try RoutingPlan.init(alloc, old, candidate);
    defer added.deinit();
    try std.testing.expectEqual(1, added.names.items.len);
    try std.testing.expectEqualStrings("new", added.names.items[0].sni);
    try std.testing.expectEqual(1, added.routes.items.len);
    try std.testing.expectEqual(backend.ScopedRoute.init(7, 3, 4), added.routes.items[0].scope);

    var replacement = candidate;
    var changed = realms;
    changed[1].routes = &.{.{ .group = 3, .route_key = 5, .backend = "r" }};
    replacement.realms = &changed;
    try replacement.validate();
    try std.testing.expectError(error.RouteRemoved, RoutingPlan.init(alloc, candidate, replacement));
}

test "reload cannot turn the fallback realm into a named realm" {
    const base = GatewayConfig.Realm{ .id = 0, .default = true, .auth = .disabled, .routes = &.{} };
    const named = GatewayConfig.Realm{ .id = 0, .server_names = &.{"one"}, .auth = .disabled, .routes = &.{} };
    var old = try std.json.parseFromSlice(GatewayConfig, std.testing.allocator, initial_json, .{});
    defer old.deinit();
    old.value.realms = &.{base};
    var next = old.value;
    next.realms = &.{named};
    try old.value.validate();
    try next.validate();
    var cfg = try runtime.prepare(std.testing.allocator, old.value, "gateway.json");
    defer cfg.deinit();
    try std.testing.expectEqual(0, cfg.realms.slots.len);
    try std.testing.expectEqual(foundation.realm.default_realm, cfg.realms.match(null).?.realm);
    try std.testing.expectError(error.RealmChanged, RoutingPlan.init(std.testing.allocator, old.value, next));
    try std.testing.expectEqual(foundation.realm.default_realm, cfg.realms.match("one").?.realm);
}

test "reload rejects changes to routing, backend TLS, or static listener parameters" {
    const alloc = std.testing.allocator;
    var base = try std.json.parseFromSlice(GatewayConfig, alloc, appended_json, .{});
    defer base.deinit();
    inline for (.{
        .{ "\"backend\":\"r\"", "\"backend\":\"changed\"", error.RouteChanged },
        .{ "\"verify_certificate\":true", "\"verify_certificate\":false", error.BackendChanged },
        .{ "\"quic\":{}", "\"quic\":{\"port\":8445}", error.RestartRequired },
        .{ "\"required\"", "\"optional\"", error.RealmChanged },
    }) |example| {
        const json = try std.mem.replaceOwned(u8, alloc, appended_json, example[0], example[1]);
        defer alloc.free(json);
        var candidate = try std.json.parseFromSlice(GatewayConfig, alloc, json, .{});
        defer candidate.deinit();
        try std.testing.expectError(example[2], RoutingPlan.init(alloc, base.value, candidate.value));
    }
}
