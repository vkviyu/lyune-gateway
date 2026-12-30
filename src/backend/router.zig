//! Each worker owns a registry. Each route borrows the process catalog and its
//! worker-local factory. Only the owner thread creates transports or polls them.

const std = @import("std");
const catalog = @import("catalog.zig");
const BackendPool = @import("pool.zig").BackendPool;
const DirectFactory = @import("factory.zig").DirectFactory;
const NatsFactory = @import("nats/factory.zig");
const registry = @import("registry.zig");
const transport = @import("transport.zig");

/// DirectTransport maintains its own retry deadline. A low-frequency sweep
/// recovers idle routes without waiting for a new request to trigger a retry.
const maintenance_interval_us = std.time.us_per_s;
// Bound work even when a reload publishes a whole catalog at once. Each
// inspected entry counts, including routes installed by a racing request.
const install_budget = 8;

pub const Routes = struct {
    catalog: *const catalog.RouteCatalog,
    direct: *DirectFactory,
    nats: *NatsFactory,

    fn install(self: Routes, table: *registry.TransportRegistry, entry: catalog.RouteEntry) !transport.BackendTransport {
        return switch (entry.config) {
            .quic => |cfg| register(table, entry.route, self.direct, cfg),
            .nats => |cfg| register(table, entry.route, self.nats, cfg),
        };
    }

    /// Publish the binding only after creation. Both startup and later installs
    /// must return an unpublished instance to its owning factory on failure.
    fn register(table: *registry.TransportRegistry, scope: registry.ScopedRoute, factory: anytype, config: anytype) !transport.BackendTransport {
        const instance = try factory.create(scope, config);
        errdefer factory.discard(instance);
        const result = instance.asTransport();
        try table.register(scope, result);
        return result;
    }
};

pub const Router = struct {
    registry: registry.TransportRegistry,
    routes: ?Routes = null,
    last_maintenance_us: ?u64 = null,
    install_cursor: usize = 0,
    retry_from: ?usize = null,
    install_failures: u64 = 0,

    pub fn deinit(self: *Router) void {
        // The factory frees transports before the shared receive pool goes away.
        self.registry.deinit();
    }

    /// Call once at startup. Failure aborts worker construction.
    pub fn attach(self: *Router, routes: Routes) !void {
        std.debug.assert(self.routes == null);
        const initial = routes.catalog.entries();
        for (initial) |entry| _ = try routes.install(&self.registry, entry);
        self.install_cursor = initial.len;
        self.routes = routes;
    }

    /// A request can arrive before the next maintenance tick. Install its
    /// declaration immediately without waiting for the background cursor.
    pub fn getOrInstall(self: *Router, scope: registry.ScopedRoute) !transport.BackendTransport {
        if (self.registry.find(scope)) |found| return found;
        const routes = self.routes orelse return error.RouteNotFound;
        const entry = routes.catalog.find(scope) orelse return error.RouteNotFound;
        return self.install(routes, entry);
    }

    fn install(self: *Router, routes: Routes, entry: catalog.RouteEntry) !transport.BackendTransport {
        const scope = entry.route;
        const instance = routes.install(&self.registry, entry) catch |err| {
            self.install_failures +|= 1;
            std.log.warn("[ROUTE] cannot install realm={} group=0x{x} route=0x{x}: {s}", .{
                scope.realm, scope.route.group, scope.route.route_key, @errorName(err),
            });
            return err;
        };
        std.log.info("[ROUTE] transport installed: realm={} group=0x{x} route=0x{x}", .{
            scope.realm, scope.route.group, scope.route.route_key,
        });
        // Installation is complete even when connection setup is asynchronous.
        // Existing transports continue to use their own retry policy.
        instance.resolve(.{ .callback = onBackendReady });
        return instance;
    }

    fn installPublished(self: *Router, retry: bool) void {
        const routes = self.routes orelse return;
        const published = routes.catalog.entries();
        if (self.install_cursor == published.len) {
            if (!retry) return;
            self.install_cursor = self.retry_from orelse return;
            self.retry_from = null;
        }
        const end = @min(published.len, self.install_cursor + install_budget);
        while (self.install_cursor < end) : (self.install_cursor += 1) {
            const entry = published[self.install_cursor];
            if (self.registry.find(entry.route) != null) continue;
            _ = self.install(routes, entry) catch {
                // One failed allocation must not block later declarations.
                if (self.retry_from == null) self.retry_from = self.install_cursor;
                continue;
            };
        }
    }

    /// DATA and FIN must use the original transport. Never create a new link
    /// for a continuation, even if a new route now resolves to the same scope.
    pub fn boundTransport(self: *const Router, scope: registry.ScopedRoute, id: usize) ?transport.BackendTransport {
        const current = self.registry.find(scope) orelse return null;
        return if (current.id() == id) current else null;
    }

    pub fn cancel(self: *Router, id: usize, stream: transport.StreamHandle) void {
        if (self.registry.findById(id)) |found| found.invalidateStream(stream);
    }

    pub fn poolStats(self: *const Router) BackendPool.Stats {
        const routes = self.routes orelse return .{
            .connections = 0,
            .recv_slots_used = 0,
            .recv_slots_capacity = 0,
            .pending_failures = 0,
        };
        return routes.direct.pool.stats();
    }

    pub fn relayStats(self: *const Router) NatsFactory.Stats {
        const routes = self.routes orelse return .{};
        return routes.nats.stats();
    }

    pub const RouteStats = struct {
        names: usize = 0,
        published: usize = 0,
        installed: usize = 0,
        ready: usize = 0,
        install_failures: u64 = 0,
    };

    /// A low-frequency Worker snapshot. Read both directory lengths together.
    pub fn routeStats(self: *const Router) RouteStats {
        var stats = RouteStats{
            .installed = self.registry.bindings.count(),
            .install_failures = self.install_failures,
        };
        if (self.routes) |routes| {
            const published = routes.catalog.published();
            stats.names = published.names;
            stats.published = published.routes;
        }
        var it = self.entries();
        while (it.next()) |entry| {
            if (entry.transport.isReady()) stats.ready += 1;
        }
        return stats;
    }

    pub fn start(self: *Router) void {
        self.resolveRegistered(.{ .callback = onBackendReady });
    }

    pub fn maintain(self: *Router, now: u64) void {
        const due = if (self.last_maintenance_us) |last| now -| last >= maintenance_interval_us else true;
        if (due) {
            self.last_maintenance_us = now;
            // A maintenance sweep leaves the initial readiness notification intact.
            self.resolveRegistered(null);
            if (self.routes) |routes| routes.nats.maintain();
        }
        self.installPublished(due);
    }

    fn resolveRegistered(self: *Router, callback: ?transport.ResolveCallback) void {
        var it = self.entries();
        while (it.next()) |entry| entry.transport.resolve(callback);
    }

    pub fn entries(self: *const Router) registry.TransportRegistry.Iterator {
        return self.registry.iterator();
    }

    /// The direct pool has no information about relay traffic.
    pub fn idle(self: *const Router) bool {
        const routes = self.routes orelse return false;
        return routes.nats.idle() and routes.direct.pool.idle();
    }
};

fn onBackendReady(_: ?*anyopaque, err: ?transport.TransportError) void {
    if (err) |e| {
        std.log.err("[BACKEND] transport connect failed: {}", .{e});
    } else {
        std.log.info("[BACKEND] transport ready", .{});
    }
}

test "a rejected registration returns its slot and preserves the live instance" {
    const t = std.testing;
    const xev = @import("xev");
    const foundation = @import("../foundation/mod.zig");
    const StaticResolver = @import("testing.zig").StaticResolver;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var pool = try BackendPool.init(t.allocator, &loop, .{ .recv_slots = 8, .max_slots_per_conn = 8 });
    defer pool.deinit();
    var resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var direct = try DirectFactory.init(t.allocator, resolver.asResolver(), &pool, 2);
    defer direct.deinit();
    var nats = NatsFactory{ .allocator = t.allocator, .io = t.io, .loop = &loop };
    defer nats.deinit();
    const routes = Routes{ .catalog = &.{}, .direct = &direct, .nats = &nats };
    var router = Router{ .registry = .init(t.allocator) };
    defer router.deinit();

    var entry = catalog.RouteEntry{ .route = .init(1, 2, 3) };
    const first = try routes.install(&router.registry, entry);
    try t.expectError(error.DuplicateRoute, routes.install(&router.registry, entry));
    try t.expectEqual(1, direct.live);
    try t.expectEqual(first.id(), (try router.getOrInstall(entry.route)).id());
    entry.route.realm += 1;
    const second = try routes.install(&router.registry, entry);
    try t.expect(first.id() != second.id());
    try t.expect(router.boundTransport(entry.route, first.id()) == null);
    try t.expectEqual(second.id(), router.boundTransport(entry.route, second.id()).?.id());

    var slots = [_]catalog.RouteEntry{.{ .route = .init(3, 2, 3) }};
    var publication: foundation.realm.RoutingPublication = .{};
    publication.publish(.{ .routes = 1 });
    const full_catalog = catalog.RouteCatalog{ .slots = &slots, .publication = &publication };
    router.routes = .{ .catalog = &full_catalog, .direct = &direct, .nats = &nats };
    try t.expectError(error.RouteNotFound, router.getOrInstall(.init(4, 2, 3)));
    try t.expectError(error.TooManyRoutes, router.getOrInstall(slots[0].route));
    try t.expect(router.registry.find(slots[0].route) == null);
    try t.expectEqual(2, direct.live);
}

test "reload preconnects a bounded batch, skips on-demand bindings and retries failed installs" {
    const t = std.testing;
    const foundation = @import("../foundation/mod.zig");
    const xev = @import("xev");
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var packets = try @import("../io/mod.zig").handoff.LocalPacketRouter.init(t.io, t.allocator, 1, 4);
    defer packets.deinit();
    var server = try @import("../reactor/mod.zig").server.ServerDriver.init(t.allocator, .{
        .cert_file = "server.crt",
        .key_file = "server.key",
        .bind_address = .{ 127, 0, 0, 1 },
    }, 1, 0, &loop, null, &packets, .{ .client = null });
    defer server.deinit();
    server.start(.{});
    const addr = server.io_loop.getLocalAddr();
    var resolver = @import("testing.zig").StaticResolver{ .address = addr };
    const endpoints = [_]@import("config.zig").Endpoint{.{ .host = "127.0.0.1", .port = addr.getPort() }};
    var slots: [install_budget + 2]catalog.RouteEntry = undefined;
    for (&slots, 0..) |*entry, i| entry.* = .{
        .route = .init(9, 2, @intCast(i)),
        .config = .{ .quic = .{ .endpoints = &endpoints, .client = .{ .verify_cert = false } } },
    };
    var publication: foundation.realm.RoutingPublication = .{};
    const directory = catalog.RouteCatalog{ .slots = &slots, .publication = &publication };
    var pool = try @import("testing.zig").testPool(&loop);
    defer pool.deinit();
    var direct = try DirectFactory.init(t.allocator, resolver.asResolver(), &pool, slots.len);
    defer direct.deinit();
    var nats = NatsFactory{ .allocator = t.allocator, .io = t.io, .loop = &loop };
    defer nats.deinit();
    var router = Router{ .registry = .init(t.allocator) };
    defer router.deinit();
    try router.attach(.{ .catalog = &directory, .direct = &direct, .nats = &nats });
    try t.expectError(error.RouteNotFound, router.getOrInstall(slots[0].route));
    publication.publish(.{ .names = 1, .routes = slots.len });
    const early = try router.getOrInstall(slots[0].route);

    // One transient registration failure at the end of the first batch.
    const full = direct.slots;
    defer direct.slots = full;
    direct.slots = full[0 .. install_budget - 1];
    router.maintain(0);
    try t.expectEqual(install_budget - 1, router.routeStats().installed);
    try t.expectEqual(1, router.routeStats().install_failures);
    direct.slots = full;
    router.maintain(1);
    try t.expectEqual(slots.len - 1, router.routeStats().installed);
    try t.expect(router.registry.find(slots[install_budget - 1].route) == null);
    router.maintain(maintenance_interval_us);
    try t.expectEqual(early.id(), (try router.getOrInstall(slots[0].route)).id());
    try t.expectEqual(slots.len, direct.live);
    try t.expectEqual(0, router.routeStats().ready);

    for (0..2000) |_| {
        try loop.run(.no_wait);
        if (router.routeStats().ready == slots.len) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.ConnectionTimeout;
    try t.expectEqual(Router.RouteStats{
        .names = 1,
        .published = slots.len,
        .installed = slots.len,
        .ready = slots.len,
        .install_failures = 1,
    }, router.routeStats());
}
