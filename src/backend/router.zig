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

    /// Publish the binding only after creation. Both startup and lazy installs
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

    pub fn deinit(self: *Router) void {
        // The factory frees transports before the shared receive pool goes away.
        self.registry.deinit();
    }

    /// Call once at startup. Failure aborts worker construction.
    pub fn attach(self: *Router, routes: Routes) !void {
        std.debug.assert(self.routes == null);
        for (routes.catalog.entries()) |entry| _ = try routes.install(&self.registry, entry);
        self.routes = routes;
    }

    /// A reload only publishes declarations. Materialize a new route on the
    /// worker that needs it. Continuations use their original transport instead.
    pub fn getOrInstall(self: *Router, scope: registry.ScopedRoute) !transport.BackendTransport {
        if (self.registry.find(scope)) |found| return found;
        const routes = self.routes orelse return error.RouteNotFound;
        const entry = routes.catalog.find(scope) orelse return error.RouteNotFound;
        const instance = routes.install(&self.registry, entry) catch |err| {
            std.log.warn("[ROUTE] cannot install realm={} group=0x{x} route=0x{x}: {s}", .{
                scope.realm, scope.route.group, scope.route.route_key, @errorName(err),
            });
            return err;
        };
        std.log.info("[ROUTE] transport created on demand: realm={} group=0x{x} route=0x{x}", .{
            scope.realm, scope.route.group, scope.route.route_key,
        });
        instance.resolve(.{ .callback = onBackendReady });
        return instance;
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

    pub fn start(self: *Router) void {
        self.resolveRegistered(.{ .callback = onBackendReady });
    }

    pub fn maintain(self: *Router, now: u64) void {
        if (self.last_maintenance_us) |last| {
            if (now -| last < maintenance_interval_us) return;
        }
        self.last_maintenance_us = now;
        // A maintenance sweep leaves the initial readiness notification intact.
        self.resolveRegistered(null);
        if (self.routes) |routes| routes.nats.maintain();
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
    const full_catalog = catalog.RouteCatalog{ .slots = &slots, .len = .init(1) };
    router.routes = .{ .catalog = &full_catalog, .direct = &direct, .nats = &nats };
    try t.expectError(error.RouteNotFound, router.getOrInstall(.init(4, 2, 3)));
    try t.expectError(error.TooManyRoutes, router.getOrInstall(slots[0].route));
    try t.expect(router.registry.find(slots[0].route) == null);
    try t.expectEqual(2, direct.live);
}
