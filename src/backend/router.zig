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

    /// Both eager and lazy registration must return a failed slot to the factory.
    fn install(self: Routes, table: *registry.TransportRegistry, entry: catalog.RouteEntry) !transport.BackendTransport {
        switch (entry.config) {
            .quic => {
                const instance = try self.direct.create(entry);
                errdefer self.direct.discardLast(instance);
                const result = instance.asTransport();
                try table.register(.direct, entry.route, result);
                return result;
            },
            .nats => |cfg| {
                const instance = try self.nats.create(entry.route, cfg);
                errdefer self.nats.discard(instance);
                const result = instance.asTransport();
                try table.register(.relay, entry.route, result);
                return result;
            },
        }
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
    pub fn find(self: *Router, scope: registry.ScopedRoute) ?transport.BackendTransport {
        if (self.registry.find(scope)) |found| return found;
        const routes = self.routes orelse return null;
        const entry = routes.catalog.find(scope) orelse return null;
        const instance = routes.install(&self.registry, entry) catch |err| {
            std.log.warn("[ROUTE] cannot install realm={} group=0x{x} route=0x{x}: {s}", .{
                scope.realm, scope.route.group, scope.route.route_key, @errorName(err),
            });
            return null;
        };
        std.log.info("[ROUTE] transport created on demand: realm={} group=0x{x} route=0x{x}", .{
            scope.realm, scope.route.group, scope.route.route_key,
        });
        instance.resolve(scope.route, onBackendReady, null);
        return instance;
    }

    /// DATA and FIN must use the original transport. Never create a new link
    /// for a continuation, even if a new route now resolves to the same scope.
    pub fn boundTransport(self: *const Router, scope: registry.ScopedRoute, id: usize) ?transport.BackendTransport {
        const current = self.registry.find(scope) orelse return null;
        return if (current.id() == id) current else null;
    }

    pub fn cancel(self: *Router, id: usize, stream: u64) void {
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
        self.resolveRegistered(onBackendReady);
    }

    pub fn maintain(self: *Router, now: u64) void {
        if (self.last_maintenance_us) |last| {
            if (now -| last < maintenance_interval_us) return;
        }
        self.last_maintenance_us = now;
        // Registering a fresh callback on each tick would grow the wait list
        // while a replica is connecting.
        self.resolveRegistered(null);
        if (self.routes) |routes| routes.nats.maintain();
    }

    fn resolveRegistered(self: *Router, callback: ?transport.ResolveCallback) void {
        var it = self.entries();
        while (it.next()) |entry| entry.transport.resolve(entry.scope.route, callback, null);
    }

    pub fn entries(self: *const Router) registry.TransportRegistry.Iterator {
        return self.registry.iterator();
    }

    /// The direct pool has no information about relay traffic.
    pub fn idle(self: *const Router) bool {
        const routes = self.routes orelse return false;
        return routes.nats.pending_routes == 0 and routes.direct.pool.idle();
    }
};

fn onBackendReady(_: ?*anyopaque, err: ?transport.TransportError) void {
    if (err) |e| {
        std.log.err("[BACKEND] transport connect failed: {}", .{e});
    } else {
        std.log.info("[BACKEND] transport ready", .{});
    }
}
