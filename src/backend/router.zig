//! Each worker owns a registry. Direct routes borrow the process catalog and the
//! worker-local factory. Only the owner thread creates transports or polls them.

const std = @import("std");
const catalog = @import("catalog.zig");
const BackendPool = @import("pool.zig").BackendPool;
const DirectFactory = @import("factory.zig").DirectFactory;
const registry = @import("registry.zig");
const transport = @import("transport.zig");

/// DirectTransport maintains its own retry deadline. A low-frequency sweep
/// recovers idle routes without waiting for a new request to trigger a retry.
const maintenance_interval_us = std.time.us_per_s;

const DirectRoutes = struct {
    catalog: *const catalog.RouteCatalog,
    factory: *DirectFactory,

    /// Both eager and lazy registration must return a failed slot to the factory.
    fn install(self: DirectRoutes, table: *registry.TransportRegistry, entry: catalog.RouteEntry) !transport.BackendTransport {
        const instance = try self.factory.create(entry);
        errdefer self.factory.discardLast(instance);
        const result = instance.asTransport();
        try table.register(.direct, entry.route, result);
        return result;
    }
};

pub const Router = struct {
    registry: registry.TransportRegistry,
    direct: ?DirectRoutes = null,
    last_maintenance_us: ?u64 = null,

    pub fn deinit(self: *Router) void {
        // The factory frees transports before the shared receive pool goes away.
        self.registry.deinit();
    }

    /// Call once at startup. Failure aborts worker construction.
    pub fn attachDirect(self: *Router, declarations: *const catalog.RouteCatalog, factory: *DirectFactory) !void {
        std.debug.assert(self.direct == null);
        const direct = DirectRoutes{ .catalog = declarations, .factory = factory };
        for (declarations.entries()) |entry| _ = try direct.install(&self.registry, entry);
        self.direct = direct;
    }

    /// A reload only publishes declarations. Materialize a new route on the
    /// worker that needs it. Continuations use their original transport instead.
    pub fn find(self: *Router, scope: registry.ScopedRoute) ?transport.BackendTransport {
        if (self.registry.find(scope)) |found| return found;
        const direct = self.direct orelse return null;
        const entry = direct.catalog.find(scope) orelse return null;
        const instance = direct.install(&self.registry, entry) catch |err| {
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
        const routes = self.direct orelse return .{
            .connections = 0,
            .recv_slots_used = 0,
            .recv_slots_capacity = 0,
            .pending_failures = 0,
        };
        return routes.factory.pool.stats();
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
        const direct = self.direct orelse return false;
        return self.registry.getCount(.relay) == 0 and direct.factory.pool.idle();
    }
};

fn onBackendReady(_: ?*anyopaque, err: ?transport.TransportError) void {
    if (err) |e| {
        std.log.err("[BACKEND] transport connect failed: {}", .{e});
    } else {
        std.log.info("[BACKEND] transport ready", .{});
    }
}
