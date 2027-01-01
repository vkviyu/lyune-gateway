//! Temporary, single-writer diff of two validated gateway configurations.
//! Preserve input order for additions. Comparisons never consult or mutate
//! the live catalog, and no pointer into the plan is published to Workers.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const backend = @import("../backend/mod.zig");
const GatewayConfig = foundation.config.GatewayConfig;
const same = foundation.config.eql;
const Plan = @This();

const Route = struct { scope: backend.ScopedRoute, name: []const u8 };
arena: std.heap.ArenaAllocator,
// The parsed configuration owns these profiles until publication finishes.
backends: std.json.ArrayHashMap(GatewayConfig.Backend),
names: std.ArrayList(foundation.realm.Table.Entry) = .empty,
routes: std.ArrayList(Route) = .empty,

pub fn deinit(self: *Plan) void {
    self.arena.deinit();
}

pub fn init(parent: std.mem.Allocator, old: ?GatewayConfig, next: GatewayConfig) !Plan {
    var plan = Plan{ .arena = .init(parent), .backends = next.backends };
    errdefer plan.deinit();
    const scratch = plan.arena.allocator();

    // Track unmatched declarations by identity. A leftover key means removal,
    // even if a new key replaced it and the two configurations have equal size.
    var realms: std.AutoHashMapUnmanaged(u16, *const GatewayConfig.Realm) = .empty;
    var names: std.StringHashMapUnmanaged(u16) = .empty;
    var routes: std.AutoHashMapUnmanaged(backend.ScopedRoute, []const u8) = .empty;
    if (old) |base| {
        if (!same(base.runtime, next.runtime) or !same(base.listeners, next.listeners) or
            !same(base.cluster, next.cluster)) return error.RestartRequired;
        for (base.backends.map.keys(), base.backends.map.values()) |name, profile| {
            if (!same(profile, next.backends.map.get(name) orelse return error.BackendRemoved)) return error.BackendChanged;
        }
        for (base.realms) |*realm| {
            try realms.putNoClobber(scratch, realm.id, realm);
            for (realm.server_names) |name| {
                try names.putNoClobber(scratch, try std.ascii.allocLowerString(scratch, name), realm.id);
            }
            for (realm.routes) |route| {
                try routes.putNoClobber(scratch, .init(realm.id, route.group, route.route_key), route.backend);
            }
        }
    }

    for (next.realms) |realm| {
        const policy = try realm.policy();
        if (realms.fetchRemove(realm.id)) |prior| {
            const prev = prior.value;
            if (prev.default != realm.default or prev.auth != realm.auth or
                !same(try prev.policy(), policy)) return error.RealmChanged;
        }
        for (realm.server_names) |name| {
            if (names.count() != 0) {
                if (names.fetchRemove(try std.ascii.allocLowerString(scratch, name))) |prior| {
                    if (prior.value != realm.id) return error.RealmRemoved;
                    continue;
                }
            }
            try plan.names.append(scratch, .{ .sni = name, .realm = realm.id, .policy = policy });
        }
        for (realm.routes) |route| {
            const scope = backend.ScopedRoute.init(realm.id, route.group, route.route_key);
            if (routes.fetchRemove(scope)) |prior| {
                if (!std.mem.eql(u8, prior.value, route.backend)) return error.RouteChanged;
                continue;
            }
            try plan.routes.append(scratch, .{ .scope = scope, .name = route.backend });
        }
    }
    if (realms.count() != 0 or names.count() != 0) return error.RealmRemoved;
    if (routes.count() != 0) return error.RouteRemoved;
    return plan;
}
