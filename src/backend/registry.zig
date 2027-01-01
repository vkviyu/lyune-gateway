//! 每个 Worker 只有一份追加式路由索引。传输方式在创建实例时已确定。
//! 注册表借用工厂持有的实例，不关闭连接，也不提供跨 realm 的默认出口。
const std = @import("std");
const api = @import("transport.zig");
const BackendTransport = api.BackendTransport;
pub const RouteId = @import("../protocol/mod.zig").frame.RouteId;
pub const RealmId = @import("../foundation/mod.zig").realm.RealmId;

/// realm 来自连接，客户端只能提供 group 和 route_key。
pub const ScopedRoute = packed struct(u32) {
    route: RouteId = .{},
    realm: RealmId = @import("../foundation/mod.zig").realm.default_realm,

    pub fn init(realm: RealmId, group: u8, route_key: u8) ScopedRoute {
        return scoped(realm, .init(group, route_key));
    }

    pub fn scoped(realm: RealmId, route: RouteId) ScopedRoute {
        return .{ .realm = realm, .route = route };
    }
};

pub const TransportRegistry = struct {
    allocator: std.mem.Allocator,
    bindings: std.array_hash_map.Auto(ScopedRoute, BackendTransport) = .empty,
    // Append-only bindings have stable indices even when a reload reallocates
    // their storage. Cancellation and credit resumption need no route scan.
    index_by_id: std.AutoHashMapUnmanaged(usize, usize) = .empty,

    pub fn init(allocator: std.mem.Allocator) TransportRegistry {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *TransportRegistry) void {
        self.index_by_id.deinit(self.allocator);
        self.bindings.deinit(self.allocator);
    }

    /// 绑定后禁止替换。已有请求的 DATA、取消和回程仍依赖该实例的身份。
    pub fn register(self: *TransportRegistry, scope: ScopedRoute, transport: BackendTransport) !void {
        const slot = try self.bindings.getOrPut(self.allocator, scope);
        if (slot.found_existing) return error.DuplicateRoute;
        slot.value_ptr.* = transport;
        errdefer _ = self.bindings.pop();
        const reverse = try self.index_by_id.getOrPut(self.allocator, transport.id());
        if (!reverse.found_existing) reverse.value_ptr.* = slot.index;
    }

    pub fn find(self: *const TransportRegistry, scope: ScopedRoute) ?BackendTransport {
        return self.bindings.get(scope);
    }

    pub fn findById(self: *const TransportRegistry, id: usize) ?BackendTransport {
        const index = self.index_by_id.get(id) orelse return null;
        return self.bindings.values()[index];
    }

    pub const Entry = struct { scope: ScopedRoute, transport: BackendTransport };

    /// 回程处理可能按需安装新路由，导致数组搬迁。只快照长度，每次按值
    /// 取得条目，追加的路由留给下一轮。已登记的行不能在遍历中删除或重排。
    pub const Iterator = struct {
        registry: *const TransportRegistry,
        end: usize,
        index: usize = 0,

        pub fn next(self: *Iterator) ?Entry {
            if (self.index == self.end) return null;
            const bindings = &self.registry.bindings;
            std.debug.assert(bindings.count() >= self.end);
            defer self.index += 1;
            return .{
                .scope = bindings.keys()[self.index],
                .transport = bindings.values()[self.index],
            };
        }
    };

    pub fn iterator(self: *const TransportRegistry) Iterator {
        return .{ .registry = self, .end = self.bindings.count() };
    }
};

const Stub = struct {
    // Non-zero size gives each stub a distinct transport identity.
    byte: u8 = 0,

    fn transport(self: *Stub) BackendTransport {
        return BackendTransport.init(Stub, self);
    }

    pub fn resolveImpl(_: *Stub, _: ?api.ResolveCallback) void {}
    pub fn sendStreamImpl(_: *Stub, handle: ?api.StreamHandle, _: []const u8, _: bool) api.TransportError!api.StreamHandle {
        return handle orelse 0;
    }
    pub fn receiveImpl(_: *Stub) ?api.Receive {
        return null;
    }
    pub fn releaseRecvImpl(_: *Stub, _: api.TransportRecv) void {}
};

test "a scoped route requires an exact match on all three fields" {
    const t = std.testing;
    var registry = TransportRegistry.init(t.allocator);
    defer registry.deinit();
    var a = Stub{};
    var b = Stub{};
    try registry.register(.init(7, 1, 0), a.transport());
    try registry.register(.init(7, 1, 1), b.transport());
    try t.expectEqual(a.transport().id(), registry.find(.init(7, 1, 0)).?.id());
    try t.expectEqual(b.transport().id(), registry.find(.init(7, 1, 1)).?.id());
    try t.expect(registry.find(.init(7, 1, 2)) == null);
    try t.expect(registry.find(.init(7, 2, 0)) == null);
    try t.expect(registry.find(.init(0, 1, 0)) == null);
}

test "the same route in different realms resolves independently with no fallback" {
    const t = std.testing;
    var registry = TransportRegistry.init(t.allocator);
    defer registry.deinit();
    var a = Stub{};
    var b = Stub{};
    try registry.register(.init(0, 255, 255), a.transport());
    try registry.register(.init(65535, 255, 255), b.transport());
    try t.expectEqual(a.transport().id(), registry.find(.init(0, 255, 255)).?.id());
    try t.expectEqual(b.transport().id(), registry.find(.init(65535, 255, 255)).?.id());
    try t.expect(registry.find(.init(8, 255, 255)) == null);
}

test "duplicate registration preserves both forward and reverse lookup" {
    const t = std.testing;
    var registry = TransportRegistry.init(t.allocator);
    defer registry.deinit();
    var a = Stub{};
    var b = Stub{};
    const key = ScopedRoute.init(1, 2, 3);
    try registry.register(key, a.transport());
    try t.expectError(error.DuplicateRoute, registry.register(key, b.transport()));
    try t.expectEqual(a.transport().id(), registry.find(key).?.id());
    try t.expectEqual(a.transport().id(), registry.findById(a.transport().id()).?.id());
    try t.expect(registry.findById(b.transport().id()) == null);
    try t.expectEqual(1, registry.bindings.count());
}

test "registration during a poll can reallocate storage without changing the current pass" {
    const t = std.testing;
    var registry = TransportRegistry.init(t.allocator);
    defer registry.deinit();
    var stub = Stub{};
    const transport = stub.transport();
    try registry.register(.init(1, 1, 0), transport);
    try registry.register(.init(2, 1, 0), transport);
    var poll = registry.iterator();
    try t.expectEqual(1, poll.next().?.scope.realm);
    for (3..260) |i| try registry.register(.init(@intCast(i), 1, 0), transport);
    try t.expectEqual(2, poll.next().?.scope.realm);
    try t.expect(poll.next() == null);

    var next_poll = registry.iterator();
    for (1..260) |i| {
        const entry = next_poll.next().?;
        try t.expectEqual(i, entry.scope.realm);
        try t.expectEqual(transport.id(), entry.transport.id());
    }
    try t.expect(next_poll.next() == null);
    try t.expectEqual(1, registry.index_by_id.count());
    try t.expectEqual(transport.id(), registry.findById(transport.id()).?.id());
}

test "a failed reverse lookup allocation does not publish a partial binding" {
    const t = std.testing;
    var registry = TransportRegistry.init(t.allocator);
    defer registry.deinit();
    var stub = Stub{};
    const key = ScopedRoute.init(2, 3, 4);
    try registry.bindings.ensureUnusedCapacity(t.allocator, 1);
    {
        registry.allocator = t.failing_allocator;
        defer registry.allocator = t.allocator;
        try t.expectError(error.OutOfMemory, registry.register(key, stub.transport()));
    }
    try t.expectEqual(null, registry.find(key));
    try t.expectEqual(null, registry.findById(stub.transport().id()));
    try registry.register(key, stub.transport());
    try t.expectEqual(stub.transport().id(), registry.findById(stub.transport().id()).?.id());
}
