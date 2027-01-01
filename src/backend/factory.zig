//! 每个 Worker 独占一个直连工厂。实例持有本线程的 xev 句柄和池引用，
//! 因此启动预建和热加载后的按需创建都必须在所属 Worker 上完成。
//! 注册表借用实例地址，预分配的槽位用尽后不能通过扩容搬迁。

const std = @import("std");
const xev = @import("xev");

const foundation = @import("../foundation/mod.zig");

const direct = @import("direct.zig");
const pool_mod = @import("pool.zig");
const registry = @import("registry.zig");

const DirectTransport = direct.DirectTransport;

pub const Error = error{
    /// 槽位用尽：本 Worker 能承载的直连路由数达到 `capacity`。
    TooManyRoutes,
    OutOfMemory,
};

pub const DirectFactory = struct {
    allocator: std.mem.Allocator,
    resolver: foundation.resolver.Resolver,
    /// 每 Worker 一份的共享传输设施；**借用**，销毁顺序上它必须晚于本工厂。
    pool: *pool_mod.BackendPool,

    /// 实例仓库；`live` 之前的槽位已建好且地址稳定。
    slots: []DirectTransport,
    live: usize = 0,

    pub fn init(
        allocator: std.mem.Allocator,
        resolver: foundation.resolver.Resolver,
        pool: *pool_mod.BackendPool,
        capacity: usize,
    ) Error!DirectFactory {
        const slots = try allocator.alloc(DirectTransport, capacity);
        return .{
            .allocator = allocator,
            .resolver = resolver,
            .pool = pool,
            .slots = slots,
        };
    }

    /// 销毁全部已建实例。
    ///
    /// 必须早于 `pool` 销毁：每个 transport 在 deinit 里会把连接从池的索引上摘掉、
    /// 把接收槽位还回来。
    pub fn deinit(self: *DirectFactory) void {
        for (self.slots[0..self.live]) |*transport| transport.deinit();
        self.allocator.free(self.slots);
        self.live = 0;
    }

    /// 某条路由的副本分配失败时，下轮再试，继续推进其余路由。
    pub fn maintain(self: *DirectFactory, now: u64) void {
        for (self.slots[0..self.live]) |*instance| instance.maintain(now) catch continue;
    }

    /// 仅创建实例。若登记失败，调用方负责立即 discard。
    pub fn create(self: *DirectFactory, scope: registry.ScopedRoute, config: direct.DirectConfig) Error!*DirectTransport {
        if (self.live == self.slots.len) return Error.TooManyRoutes;

        const slot = &self.slots[self.live];
        slot.* = DirectTransport.init(
            self.allocator,
            config,
            self.resolver,
            scope.realm,
            self.pool,
        );
        self.live += 1;
        return slot;
    }

    /// 回滚刚刚创建、但没能登记进路由注册表的实例。
    ///
    /// 只允许回滚最后一个槽位：更早的实例地址可能已经存进注册表，移动或销毁它都会
    /// 留下悬空指针。`Routes.install` 在 create 后立即 register，失败时正好
    /// 满足这个约束；回滚后同一路由下一次请求仍可重试，不会慢慢吃光工厂容量。
    pub fn discard(self: *DirectFactory, instance: *DirectTransport) void {
        std.debug.assert(self.live > 0);
        std.debug.assert(instance == &self.slots[self.live - 1]);
        instance.deinit();
        self.live -= 1;
    }
};

// ============================================================================
// 测试
// ============================================================================

const StaticResolver = @import("testing.zig").StaticResolver;

test "the factory hands out stable addresses and refuses to grow past capacity" {
    // 地址稳定是硬要求：注册表里存的是指针，槽位数组一旦搬迁，已登记的映射全变野指针。
    // 所以用满时必须明确报错，绝不能 realloc。
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    var pool = try @import("testing.zig").testPool(&loop);
    defer pool.deinit();

    var static_resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var factory = try DirectFactory.init(
        std.testing.allocator,
        static_resolver.asResolver(),
        &pool,
        2,
    );
    defer factory.deinit();

    const endpoints = [_]direct.Endpoint{.{ .host = "127.0.0.1", .port = 9000 }};
    const config = direct.DirectConfig{ .unique_endpoints = &endpoints };
    const first = try factory.create(.init(1, 0, 0), config);
    const second = try factory.create(.init(2, 0, 0), config);
    try std.testing.expect(first != second);
    // realm 随路由传进实例：它决定这条连接占用的共享接收槽位算在谁头上。
    try std.testing.expectEqual(@as(u16, 1), first.context.realm);
    try std.testing.expectEqual(@as(u16, 2), second.context.realm);

    try std.testing.expectError(
        Error.TooManyRoutes,
        factory.create(.init(3, 0, 0), config),
    );

    factory.discard(second);
    const replacement = try factory.create(.init(3, 0, 0), config);
    try std.testing.expectEqual(second, replacement);
}

test "direct maintenance skips failed slots and retries them without re-creating peers" {
    const t = std.testing;
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var pool = try @import("testing.zig").testPool(&loop);
    defer pool.deinit();
    var resolver = StaticResolver{ .address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 8443) };
    var factory = try DirectFactory.init(t.allocator, resolver.asResolver(), &pool, 3);
    defer factory.deinit();

    const endpoints = [_]direct.Endpoint{.{ .host = "127.0.0.1", .port = 9000 }};
    const first = try factory.create(.init(1, 0, 0), .{ .unique_endpoints = &.{} });
    const second = try factory.create(.init(2, 0, 0), .{ .unique_endpoints = &endpoints });
    factory.maintain(0);
    try t.expectEqual(0, first.conns.len);
    try t.expectEqual(1, second.conns.len);
    const id = second.conns[0].id;

    first.endpoints = &endpoints;
    factory.maintain(1);
    try t.expectEqual(1, first.conns.len);
    try t.expectEqual(id, second.conns[0].id);
    try t.expectEqual(2, pool.next_conn_id);
}
