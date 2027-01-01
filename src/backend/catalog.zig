//! 后端路由目录
//!
//! 回答一个问题：**`ScopedRoute(realm, group, route_key)` 对应哪个后端配置。**
//! 它是"配置里声明了什么"，而 `TransportRegistry` 是"这个 Worker 已经建好了什么"——
//! 两者刻意分开，因为前者是进程级共享的声明，后者是每 Worker 私有的实例。
//!
//! ## 为什么要有它
//!
//! 新增接入方必须不重启（设计文档 §12.5），而"新增一个 realm"只登记 SNI 是没用的：
//! 那个 realm 的客户端能连上，但每次交换都 `route not found`，也无法认证。所以路由声明
//! 也要能在运行期追加。
//!
//! ## 与 realm 表同一套并发形态
//!
//! 定容 slab + 原子长度，语义与 `foundation/realm.zig` 的 `Table` 完全一致：
//!
//! - 启动期按 `capacity` 一次分配，运行期只填后面的空位；
//! - **已登记部分只读、永不移动、永不释放**，所以正在查表的读者不可能踩到搬迁或悬垂；
//! - 写者先填好槽位，再用 release 序发布长度；读者用 acquire 序读长度，因此读到的长度
//!   所覆盖的槽位内容必定已经写完。
//!
//! app/config.zig 的 appendRouting 是唯一写入路径，一次发布路由和对应的 SNI。
//! 不支持删除：一条还有在途交换的路由没有安全的移除时机，而"上线一个新接入方"只需要追加。
//!
//! 配置中的端点、主题前缀和路径等切片借用别处的内存，那块内存的生命周期必须覆盖整个进程
//! 运行期（启动期那批由 `RuntimeConfig` 持有，运行期追加的由 `Reloader` 持有）。

const std = @import("std");
const RoutingPublication = @import("../foundation/mod.zig").realm.RoutingPublication;

const backend_config = @import("config.zig");
const registry = @import("registry.zig");

const ScopedRoute = registry.ScopedRoute;

/// 一条后端路由的声明。
pub const RouteEntry = struct {
    route: ScopedRoute = .{},
    config: backend_config.BackendConfig = .{ .quic = .{ .unique_endpoints = &.{} } },
};

/// 进程级共享的后端路由目录。
pub const RouteCatalog = struct {
    /// 定容槽位。已发布的前缀只读。
    slots: []RouteEntry = &.{},
    publication: ?*RoutingPublication = null,
    /// Writer-only capacity accounting. Workers read the published prefix.
    direct_connections: usize = 0,

    pub fn published(self: *const RouteCatalog) RoutingPublication.Counts {
        return RoutingPublication.read(self.publication);
    }

    /// 已登记的条目（只读视图）。
    pub fn entries(self: *const RouteCatalog) []const RouteEntry {
        return self.slots[0..self.published().routes];
    }

    /// 查一条路由的声明。
    ///
    /// 运行时只在 Worker 的 TransportRegistry 未命中时扫描。
    pub fn find(self: *const RouteCatalog, route: ScopedRoute) ?RouteEntry {
        for (self.entries()) |entry| {
            if (@as(u32, @bitCast(entry.route)) == @as(u32, @bitCast(route))) return entry;
        }
        return null;
    }
};

test "one publication exposes an SNI policy together with its scoped route" {
    const Table = @import("../foundation/mod.zig").realm.Table;
    const a = ScopedRoute.init(1, 2, 3);
    const b = ScopedRoute.init(2, 2, 3);
    var slots = [_]RouteEntry{ .{ .route = a }, .{ .route = b } };
    var names = [_]Table.Entry{.{
        .sni = "second.local",
        .realm = b.realm,
        .policy = .{ .required = true, .route = b.route },
    }};
    var publication: RoutingPublication = .{};
    publication.publish(.{ .routes = 1 });
    const catalog = RouteCatalog{ .slots = &slots, .publication = &publication };
    const table = Table{ .slots = &names, .publication = &publication };
    try std.testing.expectEqual(a, catalog.find(a).?.route);
    try std.testing.expect(catalog.find(b) == null);
    try std.testing.expect(catalog.find(.init(1, 2, 4)) == null);
    try std.testing.expect(table.match("second.local") == null);

    publication.publish(.{ .names = 1, .routes = 2 });
    const entry = table.match("second.local").?;
    try std.testing.expectEqual(b, catalog.find(.scoped(entry.realm, entry.policy.route.?)).?.route);
    try std.testing.expectEqual(a, catalog.find(a).?.route);
}
