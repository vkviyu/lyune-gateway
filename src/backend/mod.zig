//! backend —— 后端出口组件层
//!
//! 抽象网关到后端服务的通信方式，向 Worker 提供统一的 BackendTransport 接口：
//!   - transport：BackendTransport 接口定义（vtable + 类型擦除）；
//!   - registry：ScopedRoute → BackendTransport 的路由注册表；
//!   - pool：每 Worker 按配置复用 QUIC 客户端，共享一份接收槽位池；
//!   - catalog：进程级共享的路由声明目录（定容 + 原子长度，支持运行期追加）；
//!   - factory：每 Worker 一份的直连实例工厂与仓库（实例只能在自己线程上创建）；
//!   - router：路由查找、按需安装与后台维护；
//!   - replica：单个目标的 DNS、连接代际与控制事件；
//!   - direct：直连 QUIC 后端的实现（一个实例对应一条路由/一个逻辑服务，内部连接池管理其副本连接）。
//!
//!   - nats：每个具名中继后端共享一条 Core NATS 连接，按路由独立管理流和回程。

pub const transport = @import("transport.zig");
pub const registry = @import("registry.zig");
pub const pool = @import("pool.zig");
pub const catalog = @import("catalog.zig");
pub const factory = @import("factory.zig");
pub const direct = @import("direct.zig");

pub const Routes = @import("router.zig").Routes;
pub const shutdownRelay = @import("nats/broker.zig").shutdownLibrary;
pub const Router = @import("router.zig").Router;
pub const StreamHandle = transport.StreamHandle;
pub const BackendTransport = transport.BackendTransport;
pub const TransportError = transport.TransportError;
pub const TransportRegistry = registry.TransportRegistry;
pub const RouteId = registry.RouteId;
pub const ScopedRoute = registry.ScopedRoute;
pub const RealmId = registry.RealmId;
pub const BackendPool = pool.BackendPool;
pub const RouteCatalog = catalog.RouteCatalog;
pub const RouteEntry = catalog.RouteEntry;
pub const NatsFactory = @import("nats/factory.zig");
pub const DirectFactory = factory.DirectFactory;
pub const DirectTransport = direct.DirectTransport;
pub const DirectConfig = direct.DirectConfig;
pub const BackendConfig = @import("config.zig").BackendConfig;
pub const NatsConfig = @import("config.zig").NatsConfig;

test {
    @import("std").testing.refAllDecls(@This());
    _ = @import("integration_test.zig");
    _ = @import("nats/transport_test.zig");
}
