//! foundation —— 基础设施组件层
//!
//! Shared facilities and realm policy. Route identifiers are value types from
//! protocol. No dependency on a transport, driver or worker is permitted here.

pub const FixedIndex = @import("fixed_index.zig").FixedIndex;
pub const backoff = @import("backoff.zig");
pub const config = @import("config.zig");
pub const err = @import("errors.zig");
pub const readiness = @import("readiness.zig");
pub const net = @import("net.zig");
/// 选址：`(realm, dest_id)` 的 home 节点与 Raw QUIC 首包的 Worker 提示（见 protocol_design §8.5）。
pub const placement = @import("placement.zig");
/// 按 realm 的加权准入：共享定容池上的公平上限（见 protocol_design §12.4）。
pub const quota = @import("quota.zig");
/// 隔离域：标识只在其内部唯一的管理边界，由 TLS SNI 确定（见 protocol_design §12）。
pub const realm = @import("realm.zig");
/// 异步 DNS 解析组件：接口 Resolver + c-ares 实现 resolver.Cares（见 resolver/ 子目录）。
pub const resolver = @import("resolver/mod.zig");
pub const time = @import("time.zig");

test {
    @import("std").testing.refAllDecls(@This());
    _ = resolver;
}
