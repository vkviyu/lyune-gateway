//! 路由声明及工厂共享的后端配置。所有字符串和副本列表均借用自进程配置。
const std = @import("std");
const quic = @import("../quic/mod.zig");

/// 后端服务的一个实例地址。
pub const Endpoint = struct {
    /// 后端主机（可以是域名，由传输内部异步 DNS 解析）
    host: [:0]const u8,
    port: u16,

    pub fn matches(self: Endpoint, host: []const u8, port: u16) bool {
        return self.port == port and std.mem.eql(u8, self.host, host);
    }
};

/// 地址按路由持有。Worker 只按端点配置复用出站 QUIC 客户端，
/// 每个副本仍然保有自己的连接、代次和回程队列。
pub const DirectConfig = struct {
    /// 配置编译时已按 host 和 port 去重，保留首次出现的轮询顺序。
    unique_endpoints: []const Endpoint,
    client: quic.Config = .{},
};

/// Every route referencing the same name shares a broker connection on its Worker.
pub const NatsConfig = struct {
    name: []const u8,
    servers: []const [:0]const u8,
    prefix: []const u8,
    root_cert_file: ?[:0]const u8 = null,
    cert_file: ?[:0]const u8 = null,
    key_file: ?[:0]const u8 = null,
    credentials_file: ?[:0]const u8 = null,
    connect_timeout_ms: u32,
    reconnect_wait_ms: u32,
    idle_timeout_ms: u64,
    max_pending_messages: u32,
    max_pending_bytes: u32,
    max_inflight: u32,
};

pub const BackendConfig = union(enum) {
    quic: DirectConfig,
    nats: NatsConfig,
};
