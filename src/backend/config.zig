//! 路由声明及工厂共享的后端配置。所有字符串和副本列表均借用自进程配置。
const quic = @import("../quic/mod.zig");

/// 后端服务的一个实例地址。
pub const Endpoint = struct {
    /// 后端主机（可以是域名，由传输内部异步 DNS 解析）
    host: [:0]const u8,
    port: u16,
};

/// 直连传输配置
pub const DirectConfig = struct {
    /// 本逻辑服务的副本列表（同一服务的多实例，不同 host:port）。
    /// 将来接 etcd/Consul 动态副本时，只替换这份列表的来源，接口不变。
    endpoints: []const Endpoint,
    /// ALPN 协议标识；与客户端侧同一个字符串，协议版本活在这里。
    alpn: [:0]const u8 = "lyune/2",
    /// 是否验证服务器证书
    verify_cert: bool = true,
    /// 根证书文件路径（可选）
    root_cert_file: ?[:0]const u8 = null,
    /// 网关向后端出示的客户端证书；与 `key_file` 同时给出才生效（设计文档 §10.1）。
    ///
    /// 有了它，"网关 ↔ 后端双向认证"这个不变量不需要任何额外状态机就成立：对端校验
    /// 失败意味着 QUIC 握手不会完成，连接永远到不了 `ready`，于是"认证失败"与
    /// "没有可用 transport"是同一件事。
    ///
    /// 它同时是后端控制通道（§7.2 的 `kick_off` / `join_group` / `leave_group`）的全部
    /// 安全依据：少了它，任何能连上后端端口的东西都能冒充后端，进而指挥网关断开任意
    /// 连接、把任意连接放进任意组。
    cert_file: ?[:0]const u8 = null,
    /// 与 `cert_file` 配对的私钥。
    key_file: ?[:0]const u8 = null,
    /// QUIC 空闲超时（毫秒）
    idle_timeout_ms: u64 = 30_000,
    /// QUIC 拥塞控制算法
    congestion_algorithm: quic.config.Config.CongestionAlgorithm = .bbr,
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
