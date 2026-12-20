const std = @import("std");

const placement = @import("placement.zig");

/// JSON 配置通过结构解析后可能返回的业务校验错误。
pub const ConfigError = error{
    InvalidConfig,
    InvalidPort,
    InvalidThreadCount,
    InvalidPollInterval,
    InvalidQuicConfig,
    InvalidWssConfig,
    InvalidBackendConfig,
    InvalidClusterConfig,
    InvalidAuthConfig,
    InvalidRealmConfig,
};

/// `gateway.json` 的严格 schema；未知或缺失必填字段会在加载阶段失败。
pub const GatewayConfig = struct {
    runtime: Runtime = .{},
    listeners: Listeners,
    backends: std.json.ArrayHashMap(Backend),
    realms: []const Realm,
    cluster: Cluster = .{},

    pub const Runtime = struct {
        workers: u16 = 1,
        node_id: u16 = 1,
        /// Worker maintenance cadence. Backend replies are drained on I/O readiness.
        backend_poll_interval_ms: u64 = 10,
        backend_receive_slots_per_worker: usize = 1024,
        realm_capacity: usize = 256,
        route_capacity: usize = 256,
    };
    pub const Listeners = struct {
        tls: struct { certificate_file: []const u8, private_key_file: []const u8 },
        quic: struct {
            host: []const u8 = "0.0.0.0",
            port: u16 = 8443,
            max_connections: u32 = 10000,
            idle_timeout_ms: u64 = 30000,
            alpn: []const u8 = "lyune/2",
            congestion_control: []const u8 = "bbr",
            max_datagram_frame_size: u16 = 1200,
        },
        wss: ?Wss = null,
    };
    pub const Nats = struct {
        subject_prefix: []const u8,
        credentials_file: ?[]const u8 = null,
        connect_timeout_ms: u32 = 2_000,
        reconnect_wait_ms: u32 = 1_000,
        max_pending_messages: u32 = 1024,
        max_pending_bytes: u32 = 8 * 1024 * 1024,
        max_inflight: u32 = 4096,

        fn validate(self: Nats) ConfigError!void {
            if (self.subject_prefix.len == 0 or self.subject_prefix.len > 64 or
                self.connect_timeout_ms == 0 or self.connect_timeout_ms > 60_000 or
                self.reconnect_wait_ms == 0 or self.reconnect_wait_ms > 60_000 or
                self.max_pending_messages == 0 or self.max_pending_messages > std.math.maxInt(i32) or
                self.max_pending_bytes == 0 or self.max_pending_bytes > std.math.maxInt(i32) or
                self.max_inflight == 0) return error.InvalidBackendConfig;
            var parts = std.mem.splitScalar(u8, self.subject_prefix, '.');
            while (parts.next()) |part| {
                if (part.len == 0) return error.InvalidBackendConfig;
                for (part) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_') return error.InvalidBackendConfig;
            }
            if (self.credentials_file) |path| {
                if (path.len == 0 or std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidBackendConfig;
            }
        }
    };

    pub const Backend = struct {
        transport: enum { quic, nats },
        endpoints: []const struct { host: []const u8, port: u16 },
        tls: struct {
            enabled: bool = true,
            verify_certificate: bool = true,
            root_certificate_file: ?[]const u8 = null,
            client_certificate_file: ?[]const u8 = null,
            client_private_key_file: ?[]const u8 = null,
        } = .{},
        idle_timeout_ms: u64 = 30000,
        alpn: ?[]const u8 = null,
        congestion_control: ?[]const u8 = null,
        nats: ?Nats = null,

        fn validate(self: Backend) ConfigError!void {
            if (self.endpoints.len == 0 or self.idle_timeout_ms == 0 or
                self.idle_timeout_ms > std.math.maxInt(u64) / std.time.us_per_ms) return error.InvalidBackendConfig;
            const tls = self.tls;
            if (tls.enabled and tls.verify_certificate and tls.root_certificate_file == null) return error.InvalidBackendConfig;
            if ((tls.client_certificate_file == null) != (tls.client_private_key_file == null)) return error.InvalidBackendConfig;
            inline for (.{ tls.root_certificate_file, tls.client_certificate_file, tls.client_private_key_file }) |opt| {
                if (opt) |path| {
                    if (!tls.enabled or path.len == 0 or std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidBackendConfig;
                }
            }
            switch (self.transport) {
                .quic => {
                    if (!tls.enabled or self.nats != null) return error.InvalidBackendConfig;
                    const alpn = self.alpn orelse "lyune/2";
                    if (alpn.len == 0 or alpn.len > 255) return error.InvalidBackendConfig;
                    _ = parseCongestionControl(self.congestion_control orelse "bbr") catch return error.InvalidBackendConfig;
                },
                .nats => {
                    if (!tls.verify_certificate or self.alpn != null or self.congestion_control != null) return error.InvalidBackendConfig;
                    const opts = self.nats orelse return error.InvalidBackendConfig;
                    try opts.validate();
                },
            }
            for (self.endpoints) |ep| {
                if (ep.host.len == 0 or ep.port == 0 or std.mem.indexOfScalar(u8, ep.host, 0) != null) return error.InvalidBackendConfig;
                if (self.transport == .nats) {
                    // Only bare host names or IPs. URL components and embedded credentials are never accepted.
                    if (ep.host.len > 253) return error.InvalidBackendConfig;
                    if (std.mem.indexOfScalar(u8, ep.host, ':') != null) {
                        _ = std.Io.net.Ip6Address.parse(ep.host, ep.port) catch return error.InvalidBackendConfig;
                    } else {
                        for (ep.host) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '.' and c != '_') return error.InvalidBackendConfig;
                    }
                }
            }
        }
    };
    pub const Realm = struct {
        id: u16,
        default: bool = false,
        server_names: []const []const u8 = &.{},
        auth: enum { required, optional, disabled },
        routes: []const Route,

        pub fn policy(self: Realm) ConfigError!@import("realm.zig").Policy {
            var result = @import("realm.zig").Policy{ .required = self.auth == .required };
            for (self.routes) |route| {
                for (route.handles) |role| {
                    const slot = switch (role) {
                        .auth => &result.route,
                        .lifecycle => &result.lifecycle_route,
                    };
                    if (slot.* != null) return error.InvalidAuthConfig;
                    slot.* = .{ .group = route.group, .route_key = route.route_key };
                }
            }
            if ((self.auth == .disabled) != (result.route == null)) return error.InvalidAuthConfig;
            return result;
        }
    };
    pub const Route = struct {
        group: u8,
        route_key: u8,
        backend: []const u8,
        handles: []const enum { auth, lifecycle } = &.{},
    };

    pub const Wss = struct {
        host: []const u8 = "0.0.0.0",
        port: u16 = 8444,
        /// 浏览器 Origin 精确白名单。不支持通配符，避免把凭据可用范围无意放大。
        allowed_origins: []const []const u8 = &.{},
        /// 原生 WSS 客户端可能不带 Origin；只能通过这一项显式允许。
        allow_missing_origin: bool = false,
        /// 每 Worker 独立上限；总上限还受共享 ConnectionManager 容量约束。
        max_connections_per_worker: usize = 64,
        /// 单会话待发送明文字节和 record 数上限。可靠消息溢出会只关闭该慢会话。
        max_queued_bytes: usize = 256 * 1024,
        max_queued_records: usize = 64,
        /// TLS BIO pair 每个方向的定容缓冲。
        tls_bio_capacity: usize = 64 * 1024,
        handshake_timeout_ms: u64 = 5_000,
    };

    /// 网关集群身份、gossip、转发隧道和静态引导配置。
    pub const Cluster = struct {
        /// false 时不创建 membership socket/线程，单机部署保持零额外开销。
        enabled: bool = false,
        advertise_host: []const u8 = "127.0.0.1",
        advertise_port: u16 = 7946,
        /// 节点间原始 QUIC 包转发隧道端口，必须与 gossip 端口不同。
        forward_port: u16 = 7947,
        /// 客户端侧入口网络模型，决定是否启用跨节点转发与 L4 回程。
        /// 默认取最保守的 direct：任何网络环境都成立，不依赖 anycast/ECMP 或 LB。
        deployment_mode: DeploymentMode = .direct,
        /// 每个 Worker 最多记录的 L4 回程地址数量。
        return_path_capacity: usize = 4096,
        handoff_queue_capacity: usize = 1024,
        /// 每个 Worker 的应用消息交接队列深度（跨 Worker 投递通路）。
        ///
        /// 与 `handoff_queue_capacity` 分开：包队列是深队列浅槽位（2KB 槽位，吸收
        /// 突发重传），应用消息队列是浅队列深槽位（64KB 槽位，低频、一轮事件循环
        /// 就排空）。槽位大小不暴露——它由协议的单帧上限决定，调小就是静默截断。
        message_queue_capacity: usize = 16,
        /// 跨 Worker / 跨节点投递的选路策略（见 protocol_design §8.5 第二层）。
        placement: placement.Strategy = .affinity,
        /// 集群监听端口：节点间应用层投递链路的服务端口（见 protocol_design §8.5）。
        ///
        /// 必须与 `advertise_port`（gossip）和 `forward_port`（原始包隧道）都不同。
        /// 它与面向客户端的端口分开是**结构性的安全边界**：这个端口要求客户端证书，
        /// 所以"在这个端口上握手成功"就等价于"对端是网关节点"，而面向客户端的端口
        /// 绝不能开客户端证书要求。
        peer_port: u16 = 7948,
        /// 本节点在集群链路上出示的证书（既作服务端也作客户端）。
        ///
        /// 三项必须由**私有集群 CA** 签发，且与面向客户端的那张证书分开——后者通常来自
        /// 公共 CA，而"任何公共 CA 签发的证书都算网关节点"显然不成立。
        /// 三项留空即不启用集群链路（单节点部署，或多节点但还没配证书）。
        peer_cert_file: []const u8 = "",
        peer_key_file: []const u8 = "",
        /// 集群 CA 证书，用来校验对端。
        peer_ca_file: []const u8 = "",
        /// gossip/forward 当前 HMAC 预共享密钥；为空表示单机开发模式。
        secret: []const u8 = "",
        /// 轮换期旧密钥；仅用于验证入站消息。
        previous_secret: []const u8 = "",
        /// 成员表容量上限，供 membership 状态机使用。
        max_nodes: u16 = 1024,
        /// 静态引导节点。node_id 与地址都显式配置，避免运行时猜测身份。
        seeds: []const Seed = &.{},

        /// 节点间应用层投递链路是否可用。
        ///
        /// 三项证书齐备才算。缺证书时跨节点投递不可用，扇出会把跨节点目标回报为
        /// 不可达而不是静默丢弃——运维因此能从回报里看出"这个集群还没配好"。
        pub fn clusterLinkEnabled(self: Cluster) bool {
            return self.enabled and
                self.peer_cert_file.len != 0 and
                self.peer_key_file.len != 0 and
                self.peer_ca_file.len != 0;
        }

        /// 客户端侧入口网络模型。决定集群是否需要跨节点纠错、以及响应能否直接回客户端。
        ///
        /// 新增取值时，下面两个能力查询的穷尽 switch 会编译失败，
        /// 强制在同一处明确新模式的语义，避免散落的 `mode == .xxx` 判断漏改。
        pub const DeploymentMode = enum {
            /// 客户端直连特定节点：DNS 多 A 记录、客户端侧负载均衡或单节点。
            ///
            /// 客户端记住的是节点自身地址，迁移后目的地址不变，报文永远到同一节点，
            /// 因此不会错投，不需要跨节点转发。
            direct,
            /// 多节点共享同一 IP（BGP anycast 或机房内 ECMP）。
            ///
            /// 路由收敛或客户端网络位置变化时会错投，需要跨节点转发纠正；
            /// 但所有节点都持有同一对外地址，owner 可以直接回客户端。
            anycast,
            /// 有状态 UDP 负载均衡器按五元组哈希分发。
            ///
            /// 客户端换源端口即可错投；且 owner 的真实地址不是客户端认可的对端，
            /// 响应必须经原入口节点回流，见 reactor/return_path.zig。
            l4_lb,

            /// 该模式下是否可能收到不属于本节点的报文，从而需要跨节点转发隧道。
            pub fn requiresCrossNodeForward(self: DeploymentMode) bool {
                return switch (self) {
                    .direct => false,
                    .anycast, .l4_lb => true,
                };
            }

            /// 该模式下 owner 的响应是否必须经原入口节点回流。
            pub fn requiresReturnPath(self: DeploymentMode) bool {
                return switch (self) {
                    .direct, .anycast => false,
                    .l4_lb => true,
                };
            }
        };

        /// 静态引导节点的唯一身份与 gossip 地址。
        pub const Seed = struct {
            node_id: u16,
            host: []const u8,
            port: u16,
        };
    };

    /// 校验端口、容量、路由、认证与集群安全约束；不执行 I/O。
    pub fn validate(self: GatewayConfig) ConfigError!void {
        if (self.runtime.workers == 0 or self.runtime.workers > 256) return error.InvalidThreadCount;
        if (self.runtime.backend_poll_interval_ms == 0) return error.InvalidPollInterval;
        if (self.runtime.backend_receive_slots_per_worker == 0) return error.InvalidBackendConfig;
        try validateListeners(self.listeners);
        try self.validateBackends();
        try self.validateRealms();
        try validateCluster(self.cluster, self.runtime.node_id);
    }

    fn validateListeners(listeners: Listeners) ConfigError!void {
        if (listeners.quic.port == 0) return error.InvalidPort;
        if (listeners.quic.host.len == 0 or listeners.tls.certificate_file.len == 0 or listeners.tls.private_key_file.len == 0) return error.InvalidConfig;
        if (listeners.quic.max_connections == 0 or listeners.quic.idle_timeout_ms == 0 or listeners.quic.idle_timeout_ms > std.math.maxInt(u64) / std.time.us_per_ms or listeners.quic.alpn.len == 0 or listeners.quic.alpn.len > 255) return error.InvalidQuicConfig;
        // 不可靠通路的上限：0 = 关闭，否则必须落在"装得下 2 字节头再加点负载"到
        // "一个以太网帧装得下"之间。上界是真正的护栏：配大了之后每一个 datagram 都会
        // 被 picoquic 拒发，而那是一次静默的全量失效，运维只会看到"不可靠通路不通"。
        if (listeners.quic.max_datagram_frame_size != 0 and
            (listeners.quic.max_datagram_frame_size < 16 or listeners.quic.max_datagram_frame_size > 1452))
        {
            return error.InvalidQuicConfig;
        }
        if (listeners.wss) |wss| {
            // 65535 body + 8 Lyune header + 20 envelope + 最长 10-byte WS header。
            const largest_wire_record: usize = 65_573;
            if (wss.host.len == 0 or wss.port == 0 or
                wss.max_connections_per_worker == 0 or
                wss.max_queued_bytes < largest_wire_record or
                wss.max_queued_records < 2 or
                wss.tls_bio_capacity < 16 * 1024 or
                wss.handshake_timeout_ms == 0)
            {
                return error.InvalidWssConfig;
            }
            // 浏览器一定带 Origin。若既没有白名单又不显式允许缺失，监听器会拒绝所有
            // 客户端，这通常是误配置，直接在启动期指出。
            if (wss.allowed_origins.len == 0 and !wss.allow_missing_origin) {
                return error.InvalidWssConfig;
            }
            for (wss.allowed_origins, 0..) |origin, index| {
                if (origin.len == 0) return error.InvalidWssConfig;
                for (wss.allowed_origins[0..index]) |previous| {
                    if (std.mem.eql(u8, previous, origin)) return error.InvalidWssConfig;
                }
            }
        }
        _ = parseCongestionControl(listeners.quic.congestion_control) catch return error.InvalidQuicConfig;
    }

    fn validateBackends(self: GatewayConfig) ConfigError!void {
        for (self.backends.map.keys(), self.backends.map.values()) |name, service| {
            if (name.len == 0) return error.InvalidBackendConfig;
            try service.validate();
        }
    }

    fn validateCluster(cluster: Cluster, node_id: u16) ConfigError!void {
        if (node_id == 0 or cluster.advertise_host.len == 0 or cluster.advertise_port == 0 or cluster.forward_port == 0 or cluster.return_path_capacity == 0 or cluster.handoff_queue_capacity == 0 or cluster.max_nodes == 0) return error.InvalidClusterConfig;
        if (cluster.message_queue_capacity == 0) return error.InvalidClusterConfig;
        // 集群链路的三项证书要么全给、要么全不给：只给一半必然是配错了，
        // 而"少给一项就静默退化成不启用"会让运维以为跨节点投递在工作。
        const peer_parts = [_]usize{ cluster.peer_cert_file.len, cluster.peer_key_file.len, cluster.peer_ca_file.len };
        var peer_given: usize = 0;
        for (peer_parts) |len| {
            if (len != 0) peer_given += 1;
        }
        if (peer_given != 0 and peer_given != peer_parts.len) return error.InvalidClusterConfig;
        if (peer_given == peer_parts.len) {
            if (cluster.peer_port == 0) return error.InvalidClusterConfig;
            // 三个集群端口必须互不相同：撞了的话后起的那个 bind 失败，
            // 而症状是"集群某个功能不工作"，极难定位到端口配置。
            if (cluster.peer_port == cluster.advertise_port or
                cluster.peer_port == cluster.forward_port) return error.InvalidClusterConfig;
        }
        if (node_id >= cluster.max_nodes or cluster.return_path_capacity > std.math.maxInt(u32)) return error.InvalidClusterConfig;
        if (cluster.enabled and cluster.forward_port == cluster.advertise_port) return error.InvalidClusterConfig;
        if (cluster.enabled and cluster.secret.len < 16) return error.InvalidClusterConfig;
        if (!cluster.enabled and cluster.seeds.len != 0) return error.InvalidClusterConfig;
        // 集群关闭时不会创建 forward 隧道，需要跨节点纠错的入口模式无法生效。
        // 静默忽略会让运维以为回程已启用，必须在启动时拒绝这种组合。
        if (!cluster.enabled and cluster.deployment_mode.requiresCrossNodeForward()) {
            return error.InvalidClusterConfig;
        }
        if (cluster.secret.len != 0 and cluster.secret.len < 16) return error.InvalidClusterConfig;
        if (cluster.previous_secret.len != 0 and cluster.previous_secret.len < 16) return error.InvalidClusterConfig;
        _ = std.Io.net.IpAddress.parseIp4(cluster.advertise_host, cluster.advertise_port) catch return error.InvalidClusterConfig;
        for (cluster.seeds, 0..) |seed, index| {
            if (seed.node_id == 0 or seed.node_id == node_id or seed.node_id >= cluster.max_nodes or seed.port == 0) return error.InvalidClusterConfig;
            _ = std.Io.net.IpAddress.parseIp4(seed.host, seed.port) catch return error.InvalidClusterConfig;
            for (cluster.seeds[0..index]) |previous| {
                if (previous.node_id == seed.node_id) return error.InvalidClusterConfig;
            }
        }
    }

    fn validateRealms(self: GatewayConfig) ConfigError!void {
        if (self.realms.len == 0) return error.InvalidRealmConfig;
        var names: usize = 0;
        var routes: usize = 0;
        for (self.realms, 0..) |realm, i| {
            if (realm.default) {
                if (self.realms.len != 1 or realm.id != 0 or realm.server_names.len != 0) return error.InvalidRealmConfig;
            } else if (realm.server_names.len == 0) return error.InvalidRealmConfig;
            for (self.realms[0..i]) |previous| {
                if (realm.id == previous.id) return error.InvalidRealmConfig;
            }
            for (realm.server_names, 0..) |name, j| {
                if (name.len == 0) return error.InvalidRealmConfig;
                for (realm.server_names[0..j]) |other| if (std.ascii.eqlIgnoreCase(other, name)) return error.InvalidRealmConfig;
                for (self.realms[0..i]) |previous| {
                    for (previous.server_names) |other| if (std.ascii.eqlIgnoreCase(other, name)) return error.InvalidRealmConfig;
                }
            }
            for (realm.routes, 0..) |route, j| {
                if (!self.backends.map.contains(route.backend)) return error.InvalidBackendConfig;
                for (realm.routes[0..j]) |previous| {
                    if (route.group == previous.group and route.route_key == previous.route_key) return error.InvalidRealmConfig;
                }
            }
            _ = try realm.policy();
            names += @max(1, realm.server_names.len);
            routes += realm.routes.len;
        }
        if (names > self.runtime.realm_capacity or routes > self.runtime.route_capacity) return error.InvalidRealmConfig;
    }
};

pub const LoadedConfig = std.json.Parsed(GatewayConfig);

/// 解析树拥有字符串，可以在校验完成后立即释放 JSON 输入缓冲。
pub fn load(io: std.Io, allocator: std.mem.Allocator, path: []const u8) !LoadedConfig {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(1024 * 1024));
    defer allocator.free(bytes);
    var parsed = try std.json.parseFromSlice(GatewayConfig, allocator, bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.validate();
    return parsed;
}

/// 把配置字符串映射为支持的拥塞控制标识；未知名称返回 InvalidCongestionControl。
pub fn parseCongestionControl(value: []const u8) !enum { bbr, cubic, reno, fast } {
    if (std.mem.eql(u8, value, "bbr")) return .bbr;
    if (std.mem.eql(u8, value, "cubic")) return .cubic;
    if (std.mem.eql(u8, value, "newreno")) return .reno;
    if (std.mem.eql(u8, value, "fast")) return .fast;
    return error.InvalidCongestionControl;
}

fn testConfig() GatewayConfig {
    return .{
        .listeners = .{ .tls = .{ .certificate_file = "c", .private_key_file = "k" }, .quic = .{} },
        .backends = .{ .map = .empty },
        .realms = &.{.{ .id = 0, .default = true, .auth = .disabled, .routes = &.{} }},
    };
}
test "GatewayConfig rejects invalid values" {
    var config = testConfig();
    try config.validate();
    config.runtime.workers = 0;
    try std.testing.expectError(error.InvalidThreadCount, config.validate());

    config.runtime.workers = 1;
    config.listeners.quic.idle_timeout_ms = std.math.maxInt(u64);
    try std.testing.expectError(error.InvalidQuicConfig, config.validate());
    config.listeners.quic.idle_timeout_ms = 30_000;
    // 不可靠通路：0 是"关闭"，合法；配大了每一个 datagram 都会被拒发，
    // 那是一次静默的全量失效，所以上界必须在启动期拦住。
    config.listeners.quic.max_datagram_frame_size = 0;
    try config.validate();
    config.listeners.quic.max_datagram_frame_size = 8;
    try std.testing.expectError(error.InvalidQuicConfig, config.validate());
    config.listeners.quic.max_datagram_frame_size = 65000;
    try std.testing.expectError(error.InvalidQuicConfig, config.validate());
    config.listeners.quic.max_datagram_frame_size = 1200;
    try config.validate();
    config.runtime.node_id = config.cluster.max_nodes;
    try std.testing.expectError(error.InvalidClusterConfig, config.validate());
    config.runtime.node_id = 1;
    config.cluster.return_path_capacity = 0;
    try std.testing.expectError(error.InvalidClusterConfig, config.validate());
    config.cluster.return_path_capacity = 4096;
    // 集群关闭时不会创建 forward 隧道，声明需要跨节点纠错的入口模式属于矛盾配置。
    config.cluster.deployment_mode = .l4_lb;
    try std.testing.expectError(error.InvalidClusterConfig, config.validate());
    config.cluster.deployment_mode = .anycast;
    try std.testing.expectError(error.InvalidClusterConfig, config.validate());
    config.cluster.deployment_mode = .direct;
    try config.validate();

    // 开启集群后，需要跨节点转发的模式才成立。
    config.cluster.enabled = true;
    config.cluster.secret = "0123456789abcdef";
    config.cluster.deployment_mode = .l4_lb;
    try config.validate();

    const duplicate_seeds = [_]GatewayConfig.Cluster.Seed{
        .{ .node_id = 2, .host = "127.0.0.2", .port = 7946 },
        .{ .node_id = 2, .host = "127.0.0.3", .port = 7946 },
    };
    config.cluster.seeds = &duplicate_seeds;
    try std.testing.expectError(error.InvalidClusterConfig, config.validate());
}

test "WSS is opt-in and rejects unsafe or ineffective limits" {
    var config = testConfig();
    try config.validate();

    config.listeners.wss = .{};
    try std.testing.expectError(error.InvalidWssConfig, config.validate());
    config.listeners.wss.?.allowed_origins = &.{"https://chat.example.com"};
    try config.validate();

    config.listeners.wss.?.max_queued_bytes = 64 * 1024;
    try std.testing.expectError(error.InvalidWssConfig, config.validate());
    config.listeners.wss.?.max_queued_bytes = 256 * 1024;
    config.listeners.wss.?.tls_bio_capacity = 1024;
    try std.testing.expectError(error.InvalidWssConfig, config.validate());
}

test "deployment mode capabilities stay in sync with their semantics" {
    const Mode = GatewayConfig.Cluster.DeploymentMode;
    // direct：客户端目的地址固定，不会错投，两项能力都不需要。
    try std.testing.expect(!Mode.direct.requiresCrossNodeForward());
    try std.testing.expect(!Mode.direct.requiresReturnPath());
    // anycast：会错投，需要转发；但所有节点共享对外地址，owner 可直接回客户端。
    try std.testing.expect(Mode.anycast.requiresCrossNodeForward());
    try std.testing.expect(!Mode.anycast.requiresReturnPath());
    // l4_lb：会错投，且响应必须经原入口回流。
    try std.testing.expect(Mode.l4_lb.requiresCrossNodeForward());
    try std.testing.expect(Mode.l4_lb.requiresReturnPath());

    // 需要回程必然意味着需要转发：回程本身就是转发的响应方向。
    inline for (comptime std.enums.values(Mode)) |mode| {
        if (mode.requiresReturnPath()) try std.testing.expect(mode.requiresCrossNodeForward());
    }
}

test "auth modes require exactly their declared control routes" {
    const Route = GatewayConfig.Route;
    const auth: Route = .{ .group = 7, .route_key = 9, .backend = "r", .handles = &.{.auth} };
    var realm: GatewayConfig.Realm = .{ .id = 65535, .server_names = &.{"chat"}, .auth = .required, .routes = &.{} };
    try std.testing.expectError(error.InvalidAuthConfig, realm.policy());
    realm.auth = .optional;
    try std.testing.expectError(error.InvalidAuthConfig, realm.policy());
    realm.routes = &.{auth};
    try std.testing.expectEqual(@as(u8, 7), (try realm.policy()).route.?.group);
    try std.testing.expect(!(try realm.policy()).required);
    realm.auth = .disabled;
    try std.testing.expectError(error.InvalidAuthConfig, realm.policy());
    realm.auth = .required;
    realm.routes = &.{ auth, auth };
    try std.testing.expectError(error.InvalidAuthConfig, realm.policy());
    var both = auth;
    both.handles = &.{ .lifecycle, .auth };
    realm.routes = &.{both};
    const policy = try realm.policy();
    try std.testing.expect(policy.required);
    try std.testing.expectEqual(policy.route, policy.lifecycle_route);
    both.handles = &.{ .lifecycle, .lifecycle };
    realm.routes = &.{both};
    try std.testing.expectError(error.InvalidAuthConfig, realm.policy());
}

test "aliases, default mode, route scopes and backend references are validated" {
    var cfg = testConfig();
    var a: GatewayConfig.Realm = .{ .id = 65535, .server_names = &.{ "a", "chat" }, .auth = .disabled, .routes = &.{} };
    var b = a;
    b.id = 1;
    b.server_names = &.{"CHAT"};
    cfg.realms = &.{ a, b };
    try std.testing.expectError(error.InvalidRealmConfig, cfg.validate());
    b.server_names = &.{"b"};
    cfg.realms = &.{ a, b };
    try cfg.validate();
    cfg.runtime.realm_capacity = 2;
    try std.testing.expectError(error.InvalidRealmConfig, cfg.validate());
    cfg.runtime.realm_capacity = 3;
    b.id = a.id;
    cfg.realms = &.{ a, b };
    try std.testing.expectError(error.InvalidRealmConfig, cfg.validate());
    a.default = true;
    cfg.realms = &.{a};
    try std.testing.expectError(error.InvalidRealmConfig, cfg.validate());
    a.default = false;
    const route: GatewayConfig.Route = .{ .group = 1, .route_key = 0, .backend = "r" };
    a.routes = &.{route};
    cfg.realms = &.{a};
    try std.testing.expectError(error.InvalidBackendConfig, cfg.validate());
    try cfg.backends.map.put(std.testing.allocator, "r", .{ .transport = .quic, .endpoints = &.{.{ .host = "localhost", .port = 1 }}, .tls = .{ .verify_certificate = false } });
    defer cfg.backends.map.deinit(std.testing.allocator);
    try cfg.validate();
    a.routes = &.{ route, route };
    cfg.realms = &.{a};
    try std.testing.expectError(error.InvalidRealmConfig, cfg.validate());
}

test "backend TLS requires a trust root and paired client credentials" {
    var cfg = testConfig();
    try cfg.backends.map.put(std.testing.allocator, "r", .{ .transport = .quic, .endpoints = &.{.{ .host = "localhost", .port = 1 }} });
    defer cfg.backends.map.deinit(std.testing.allocator);
    const tls = &cfg.backends.map.getPtr("r").?.tls;
    try std.testing.expectError(error.InvalidBackendConfig, cfg.validate());
    tls.root_certificate_file = "ca";
    tls.client_certificate_file = "c";
    try std.testing.expectError(error.InvalidBackendConfig, cfg.validate());
    tls.client_private_key_file = "k";
    try cfg.validate();
    tls.client_private_key_file = "";
    try std.testing.expectError(error.InvalidBackendConfig, cfg.validate());
}

test "legacy root fields are rejected by the JSON parser" {
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(GatewayConfig, std.testing.allocator, "{\"server\":{}}", .{}));
}

test "NATS requires explicit secure or plaintext policy and a concrete prefix" {
    const t = std.testing;
    var svc = GatewayConfig.Backend{
        .transport = .nats,
        .endpoints = &.{.{ .host = "localhost", .port = 4222 }},
    };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.nats = .{ .subject_prefix = "lyune.office" };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.tls.root_certificate_file = "ca.pem";
    try svc.validate();
    svc.tls.verify_certificate = false;
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.tls = .{ .enabled = false, .root_certificate_file = "unused.pem" };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.tls = .{ .enabled = false };
    try svc.validate();
    for ([_][]const u8{ "", "x.", ".y", "x..y", "*", "x.>", "$SYS", "x y", "x\x00y", "x" ** 65 }) |prefix| {
        svc.nats.?.subject_prefix = prefix;
        try t.expectError(error.InvalidBackendConfig, svc.validate());
    }
    svc.nats.?.subject_prefix = "tenant_2.im-eu";
    svc.endpoints = &.{.{ .host = "::1", .port = 4222 }};
    try svc.validate();
    for ([_][]const u8{ "nats://example.com", "host:4222", "user@host", "a,b", "a/b", "a\nb", "a\x00b" }) |host| {
        svc.endpoints = &.{.{ .host = host, .port = 4222 }};
        try t.expectError(error.InvalidBackendConfig, svc.validate());
    }
}

test "transport-specific fields and unsafe queue limits are rejected during loading" {
    const t = std.testing;
    const config = GatewayConfig.Backend{
        .transport = .nats,
        .tls = .{ .enabled = false },
        .endpoints = &.{.{ .host = "127.0.0.1", .port = 4222 }},
        .nats = .{ .subject_prefix = "office" },
    };
    inline for (.{ "connect_timeout_ms", "reconnect_wait_ms", "max_pending_messages", "max_pending_bytes", "max_inflight" }) |field| {
        var svc = config;
        @field(svc.nats.?, field) = 0;
        try t.expectError(error.InvalidBackendConfig, svc.validate());
    }
    var svc = config;
    svc.nats.?.max_pending_bytes = std.math.maxInt(u32);
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.nats.?.credentials_file = "creds\x00invalid";
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.alpn = "lyune/2";
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.congestion_control = "bbr";
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.transport = .quic;
    svc.tls = .{ .verify_certificate = false };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.nats = null;
    try svc.validate();
    svc.tls.enabled = false;
    try t.expectError(error.InvalidBackendConfig, svc.validate());
}
