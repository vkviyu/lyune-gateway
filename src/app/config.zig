//! app/config —— 运行期配置装配
//!
//! 把磁盘上的 GatewayConfig（原始配置）转换为各组件直接可用的 RuntimeConfig：
//! 完成字符串到 sentinel 字符串的复制、监听/广播地址解析、拥塞算法映射等一次性工作。
//! RuntimeConfig 拥有其中分配的内存，使用结束后必须调用 deinit 释放。

const std = @import("std");

const backend = @import("../backend/mod.zig");
const control = @import("../control/mod.zig");
const foundation = @import("../foundation/mod.zig");
const quic = @import("../quic/mod.zig");

/// 组件化的运行期配置：每个子字段直接喂给对应组件的 init。
pub const RuntimeConfig = struct {
    threads: u16,
    server_quic: quic.config.QUICConfig,
    wss: ?WssConfig,
    /// 集群监听器的 QUIC 配置；null 表示不启用节点间应用层投递链路。
    ///
    /// 与 `server_quic` 分成两份而不是共用一份改端口：它必须开
    /// `require_client_auth`，而面向客户端的那份**绝不能**开——共用一个结构体就意味着
    /// 一个字段控制两个端口的语义，改错一次就是要求所有客户端带证书。
    peer_quic: ?quic.config.QUICConfig,
    /// 后端路由目录：注册表按此建立 ScopedRoute → Transport 实例的一一映射。
    ///
    /// 槽位按 `route_capacity` 一次分配好，启动期只填已声明的路由，剩下的空位
    /// 留给运行期追加（设计文档 §12.5）。追加靠原子长度发布，见 backend/catalog.zig。
    routes: backend.RouteCatalog,
    realms: foundation.realm.Table,
    arena: std.heap.ArenaAllocator,
    // 借用 serve 持有的启动配置，用于检查 SIGHUP 是否仅追加。
    source: GatewayConfig,
    backend_poll_interval_ms: u64,
    /// 每 Worker 一份的后端传输设施容量（见 backend/pool.zig）。
    ///
    /// 所有直连后端共享 runtime.backend_receive_slots_per_worker 个接收槽位。
    backend_pool: backend.pool.Config,
    cluster: control.coordinator.Config,

    pub fn deinit(self: *RuntimeConfig) void {
        self.arena.deinit();
    }
};

pub const WssConfig = struct {
    bind_address: [4]u8,
    bind_port: u16,
    /// 与 Raw QUIC 监听器复用同一张服务端证书，只借用 RuntimeConfig 的副本。
    cert_file: [:0]const u8,
    key_file: [:0]const u8,
    allowed_origins: []const []const u8,
    allow_missing_origin: bool,
    max_connections_per_worker: usize,
    max_queued_bytes: usize,
    max_queued_records: usize,
    tls_bio_capacity: usize,
    handshake_timeout_ms: u64,
};

const GatewayConfig = foundation.config.GatewayConfig;

fn certPath(allocator: std.mem.Allocator, config_path: []const u8, path: []const u8) ![:0]const u8 {
    if (std.fs.path.isAbsolute(path)) return allocator.dupeSentinel(u8, path, 0);
    return std.fs.path.joinZ(allocator, &.{ std.fs.path.dirname(config_path) orelse ".", path });
}

fn optionalPath(allocator: std.mem.Allocator, config_path: []const u8, path: ?[]const u8) !?[:0]const u8 {
    return if (path) |p| try certPath(allocator, config_path, p) else null;
}

fn compileBackend(allocator: std.mem.Allocator, path: []const u8, name: []const u8, raw: GatewayConfig.Backend) !backend.BackendConfig {
    const root = try optionalPath(allocator, path, raw.tls.root_certificate_file);
    const cert = try optionalPath(allocator, path, raw.tls.client_certificate_file);
    const key = try optionalPath(allocator, path, raw.tls.client_private_key_file);
    return switch (raw.transport) {
        .quic => blk: {
            const endpoints = try allocator.alloc(backend.direct.Endpoint, raw.endpoints.len);
            for (raw.endpoints, endpoints) |ep, *out| {
                out.* = .{ .host = try allocator.dupeSentinel(u8, ep.host, 0), .port = ep.port };
            }
            break :blk .{ .quic = .{
                .endpoints = endpoints,
                .verify_cert = raw.tls.verify_certificate,
                .root_cert_file = root,
                .cert_file = cert,
                .key_file = key,
                .idle_timeout_ms = raw.idle_timeout_ms,
                .alpn = try allocator.dupeSentinel(u8, raw.quicAlpn(), 0),
                .congestion_algorithm = mapCongestionControl(raw.quicCongestionControl()),
            } };
        },
        .nats => blk: {
            const opts = raw.nats orelse return error.InvalidBackendConfig;
            const urls = try allocator.alloc([:0]const u8, raw.endpoints.len);
            for (raw.endpoints, urls) |ep, *url| {
                const ipv6 = std.mem.indexOfScalar(u8, ep.host, ':') != null;
                url.* = try std.fmt.allocPrintSentinel(allocator, "nats://{s}{s}{s}:{}", .{
                    if (ipv6) "[" else "", ep.host, if (ipv6) "]" else "", ep.port,
                }, 0);
            }
            break :blk .{ .nats = .{
                .name = try allocator.dupe(u8, name),
                .servers = urls,
                .prefix = try allocator.dupe(u8, opts.subject_prefix),
                .credentials_file = try optionalPath(allocator, path, opts.credentials_file),
                .root_cert_file = root,
                .cert_file = cert,
                .key_file = key,
                .connect_timeout_ms = opts.connect_timeout_ms,
                .reconnect_wait_ms = opts.reconnect_wait_ms,
                .idle_timeout_ms = raw.idle_timeout_ms,
                .max_pending_messages = opts.max_pending_messages,
                .max_pending_bytes = opts.max_pending_bytes,
                .max_inflight = opts.max_inflight,
            } };
        },
    };
}

pub const Additions = struct { names_added: usize, routes_added: usize };

/// 单写者。先填未发布的槽位。最后一次可能失败的分配完成后，再依次发布路由与 SNI。
/// 已发布的槽位永远不会被覆盖，失败时调用方可以立即释放 arena。
pub fn appendRouting(arena: std.mem.Allocator, config: GatewayConfig, path: []const u8, realms: *foundation.realm.Table, routes: *backend.RouteCatalog) !Additions {
    const old_names = realms.entries().len;
    const old_routes = routes.entries().len;
    var names = old_names;
    var count = old_routes;
    var profiles: std.StringHashMapUnmanaged(backend.BackendConfig) = .empty;
    defer profiles.deinit(arena);
    for (config.realms) |realm| {
        const policy = try realm.policy();
        for (realm.routes) |route| {
            const scope = backend.ScopedRoute.init(realm.id, route.group, route.route_key);
            if (routes.find(scope) != null) continue;
            if (count == routes.slots.len) return error.CatalogFull;
            const profile = try profiles.getOrPut(arena, route.backend);
            if (!profile.found_existing) {
                const raw = config.backends.map.get(route.backend) orelse return error.InvalidBackendConfig;
                profile.value_ptr.* = try compileBackend(arena, path, route.backend, raw);
            }
            routes.slots[count] = .{ .route = scope, .config = profile.value_ptr.* };
            count += 1;
        }
        for (realm.server_names) |name| {
            if (realms.match(name) != null) continue;
            if (names == realms.slots.len) return error.TableFull;
            realms.slots[names] = .{ .sni = try arena.dupe(u8, name), .realm = realm.id, .policy = policy };
            names += 1;
        }
    }
    routes.len.store(count, .release);
    realms.len.store(names, .release);
    return .{ .names_added = names - old_names, .routes_added = count - old_routes };
}

pub fn prepare(parent: std.mem.Allocator, config: GatewayConfig, path: []const u8) !RuntimeConfig {
    var arena = std.heap.ArenaAllocator.init(parent);
    errdefer arena.deinit();
    const allocator = arena.allocator();
    const listener = config.listeners.quic;
    const bind_address = try std.Io.net.IpAddress.parseIp4(listener.host, listener.port);
    const cert_file = try certPath(allocator, path, config.listeners.tls.certificate_file);
    const key_file = try certPath(allocator, path, config.listeners.tls.private_key_file);
    const server_alpn = try allocator.dupeSentinel(u8, listener.alpn, 0);
    const first = config.realms[0];
    var realms = foundation.realm.Table{
        .slots = try allocator.alloc(foundation.realm.Table.Entry, config.runtime.realm_capacity),
        .fallback = if (first.default) first.id else null,
        .default_policy = if (first.default) try first.policy() else .{},
    };
    var routes = backend.RouteCatalog{ .slots = try allocator.alloc(backend.RouteEntry, config.runtime.route_capacity) };
    _ = try appendRouting(allocator, config, path, &realms, &routes);
    const cluster_seeds = try allocator.alloc(control.membership.runner.Seed, config.cluster.seeds.len);
    for (config.cluster.seeds, cluster_seeds) |raw, *seed| {
        seed.* = .{
            .node_id = raw.node_id,
            .address = std.Io.net.IpAddress.parseIp4(raw.host, raw.port) catch return error.InvalidSeedAddress,
        };
    }
    const advertise_address = std.Io.net.IpAddress.parseIp4(config.cluster.advertise_host, config.cluster.advertise_port) catch return error.InvalidAdvertiseAddress;
    const forward_address = std.Io.net.IpAddress.parseIp4(config.cluster.advertise_host, config.cluster.forward_port) catch return error.InvalidForwardAddress;

    // 集群监听器：证书三件套齐备才建。ALPN 复用客户端那份（同一套帧协议），
    // 但 `require_client_auth` 与 `verify_cert` 两个方向都必须开——这正是
    // "在这个端口握手成功 = 对端是网关节点"这条等价关系的全部依据（§8.5）。
    const peer_cert = if (config.cluster.clusterLinkEnabled()) try certPath(allocator, path, config.cluster.peer_cert_file) else null;
    const peer_key = if (config.cluster.clusterLinkEnabled()) try certPath(allocator, path, config.cluster.peer_key_file) else null;
    const peer_ca = if (config.cluster.clusterLinkEnabled()) try certPath(allocator, path, config.cluster.peer_ca_file) else null;

    return .{
        .threads = config.runtime.workers,
        .wss = if (config.listeners.wss) |wss| .{
            .bind_address = (try std.Io.net.IpAddress.parseIp4(wss.host, wss.port)).ip4.bytes,
            .bind_port = wss.port,
            .cert_file = cert_file,
            .key_file = key_file,
            .allowed_origins = wss.allowed_origins,
            .allow_missing_origin = wss.allow_missing_origin,
            .max_connections_per_worker = wss.max_connections_per_worker,
            .max_queued_bytes = wss.max_queued_bytes,
            .max_queued_records = wss.max_queued_records,
            .tls_bio_capacity = wss.tls_bio_capacity,
            .handshake_timeout_ms = wss.handshake_timeout_ms,
        } else null,
        .server_quic = .{
            .base = .{
                .max_connections = listener.max_connections,
                .idle_timeout_ms = listener.idle_timeout_ms,
                .max_datagram_frame_size = listener.max_datagram_frame_size,
                .alpn = server_alpn,
                .congestion_algorithm = mapCongestionControl(listener.congestion_control),
            },
            .cert_file = cert_file,
            .key_file = key_file,
            .bind_address = bind_address.ip4.bytes,
            .bind_port = listener.port,
        },
        .peer_quic = if (config.cluster.clusterLinkEnabled()) .{
            .base = .{
                .max_connections = listener.max_connections,
                .idle_timeout_ms = listener.idle_timeout_ms,
                // 集群链路刻意**不开**不可靠通路：跨节点那一跳走可靠 `.multicast` 帧，
                // 由收方节点在本地再落成 datagram（理由见 egress 的 fanOutUnreliable）。
                // 留着它只会多一条谁都不该走、也没人测过的路径。
                .max_datagram_frame_size = 0,
                // ALPN 借用客户端那份：节点间说的是同一套帧协议，不需要第二个标识。
                .alpn = server_alpn,
                .congestion_algorithm = mapCongestionControl(listener.congestion_control),
                .root_cert_file = peer_ca,
                .verify_cert = true,
            },
            .cert_file = peer_cert,
            .key_file = peer_key,
            // 集群链路只在通告地址那张网卡上服务，不跟着客户端端口绑 0.0.0.0：
            // 它不该对公网可见。
            .bind_address = advertise_address.ip4.bytes,
            .bind_port = config.cluster.peer_port,
            .require_client_auth = true,
        } else null,
        .arena = arena,
        .source = config,
        .routes = routes,
        .realms = realms,
        .backend_poll_interval_ms = config.runtime.backend_poll_interval_ms,
        .backend_pool = .{ .recv_slots = config.runtime.backend_receive_slots_per_worker },
        .cluster = .{
            .cluster_enabled = config.cluster.enabled,
            .node_id = config.runtime.node_id,
            .advertise_address = advertise_address,
            .forward_address = forward_address,
            .worker_count = config.runtime.workers,
            .handoff_queue_capacity = config.cluster.handoff_queue_capacity,
            .message_queue_capacity = config.cluster.message_queue_capacity,
            .placement_strategy = config.cluster.placement,
            .deployment_mode = config.cluster.deployment_mode,
            .return_path_capacity = config.cluster.return_path_capacity,
            .return_path_timeout_ms = listener.idle_timeout_ms,
            .secret = config.cluster.secret,
            .previous_secret = config.cluster.previous_secret,
            .max_nodes = config.cluster.max_nodes,
            .seeds = cluster_seeds,
        },
    };
}

fn mapCongestionControl(value: []const u8) quic.config.Config.CongestionAlgorithm {
    return switch (foundation.config.parseCongestionControl(value) catch unreachable) {
        .bbr => .bbr,
        .cubic => .cubic,
        .reno => .reno,
        .fast => .fast,
    };
}

test "NATS backend compilation owns all URLs, subjects and credential paths" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const profile = try compileBackend(arena.allocator(), "/etc/lyune/main.json", "office", .{
        .transport = .nats,
        .endpoints = &.{
            .{ .host = "localhost", .port = 4222 },
            .{ .host = "::1", .port = 5222 },
        },
        .tls = .{ .root_certificate_file = "ca.pem", .client_certificate_file = "gw.pem", .client_private_key_file = "/keys/gw.key" },
        .nats = .{ .subject_prefix = "lyune.dev", .credentials_file = "worker.creds" },
    });
    try std.testing.expectEqualStrings("office", profile.nats.name);
    try std.testing.expectEqualStrings("lyune.dev", profile.nats.prefix);
    try std.testing.expectEqualStrings("nats://localhost:4222", profile.nats.servers[0]);
    try std.testing.expectEqualStrings("nats://[::1]:5222", profile.nats.servers[1]);
    try std.testing.expectEqualStrings("/etc/lyune/ca.pem", profile.nats.root_cert_file.?);
    try std.testing.expectEqualStrings("/etc/lyune/gw.pem", profile.nats.cert_file.?);
    try std.testing.expectEqualStrings("/keys/gw.key", profile.nats.key_file.?);
    try std.testing.expectEqualStrings("/etc/lyune/worker.creds", profile.nats.credentials_file.?);
}
