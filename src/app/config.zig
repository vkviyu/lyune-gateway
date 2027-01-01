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
const RoutingPlan = @import("routing_plan.zig");
const WssConfig = @import("../wss/mod.zig").listener.Config;
const parseCongestionControl = foundation.config.transport.parseCongestionControl;

/// 组件化的运行期配置：每个子字段直接喂给对应组件的 init。
pub const RuntimeConfig = struct {
    server_quic: quic.Config,
    wss: ?WssConfig,
    /// 集群监听器的 QUIC 配置；null 表示不启用节点间应用层投递链路。
    ///
    /// 与 `server_quic` 分成两份而不是共用一份改端口：它必须开
    /// `require_client_auth`，而面向客户端的那份**绝不能**开——共用一个结构体就意味着
    /// 一个字段控制两个端口的语义，改错一次就是要求所有客户端带证书。
    peer_quic: ?quic.Config,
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

const GatewayConfig = foundation.config.GatewayConfig;

fn certPath(allocator: std.mem.Allocator, config_path: []const u8, path: []const u8) ![:0]const u8 {
    if (std.fs.path.isAbsolute(path)) return allocator.dupeSentinel(u8, path, 0);
    return std.fs.path.joinZ(allocator, &.{ std.fs.path.dirname(config_path) orelse ".", path });
}

fn optionalPath(allocator: std.mem.Allocator, config_path: []const u8, path: ?[]const u8) !?[:0]const u8 {
    return if (path) |p| try certPath(allocator, config_path, p) else null;
}

const max_direct_connections = backend.pool.Config.default_max_conns;

fn compileBackend(allocator: std.mem.Allocator, path: []const u8, name: []const u8, raw: GatewayConfig.Backend) !backend.BackendConfig {
    const root = try optionalPath(allocator, path, raw.tls.root_certificate_file);
    const cert = try optionalPath(allocator, path, raw.tls.client_certificate_file);
    const key = try optionalPath(allocator, path, raw.tls.client_private_key_file);
    return switch (raw.transport) {
        .quic => blk: {
            // 同一路由只为每个 host:port 建一条连接。保留首次出现的轮询顺序。
            const endpoints = try allocator.alloc(backend.Endpoint, @min(raw.endpoints.len, max_direct_connections));
            var count: usize = 0;
            unique: for (raw.endpoints) |ep| {
                for (endpoints[0..count]) |existing| {
                    if (existing.matches(ep.host, ep.port)) continue :unique;
                }
                if (count == endpoints.len) return error.TooManyBackendConnections;
                endpoints[count] = .{ .host = try allocator.dupeSentinel(u8, ep.host, 0), .port = ep.port };
                count += 1;
            }
            break :blk .{ .quic = .{
                .unique_endpoints = endpoints[0..count],
                .client = .{
                    .verify_cert = raw.tls.verify_certificate,
                    .root_cert_file = root,
                    .cert_file = cert,
                    .key_file = key,
                    .idle_timeout_ms = raw.idle_timeout_ms,
                    .alpn = try allocator.dupeSentinel(u8, raw.quicAlpn(), 0),
                    .congestion_algorithm = try parseCongestionControl(raw.quicCongestionControl()),
                },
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

/// 单写者。先填未发布的槽位。最后一次可能失败的分配完成后，一次发布路由与 SNI。
/// 已发布的槽位永远不会被覆盖，失败时调用方可以立即释放 arena。
pub fn appendRouting(arena: std.mem.Allocator, plan: *RoutingPlan, path: []const u8, realms: *foundation.realm.Table, routes: *backend.RouteCatalog) !Additions {
    std.debug.assert(realms.publication == routes.publication);
    const previous = routes.published();
    const added = Additions{ .names_added = plan.names.items.len, .routes_added = plan.routes.items.len };
    if (previous.routes > routes.slots.len or added.routes_added > routes.slots.len - previous.routes) return error.CatalogFull;
    if (previous.names > realms.slots.len or added.names_added > realms.slots.len - previous.names) return error.TableFull;
    const names = previous.names + added.names_added;
    const count = previous.routes + added.routes_added;

    // The temporary name index dies with the plan. Only compiled backend
    // profiles and copied SNI names survive this publication.
    var profiles: std.StringHashMapUnmanaged(backend.BackendConfig) = .empty;
    var direct_connections = routes.direct_connections;
    for (plan.routes.items, routes.slots[previous.routes..count]) |route, *slot| {
        const profile = try profiles.getOrPut(plan.arena.allocator(), route.name);
        if (!profile.found_existing) {
            const raw = plan.backends.map.get(route.name) orelse return error.InvalidBackendConfig;
            profile.value_ptr.* = try compileBackend(arena, path, route.name, raw);
        }
        const compiled = profile.value_ptr.*;
        if (compiled == .quic) {
            const needed = compiled.quic.unique_endpoints.len;
            if (needed > max_direct_connections - direct_connections) return error.TooManyBackendConnections;
            direct_connections += needed;
        }
        slot.* = .{ .route = route.scope, .config = compiled };
    }
    for (plan.names.items, realms.slots[previous.names..names]) |entry, *slot| {
        slot.* = entry;
        slot.sni = try arena.dupe(u8, entry.sni);
    }
    // 首次装配时 RuntimeConfig 尚未交给 Worker。原子字由启动 arena 持有，
    // 配置按值返回时地址不变，后续热加载只写原子字，不替换两张表中的指针。
    const publication = routes.publication orelse blk: {
        const initial = try arena.create(foundation.realm.RoutingPublication);
        initial.* = .{};
        realms.publication = initial;
        routes.publication = initial;
        break :blk initial;
    };
    routes.direct_connections = direct_connections;
    publication.publish(.{ .names = @intCast(names), .routes = @intCast(count) });
    return added;
}

pub fn prepare(parent: std.mem.Allocator, config: GatewayConfig, path: []const u8) !RuntimeConfig {
    if (config.runtime.realm_capacity > std.math.maxInt(u32) or config.runtime.route_capacity > std.math.maxInt(u32))
        return error.InvalidRealmConfig;
    var arena = std.heap.ArenaAllocator.init(parent);
    errdefer arena.deinit();
    const allocator = arena.allocator();
    const listener = config.listeners.quic;
    const bind_address = try std.Io.net.IpAddress.parseIp4(listener.host, listener.port);
    const cert_file = try certPath(allocator, path, config.listeners.tls.certificate_file);
    const key_file = try certPath(allocator, path, config.listeners.tls.private_key_file);
    const server_alpn = try allocator.dupeSentinel(u8, listener.alpn, 0);
    const congestion = try parseCongestionControl(listener.congestion_control);
    const first = config.realms[0];
    var realms: foundation.realm.Table = if (first.default)
        .{ .default_policy = try first.policy() }
    else
        .{ .slots = try allocator.alloc(foundation.realm.Table.Entry, config.runtime.realm_capacity) };
    var routes = backend.RouteCatalog{ .slots = try allocator.alloc(backend.RouteEntry, config.runtime.route_capacity) };
    var plan = try RoutingPlan.init(parent, null, config);
    defer plan.deinit();
    _ = try appendRouting(allocator, &plan, path, &realms, &routes);
    const cluster_seeds = try allocator.alloc(control.membership.runner.Seed, config.cluster.seeds.len);
    for (config.cluster.seeds, cluster_seeds) |raw, *seed| {
        seed.* = .{
            .node_id = raw.node_id,
            .address = std.Io.net.IpAddress.parseIp4(raw.host, raw.port) catch return error.InvalidSeedAddress,
        };
    }
    const advertise_address = std.Io.net.IpAddress.parseIp4(config.cluster.advertise_host, config.cluster.advertise_port) catch return error.InvalidAdvertiseAddress;
    const forward_address = std.Io.net.IpAddress.parseIp4(config.cluster.advertise_host, config.cluster.forward_port) catch return error.InvalidForwardAddress;

    return .{
        .wss = if (config.listeners.wss) |wss| .{
            .bind_address = (try std.Io.net.IpAddress.parseIp4(wss.host, wss.port)).ip4.bytes,
            .bind_port = wss.port,
            .cert_file = cert_file,
            .key_file = key_file,
            .allowed_origins = wss.allowed_origins,
            .allow_missing_origin = wss.allow_missing_origin,
            .max_connections = wss.max_connections_per_worker,
            .max_queued_bytes = wss.max_queued_bytes,
            .max_queued_records = wss.max_queued_records,
            .tls_bio_capacity = wss.tls_bio_capacity,
            .handshake_timeout_ms = wss.handshake_timeout_ms,
        } else null,
        .server_quic = .{
            .bind_address = bind_address.ip4.bytes,
            .bind_port = listener.port,
            .cert_file = cert_file,
            .key_file = key_file,
            .max_connections = listener.max_connections,
            .idle_timeout_ms = listener.idle_timeout_ms,
            .max_datagram_frame_size = listener.max_datagram_frame_size,
            .alpn = server_alpn,
            .congestion_algorithm = congestion,
        },
        // Peer 端口有独立的证书、私有 CA 和绑定地址，只接受双向认证的可靠流。
        .peer_quic = if (config.cluster.clusterLinkEnabled()) .{
            .bind_address = advertise_address.ip4.bytes,
            .bind_port = config.cluster.peer_port,
            .cert_file = try certPath(allocator, path, config.cluster.peer_cert_file),
            .key_file = try certPath(allocator, path, config.cluster.peer_key_file),
            .root_cert_file = try certPath(allocator, path, config.cluster.peer_ca_file),
            .verify_cert = true,
            .require_client_auth = true,
            .max_connections = foundation.config.max_peer_links,
            .idle_timeout_ms = listener.idle_timeout_ms,
            .alpn = server_alpn,
            .congestion_algorithm = congestion,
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

test "small client limits do not cap peer connections or disable prewarming" {
    const t = std.testing;
    const config = GatewayConfig{
        .listeners = .{ .quic = .{ .max_connections = 1 }, .tls = .{ .certificate_file = "c", .private_key_file = "k" } },
        .backends = .{ .map = .empty },
        .realms = &.{.{ .id = 0, .default = true, .auth = .disabled, .routes = &.{} }},
        .cluster = .{ .enabled = true, .secret = "0123456789abcdef", .peer_cert_file = "p", .peer_key_file = "k", .peer_ca_file = "ca" },
    };
    try config.validate();
    var runtime = try prepare(t.allocator, config, "gateway.json");
    defer runtime.deinit();
    try t.expectEqual(1, runtime.server_quic.max_connections);
    try t.expectEqual(64, runtime.peer_quic.?.max_connections);
}

test "a Direct profile compiles the full client settings separately from its endpoints" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const profile = try compileBackend(arena.allocator(), "/etc/lyune/main.json", "accounts", .{
        .transport = .quic,
        .endpoints = &.{.{ .host = "localhost", .port = 9443 }},
        .tls = .{ .root_certificate_file = "ca.pem", .client_certificate_file = "gw.pem", .client_private_key_file = "/keys/gw.key" },
        .alpn = "custom",
        .idle_timeout_ms = 45000,
        .congestion_control = "newreno",
    });
    const client = profile.quic.client;
    try t.expectEqualStrings("localhost", profile.quic.unique_endpoints[0].host);
    try t.expectEqual(@as(u16, 9443), profile.quic.unique_endpoints[0].port);
    try t.expectEqualStrings("/etc/lyune/ca.pem", client.root_cert_file.?);
    try t.expectEqualStrings("/etc/lyune/gw.pem", client.cert_file.?);
    try t.expectEqualStrings("/keys/gw.key", client.key_file.?);
    try t.expect(client.verify_cert and !client.require_client_auth);
    try t.expectEqualStrings("custom", client.alpn);
    try t.expectEqual(@as(u64, 45000), client.idle_timeout_ms);
    try t.expectEqual(.reno, client.congestion_algorithm);
}

test "startup and reload count distinct Direct endpoints per route before publication" {
    const t = std.testing;
    const half = max_direct_connections / 2;
    var endpoints: [half + 1]foundation.config.transport.Endpoint = undefined;
    for (endpoints[0..half], 0..) |*ep, i| ep.* = .{ .host = "one", .port = @intCast(i + 1) };
    endpoints[1] = .{ .host = "other", .port = 1 };
    endpoints[half] = endpoints[0];

    var config = GatewayConfig{
        .listeners = .{ .quic = .{}, .tls = .{ .certificate_file = "c", .private_key_file = "k" } },
        .backends = .{ .map = .empty },
        .realms = &.{.{
            .id = 1,
            .auth = .disabled,
            .server_names = &.{"one"},
            .routes = &.{
                .{ .group = 1, .route_key = 0, .backend = "svc" },
                .{ .group = 1, .route_key = 1, .backend = "svc" },
                .{ .group = 1, .route_key = 2, .backend = "relay" },
            },
        }},
    };
    defer config.backends.map.deinit(t.allocator);
    try config.backends.map.put(t.allocator, "svc", .{
        .transport = .quic,
        .endpoints = &endpoints,
        .tls = .{ .root_certificate_file = "ca", .client_certificate_file = "cert", .client_private_key_file = "key" },
    });
    try config.backends.map.put(t.allocator, "extra", .{
        .transport = .quic,
        .endpoints = endpoints[0..1],
        .tls = .{ .root_certificate_file = "ca", .client_certificate_file = "cert", .client_private_key_file = "key" },
    });
    try config.backends.map.put(t.allocator, "relay", .{
        .transport = .nats,
        .endpoints = &.{.{ .host = "localhost", .port = 4222 }},
        .tls = .{ .root_certificate_file = "ca", .client_certificate_file = "cert", .client_private_key_file = "key" },
        .nats = .{ .subject_prefix = "chat" },
    });
    try config.validate();
    var runtime = try prepare(t.allocator, config, "gateway.json");
    defer runtime.deinit();
    const compiled = runtime.routes.entries()[0].config.quic.unique_endpoints;
    try t.expectEqual(half, compiled.len);
    try t.expect(compiled[0].matches("one", 1));
    try t.expect(compiled[1].matches("other", 1));
    try t.expectEqual(compiled.ptr, runtime.routes.entries()[1].config.quic.unique_endpoints.ptr);

    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var unchanged = try RoutingPlan.init(t.allocator, config, config);
    defer unchanged.deinit();
    const no_change = try appendRouting(arena.allocator(), &unchanged, "gateway.json", &runtime.realms, &runtime.routes);
    try t.expectEqual(0, no_change.routes_added);
    var next = config;
    next.realms = &.{ config.realms[0], .{
        .id = 2,
        .auth = .disabled,
        .server_names = &.{"two"},
        .routes = &.{.{ .group = 1, .route_key = 0, .backend = "extra" }},
    } };
    try next.validate();
    try t.expectError(error.TooManyBackendConnections, prepare(t.allocator, next, "gateway.json"));
    var plan = try RoutingPlan.init(t.allocator, config, next);
    defer plan.deinit();
    try t.expectError(error.TooManyBackendConnections, appendRouting(arena.allocator(), &plan, "gateway.json", &runtime.realms, &runtime.routes));
    try t.expectEqual(3, runtime.routes.entries().len);
    try t.expect(runtime.realms.match("two") == null);
    try t.expectEqual(compiled.ptr, runtime.routes.entries()[0].config.quic.unique_endpoints.ptr);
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
