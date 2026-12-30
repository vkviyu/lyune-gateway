//! Per-worker business state. No event loop, socket, listener or driver ownership.
//! The runtime lends its peer links only after the worker reaches its final address.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const backend = @import("../backend/mod.zig");
const control = @import("../control/mod.zig");
const protocol = @import("../protocol/mod.zig");
const client_session = @import("../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const TransportSession = client_session.TransportSession;
const connection = @import("connection.zig");
const ConnectionManager = connection.ConnectionManager;
const inflight = @import("inflight.zig");
const Egress = @import("push_state.zig").Egress;
const RedirectPorts = @import("placement.zig").RedirectPorts;
const Snapshot = @import("placement.zig").Snapshot;
const peer_link = @import("peer_link.zig");
const PeerLinks = peer_link.PeerLinks;

pub const DataPlane = struct {
    const Self = @This();

    allocator: std.mem.Allocator,
    /// All deadlines use the runtime's microsecond clock. Tests can freeze it.
    nowUs: *const fn () u64,
    worker_id: u8,
    coordinator: *control.Coordinator,
    realms: *const foundation.realm.Table,
    redirect_ports: RedirectPorts,
    peer_links: ?*PeerLinks = null,
    placement: Snapshot,
    backends: backend.Router,
    conn_manager: ConnectionManager,
    inflight: inflight.Tables,
    egress: Egress,
    /// One borrowed frame for control replies and delegated authentication.
    /// Both transports consume the encoded bytes before returning.
    control_scratch: []u8,
    // Multicast forwarding still borrows the frame while local delivery rewrites
    // each recipient's channel. These two buffers must never alias.
    datagram_frame_buf: []u8,
    datagram_out_buf: []u8,
    datagrams_in: u64 = 0,
    datagrams_dropped: u64 = 0,

    pub const Options = struct {
        now_us: *const fn () u64,
        worker_id: u8,
        coordinator: *control.Coordinator,
        realms: *const foundation.realm.Table,
        redirect_ports: RedirectPorts,
        max_connections: u32,
        peer_listener_enabled: bool = false,
        max_datagram_frame_size: u16,
    };

    /// Registry ownership transfers to the plane on success only.
    pub fn init(allocator: std.mem.Allocator, options: Options, registry: backend.TransportRegistry) !Self {
        const coordinator = options.coordinator;
        const thread_id = options.worker_id;
        const max_nodes = coordinator.maxNodes();
        var snapshot = try Snapshot.init(allocator, .{
            .strategy = coordinator.placementStrategy(),
            .self = .{ .node_id = coordinator.nodeId(), .worker_id = thread_id },
            .worker_count = coordinator.workerCount(),
        }, max_nodes);
        errdefer snapshot.deinit(allocator);

        // 未启用集群监听的 Worker 不分配 Peer 槽。入站保留量不超过监听上限及默认链路数。
        const peer_capacity: u16 = if (options.peer_listener_enabled)
            @intCast(@min(options.max_connections, peer_link.default_max_links))
        else
            0;
        var conn_manager = try ConnectionManager.init(allocator, options.max_connections, peer_capacity, coordinator.nodeId(), thread_id);
        errdefer conn_manager.deinit();

        // 投递回报的编码缓冲与流式会话表在这里一次分配好，之后运行期不再申请。
        // 会话号带 worker_id，所以本节点内不会撞号（见 push_session.Table.nextId）。
        var egress_state = try Egress.init(allocator, thread_id, max_nodes);
        errdefer egress_state.deinit();

        const control_scratch = try allocator.alloc(u8, protocol.frame.MAX_FRAME_SIZE);
        errdefer allocator.free(control_scratch);

        // 一个 OPEN 帧头 + 一个单目标的组标识前缀（2 字节 count + 8 字节组标识）
        // + 一整个 datagram 负载。按 `max_datagram_frame_size` 精确定尺：那个数就是
        // 对端能发的上限，所以这块缓冲不可能不够。
        const datagram_frame_buf = try allocator.alloc(
            u8,
            protocol.frame.OPEN_HEADER_SIZE + protocol.body.TargetList.byteSize(1) +
                options.max_datagram_frame_size,
        );
        errdefer allocator.free(datagram_frame_buf);

        const datagram_out_buf = try allocator.alloc(
            u8,
            protocol.datagram.header_size + options.max_datagram_frame_size,
        );
        errdefer allocator.free(datagram_out_buf);

        return .{
            .allocator = allocator,
            .nowUs = options.now_us,
            .worker_id = thread_id,
            .coordinator = coordinator,
            .realms = options.realms,
            .redirect_ports = options.redirect_ports,
            .placement = snapshot,
            .backends = .{ .registry = registry },
            .conn_manager = conn_manager,
            .inflight = try inflight.Tables.init(allocator),
            .egress = egress_state,
            .control_scratch = control_scratch,
            .datagram_frame_buf = datagram_frame_buf,
            .datagram_out_buf = datagram_out_buf,
        };
    }

    pub fn deinit(self: *Self) void {
        self.inflight.deinit();
        self.egress.deinit();
        self.allocator.free(self.control_scratch);
        self.allocator.free(self.datagram_frame_buf);
        self.allocator.free(self.datagram_out_buf);
        self.backends.deinit();
        self.conn_manager.deinit();
        self.placement.deinit(self.allocator);
    }

    pub const AcceptSessionError = ConnectionManager.Error || error{
        NotAcceptingConnections,
        UnregisteredRealm,
    };

    /// 注册一条客户端接入会话。Raw QUIC 与 WSS 都只能经这一处决定 drain 门禁、realm
    /// 和 ConnectionManager 槽位，避免第二种传输复制出一套稍有差异的准入逻辑。
    pub fn acceptClientSession(self: *Self, transport: TransportSession, server_name: ?[]const u8) AcceptSessionError!SessionHandle {
        if (!self.coordinator.acceptsNewConnections()) return error.NotAcceptingConnections;
        const entry = self.realms.match(server_name) orelse return error.UnregisteredRealm;
        const ctx = try self.conn_manager.addSession(transport, entry.realm);
        ctx.auth_policy = entry.policy;
        std.log.info("[CONN] new {s} session: worker={} slot={} generation={} realm={}", .{
            @tagName(ctx.transport.kind()),
            self.worker_id,
            ctx.session_handle.slot,
            ctx.session_handle.generation,
            entry.realm,
        });
        return ctx.session_handle;
    }

    pub fn cancelBackendStream(self: *Self, key: inflight.StreamKey) void {
        self.backends.cancel(key.transport, key.stream);
    }

    /// 向客户端流回写一个控制帧（fin 结束该流）。
    ///
    /// pub 是给 ingress.zig 用的：门禁拒绝与各类上行失败都要回一个 gateway_error。
    pub fn replyControl(self: *Self, session: SessionHandle, stream_id: u64, ctrl_type: protocol.frame.ControlType, body: []const u8) void {
        const ctx = self.conn_manager.getByHandle(session) orelse return;
        var encoder = protocol.codec.FrameEncoder.init(self.control_scratch);
        const data = encoder.encodeControlReply(ctrl_type, body) catch |err| {
            err_handler.reportError(.session, "Failed to encode control frame", err);
            ctx.resetOpenResponse(stream_id);
            return;
        };
        ctx.finishResponse(stream_id, data);
    }
};
