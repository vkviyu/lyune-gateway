const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const control = @import("../../control/mod.zig");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const quic = @import("../../quic/mod.zig");
const TransportRegistry = backend.TransportRegistry;
const RouteId = backend.RouteId;
const ScopedRoute = backend.ScopedRoute;
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const codec = protocol.codec;
const DataPlane = @import("../data_plane.zig").DataPlane;

/// 记录 transport 收到的每一次上行调用，用来断言"一条客户端流对应一条后端流"。
pub const StreamRecorder = struct {
    incoming: ?backend.transport.TransportRecv = null,
    opened: usize = 0,
    appended: usize = 0,
    fins: usize = 0,
    last_handle: ?backend.transport.StreamHandle = null,
    /// 最后一次写入的字节，用来断言投递回报的内容。
    last_data: [512]u8 = undefined,
    last_len: usize = 0,

    /// 开流时返回的固定句柄，便于断言后续分片确实沿用了它。
    pub const opened_handle: backend.transport.StreamHandle = 0x2A;

    pub fn transport(self: *StreamRecorder) backend.BackendTransport {
        return backend.BackendTransport.init(StreamRecorder, self);
    }

    pub fn resolveImpl(_: *@This(), _: ?backend.transport.ResolveCallback) void {}

    pub fn sendStreamImpl(
        self: *@This(),
        handle: ?backend.transport.StreamHandle,
        data: []const u8,
        is_fin: bool,
    ) backend.TransportError!backend.transport.StreamHandle {
        if (data.len <= self.last_data.len) {
            @memcpy(self.last_data[0..data.len], data);
            self.last_len = data.len;
        }
        if (is_fin) self.fins += 1;
        if (handle) |value| {
            self.appended += 1;
            self.last_handle = value;
            return value;
        }
        self.opened += 1;
        self.last_handle = null;
        return opened_handle;
    }

    pub fn lastWrite(self: *const @This()) []const u8 {
        return self.last_data[0..self.last_len];
    }

    pub fn receiveImpl(self: *@This()) ?backend.transport.Receive {
        defer self.incoming = null;
        return .{ .event = self.incoming orelse return null };
    }

    pub fn releaseRecvImpl(_: *@This(), _: backend.transport.TransportRecv) void {}
};

/// Initialize in place. The data plane borrows its coordinator and recorder.
pub const DeliveryFixture = struct {
    coordinator: control.Coordinator = undefined,
    recorder: StreamRecorder = .{},
    worker: DataPlane = undefined,

    pub fn init(self: *@This(), workers: u16) !void {
        self.worker = try startWorker(&self.coordinator, workers, self.recorder.transport());
    }

    /// Peer 和数据报投递无需注册后端。
    pub fn initLocal(self: *@This(), workers: u16) !void {
        self.worker = try startWorker(&self.coordinator, workers, null);
    }

    pub fn deinit(self: *@This()) void {
        stopWorker(&self.worker);
    }

    pub fn push(self: *@This(), event: backend.transport.TransportRecv) void {
        @import("../egress.zig").handlePush(&self.worker, self.recorder.transport(), test_realm, event);
    }
};

/// The business plane can be exercised without opening sockets or starting xev.
pub fn testWorker(allocator: std.mem.Allocator, coordinator: *control.Coordinator, transport: ?backend.BackendTransport) !DataPlane {
    var registry = TransportRegistry.init(allocator);
    errdefer registry.deinit();
    if (transport) |tr| try registry.register(test_scope, tr);
    return DataPlane.init(allocator, .{
        .now_us = quic.c.currentTime,
        .worker_id = 0,
        .coordinator = coordinator,
        .realms = &test_realms,
        .redirect_ports = .{ .raw_quic = 0 },
        .max_connections = 256,
        .peer_listener_enabled = true,
        .max_datagram_frame_size = 1200,
    }, registry);
}

/// 与默认域部署相同，Worker 在整个测试期间借用这个策略。
const test_realms: foundation.realm.Table = .{ .default_policy = .{} };

/// 原地启动。Worker 借用协调器，调用者必须保持它的地址稳定。
pub fn startWorker(coordinator: *control.Coordinator, worker_count: u16, transport: ?backend.BackendTransport) !DataPlane {
    const allocator = std.testing.allocator;
    coordinator.* = try control.Coordinator.init(std.testing.io, allocator, .{
        .node_id = 1,
        .advertise_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .forward_address = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 0),
        .worker_count = worker_count,
        .handoff_queue_capacity = 4,
    });
    errdefer coordinator.deinit();
    try coordinator.start();
    errdefer coordinator.stop();
    return testWorker(allocator, coordinator, transport);
}

pub fn stopWorker(worker: *DataPlane) void {
    const coordinator = worker.coordinator;
    worker.deinit();
    coordinator.stop();
    coordinator.deinit();
}

/// Select a real affinity key for the requested Worker hint. Keep the search
/// bounded so a broken placement function fails the test instead of spinning.
pub fn destinationForWorker(view: foundation.placement.View, worker_id: u8) !u64 {
    for (1..1025) |dest_id| {
        const preferred = view.candidates(test_realm, dest_id);
        if (preferred.len != 0 and preferred.items[0].worker_id == worker_id) return dest_id;
    }
    return error.MissingWorkerCandidate;
}

pub const test_route = RouteId.init(0x11, 0x22);
/// 单 realm 部署的取值：testWorker 用默认 realms 表，任何连接都落进 default_realm。
pub const test_realm: foundation.realm.RealmId = foundation.realm.default_realm;
/// 注册表键：客户端帧里只有 test_route，realm 由网关补上。
pub const test_scope = ScopedRoute.scoped(test_realm, test_route);

pub fn testDetachedContext(allocator: std.mem.Allocator, raw_handle: usize, realm: foundation.realm.RealmId) ConnectionContext {
    return ConnectionContext.init(
        allocator,
        .{ .slot = 0, .generation = 1 },
        quic.session.init(@ptrFromInt(raw_handle)),
        realm,
    );
}
/// 拼一个后端主动发起的 `.peer` 推送帧：目标列表前缀 + 负载。
pub fn testPushFrame(
    frame_buf: []u8,
    body_buf: []u8,
    targets: []const u64,
    payload: []const u8,
    flags: protocol.frame.Flags,
) ![]const u8 {
    return targetFrame(frame_buf, body_buf, .peer, .{}, targets, payload, flags);
}

pub fn targetFrame(
    frame_buf: []u8,
    body_buf: []u8,
    kind: protocol.frame.DestKind,
    route: RouteId,
    targets: []const u64,
    payload: []const u8,
    flags: protocol.frame.Flags,
) ![]const u8 {
    const list_len = try protocol.body.TargetList.encode(body_buf, targets);
    @memcpy(body_buf[list_len..][0..payload.len], payload);

    var encoder = codec.FrameEncoder.init(frame_buf);
    return encoder.encodeOpen(kind, route, .none, flags, body_buf[0 .. list_len + payload.len]);
}

/// 拼一个后端 → 网关的控制帧：目标列表就是 conn_token 列表。
///
/// 线格式与客户端方向的控制帧完全相同（`.gateway` + `route_key = ControlType`）——
/// 语法对称，权限不对称（§1.5）。这里用 `encodeOpen` 指定标志位，
/// 只为了能控制 `report` 位。
pub fn testControlFrame(
    frame_buf: []u8,
    body_buf: []u8,
    ctrl: protocol.frame.ControlType,
    targets: []const u128,
    flags: protocol.frame.Flags,
) ![]const u8 {
    const list_len = try protocol.body.TokenList.encode(body_buf, targets);
    var encoder = codec.FrameEncoder.init(frame_buf);
    return encoder.encodeOpen(.gateway, .init(0, @intFromEnum(ctrl)), .none, flags, body_buf[0..list_len]);
}

/// 后端主动流上的一个事件。`peer_initiated` 是"推送"与"孤儿响应"的判据。
pub fn testPushEvent(backend_stream: backend.transport.StreamHandle, data: []const u8) backend.transport.TransportRecv {
    return .{
        .stream_id = backend_stream,
        .data = data,
        .is_fin = true,
        .peer_initiated = true,
    };
}

/// 后端主动流上的一个**流还没结束**的事件：流式推送的每一跳都是这个形态。
///
/// 与 `testPushEvent` 的差别只有 is_fin。它很关键：带 fin 的事件意味着后端把流关了，
/// 会话会就地作废。
pub fn testStreamEvent(backend_stream: backend.transport.StreamHandle, data: []const u8) backend.transport.TransportRecv {
    return .{
        .stream_id = backend_stream,
        .data = data,
        .is_fin = false,
        .peer_initiated = true,
    };
}
