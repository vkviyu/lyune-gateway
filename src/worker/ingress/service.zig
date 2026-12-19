//! 业务请求的输入方向。OPEN 登记回程并绑定后端实例，DATA 沿用原流。
//! 只有当前输入必须停止时 append 才返回 InputStopped，回程独立收敛。

const std = @import("std");

const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const responses = @import("../responses.zig");
const backend_mod = @import("../../backend/mod.zig");
const ScopedRoute = backend_mod.ScopedRoute;
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const InboundExchange = connection.InboundExchange;
const BackendStream = connection.BackendStream;
const DataPlane = @import("../data_plane.zig").DataPlane;

/// 与后端服务的交换：开一条后端流，登记回程映射。
///
/// 一次性交换（OPEN 直接带 eof）与流式交换走同一条路径，区别只在开流时是否
/// 顺带 fin、以及要不要留住句柄给后续 DATA 用。
pub fn open(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) void {
    const header = parsed.header;
    const now = self.nowUs();

    // 接入门禁只在 OPEN 上检查。这是**准入**而不是逐帧授权：交换一旦放行，
    // 后续 DATA 骑的就是已经过门禁的那次交换，不必重复判定。
    //
    // 判据是"已认证且未过期"。只看 authenticated 的话，token 过期与账号吊销
    // 都无法反映到已经建立的连接上（设计文档 §10.2）。
    if (ctx.auth_policy.required and !ctx.isAdmitted(now)) {
        std.log.warn("[AUTH] rejecting exchange, admission not valid: stream={}", .{stream_id});
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "authentication required");
        return;
    }

    // 传输路径（direct/relay）由服务端注册关系决定，客户端只指定 group + route_key。
    // realm 由网关从这条连接的 SNI 解析后补上：客户端拿不到跨 realm 的键，因此
    // 也无法把请求投进别人的后端（设计文档 §12.2）。
    const scope = ScopedRoute.scoped(ctx.realm, header.routeId().?);
    const transport = self.backends.find(scope) orelse {
        std.log.warn("[ROUTE] route not found: realm={} group=0x{x} route=0x{x}", .{ ctx.realm, header.group, header.route_key });
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "route not found");
        return;
    };

    // 两个拒绝理由分开报：运维要能区分"整机在途满了"（扩容/查后端慢）和
    // "这个 realm 超了它的公平份额"（找接入方），两者的处置完全不同（§12.4）。
    switch (self.inflight.reserveRoute(ctx.realm, now)) {
        .ok => {},
        .table_full => {
            std.log.warn("[ROUTE] in-flight request table full, rejecting stream={}", .{stream_id});
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "too many in-flight requests");
            return;
        },
        .realm_over_share => {
            std.log.warn("[ROUTE] realm over in-flight share: realm={} stream={}", .{ ctx.realm, stream_id });
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "realm in-flight quota exceeded");
            return;
        },
    }

    const is_last = header.isLast();
    const handle = transport.sendStream(scope.route, null, parsed.bytes, is_last) catch |err| {
        err_handler.reportError(.session, "Failed to open backend stream", err);
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "backend unavailable");
        return;
    };

    const backend: BackendStream = .{
        .key = .{ .transport = transport.id(), .stream = handle },
        .scope = scope,
    };

    self.inflight.openRoute(backend.key, .{
        .owner = .{ .session = ctx.session_handle, .stream_id = stream_id },
        .request_done = is_last,
        .target = switch (header.response_mode) {
            .required => if (ctx.closed_responses.contains(stream_id, false)) .discard else .{ .client = .{ .session = ctx.session_handle, .stream_id = stream_id } },
            .none => .discard,
        },
        .realm = ctx.realm,
        .last_active_at = now,
    }) catch |err| {
        // 登记不上回程映射，后端的响应就找不回客户端。当场把后端流收尾，
        // 否则它会一直等一个永远不来的 eof。
        self.cancelBackendStream(backend.key);
        err_handler.reportError(.session, "Failed to track in-flight request", err);
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "gateway busy");
        return;
    };

    // 一次性交换不留句柄：后端流已经随首帧 fin，条目只用来拒绝这条流上的后续帧。
    ctx.registerInboundExchange(stream_id, .{
        .backend = if (is_last) null else backend,
        .response_mode = header.response_mode,
        .input_complete = is_last,
        .response_closed = ctx.responseClosed(stream_id),
    }) catch |err| {
        self.cancelBackendStream(backend.key);
        self.inflight.closeRoute(backend.key);
        err_handler.reportError(.session, "Failed to track exchange", err);
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "gateway busy");
        return;
    };

    if (is_last and header.response_mode == .none) {
        self.finishResponseWithoutPayload(ctx.session_handle, stream_id);
    }

    std.log.info("[ROUTE] client_stream={} -> backend_stream={} realm={} group=0x{x} route=0x{x} single={}", .{ stream_id, handle, ctx.realm, header.group, header.route_key, is_last });
}

/// DATA 帧：沿同一条后端流追加，末帧顺带 fin。
///
/// 路由键不从帧里取——DATA 没有路由键，目的地在 OPEN 时就定型了。因此一条流的
/// 前后半段必定落到同一个后端。
pub fn append(
    self: *DataPlane,
    ctx: *ConnectionContext,
    stream_id: u64,
    active: *InboundExchange,
    parsed: codec.Frame,
) error{InputStopped}!void {
    const backend = active.backend orelse {
        // 走不到：进行中的交换只可能是 `.service` 的，而它必定带句柄
        // （`.gateway` 交换在 OPEN 时就已经结束）。留一条日志而不是 unreachable
        // ——将来放开流式控制交换时，这里会明确报出来而不是崩在生产环境。
        std.log.warn("[STREAM] live exchange without a backend stream: stream={}", .{stream_id});
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "unsupported exchange continuation");
        ctx.removeInboundExchange(stream_id);
        return;
    };

    const transport = self.backends.boundTransport(backend.scope, backend.key.transport) orelse {
        std.log.warn("[STREAM] transport disappeared mid-exchange: stream={}", .{stream_id});
        responses.failRoute(self, backend.key, "backend unavailable");
        ctx.removeInboundExchange(stream_id);
        ctx.spills.drop(stream_id);
        return error.InputStopped;
    };

    // 映射可能已经因真实空闲而被周期回收；先判定再发送，不能把一帧交给后端后才
    // 发现响应无处可回。完整 DATA 被接纳即算上行活动，发送失败路径会立即删映射。
    if (!self.inflight.touchRoute(backend.key, self.nowUs())) {
        std.log.warn("[STREAM] in-flight route expired mid-exchange: stream={}", .{stream_id});
        // 周期回收已经对这条后端流执行过 invalidateStream（RESET + STOP）。这里收到
        // 的是客户端越过 deadline 后仍在路上的迟到 DATA，绝不能再给已 discard 的流
        // 补 FIN：picoquic 会把它作为单流写失败返回，错误处理若放大就会误伤共享连接
        // 上仍然活跃的兄弟 exchange。只收掉本地解析状态；客户端此前已经收到 timeout。
        ctx.removeInboundExchange(stream_id);
        ctx.spills.drop(stream_id);
        return error.InputStopped;
    }

    const is_last = parsed.header.isLast();
    _ = transport.sendStream(backend.scope.route, backend.key.stream, parsed.bytes, is_last) catch |err| {
        // The transport has observed STOP, but the queued event owns the state
        // transition. In particular, do not turn its still-valid response into an error.
        if (err == error.RequestStopped) return;
        err_handler.reportError(.session, "Failed to append to backend stream", err);
        responses.failRoute(self, backend.key, "backend unavailable");
        ctx.removeInboundExchange(stream_id);
        ctx.spills.drop(stream_id);
        return error.InputStopped;
    };

    if (is_last) {
        // 交换结束但条目留着：它是"这条流已经用过了"的凭据，等 QUIC FIN 时清理。
        // 回程映射不能删——后端的响应还没回来。
        active.backend = null;
        active.input_complete = true;
        self.inflight.finishRequest(backend.key, self.nowUs());
        if (active.response_mode == .none) {
            self.finishResponseWithoutPayload(ctx.session_handle, stream_id);
        }
    }
}
