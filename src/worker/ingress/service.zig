//! 业务请求的输入方向。OPEN 登记回程并绑定后端实例，DATA 沿用原流。
//! 只有当前输入必须停止时 append 才返回 InputStopped，回程独立收敛。

const std = @import("std");

const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const flow = @import("../flow.zig");
const responses = @import("../responses.zig");
const inflight = @import("../inflight.zig");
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
pub fn open(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) bool {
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
        return false;
    }

    // 传输路径（direct/relay）由服务端注册关系决定，客户端只指定 group + route_key。
    // realm 由网关从这条连接的 SNI 解析后补上：客户端拿不到跨 realm 的键，因此
    // 也无法把请求投进别人的后端（设计文档 §12.2）。
    const scope = ScopedRoute.scoped(ctx.realm, header.routeId().?);
    const transport = self.backends.getOrInstall(scope) catch |err| {
        std.log.warn("[ROUTE] cannot resolve backend: realm={} group=0x{x} route=0x{x} error={}", .{ ctx.realm, header.group, header.route_key, err });
        const message = if (err == error.RouteNotFound) "route not found" else "backend unavailable";
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, message);
        return false;
    };

    // 两个拒绝理由分开报：运维要能区分"整机在途满了"（扩容/查后端慢）和
    // "这个 realm 超了它的公平份额"（找接入方），两者的处置完全不同（§12.4）。
    const admission = self.inflight.reserve(.route, ctx.realm) catch {
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "gateway busy");
        return false;
    };
    switch (admission) {
        .ok => {},
        .table_full => {
            std.log.warn("[ROUTE] in-flight request table full, rejecting stream={}", .{stream_id});
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "too many in-flight requests");
            return false;
        },
        .realm_over_share => {
            std.log.warn("[ROUTE] realm over in-flight share: realm={} stream={}", .{ ctx.realm, stream_id });
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "realm in-flight quota exceeded");
            return false;
        },
    }

    ctx.reserveInboundExchange() catch {
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "gateway busy");
        return false;
    };
    const is_last = header.isLast();
    const handle = transport.sendStream(null, parsed.bytes, is_last) catch |err| {
        err_handler.reportError(.session, "Failed to open backend stream", err);
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "backend unavailable");
        return false;
    };

    const backend: BackendStream = .{
        .key = .{ .transport = transport.id(), .stream = handle },
        .scope = scope,
        .response_mode = header.response_mode,
    };

    const owner = inflight.ClientStream{ .session = ctx.session_handle, .stream_id = stream_id };
    const wants_reply = header.response_mode == .required and !ctx.responseClosed(stream_id);
    self.inflight.commitRoute(backend.key, .{
        .owner = owner,
        .request_done = is_last,
        .response_suppressed = !wants_reply,
        .realm = ctx.realm,
        .last_active_at = now,
    });
    if (!is_last) flow.forwarded(&self.inflight, backend.key, &ctx.transport, stream_id, transport, .request);
    // 一次性交换不留句柄：后端流已经随首帧 fin，条目只用来拒绝这条流上的后续帧。
    ctx.registerInboundExchangeAssumeCapacity(stream_id, if (is_last) .complete else .{ .service = backend });

    // 空 FIN 只表示请求已被网关接纳。ResponseMode.none 不等待后端完成业务处理。
    if (is_last and header.response_mode == .none) {
        ctx.finishResponse(stream_id, &.{});
    }

    std.log.info("[ROUTE] client_stream={} -> backend_stream={} realm={} group=0x{x} route=0x{x} single={}", .{ stream_id, handle, ctx.realm, header.group, header.route_key, is_last });
    return true;
}

/// DATA 与传输层空 FIN 都只能续写 OPEN 时绑定的后端流。
/// null 表示没有应用帧的 FIN，不能据此构造一条新的 DATA。
pub fn append(
    self: *DataPlane,
    ctx: *ConnectionContext,
    stream_id: u64,
    active: *InboundExchange,
    frame: ?codec.Frame,
) error{InputStopped}!void {
    if (frame == null) active.input.service.transport_fin = true;
    const backend = active.input.service;
    // 空闲回收可能先于迟到的数据。已取消的流不能再补发 DATA 或 FIN。
    const now = self.nowUs();
    if (!self.inflight.touchRoute(backend.key, now)) {
        ctx.retireInput(stream_id);
        return error.InputStopped;
    }
    const transport = self.backends.boundTransport(backend.scope, backend.key.transport) orelse {
        std.log.warn("[STREAM] transport disappeared mid-exchange: stream={}", .{stream_id});
        responses.failRoute(self, backend.key, "backend unavailable");
        return error.InputStopped;
    };

    const bytes = if (frame) |f| f.bytes else &.{};
    const is_last = if (frame) |f| f.header.isLast() else true;
    _ = transport.sendStream(backend.key.stream, bytes, is_last) catch |err| {
        // The transport has observed STOP, but the queued event owns the state
        // transition. In particular, do not turn its still-valid response into an error.
        if (err == error.RequestStopped) return error.InputStopped;
        err_handler.reportError(.session, "Failed to append to backend stream", err);
        responses.failRoute(self, backend.key, "backend unavailable");
        return error.InputStopped;
    };

    if (!is_last) flow.forwarded(&self.inflight, backend.key, &ctx.transport, stream_id, transport, .request);
    if (is_last) {
        // 应用 EOF 后保留占位，传输 FIN 时由入口移除。回程独立结束。
        active.input = .complete;
        self.inflight.finish(backend.key, .request, now);
        if (backend.response_mode == .none) {
            ctx.finishResponse(stream_id, &.{});
        }
    }
}
