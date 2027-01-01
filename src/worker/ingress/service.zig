//! 业务请求的输入方向。OPEN 登记回程并绑定后端实例，DATA 沿用原流。
//! 只有当前输入必须停止时 append 才返回 InputStopped，回程独立收敛。

const std = @import("std");

const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const flow = @import("../flow.zig");
const completion = @import("../exchange/completion.zig");
const Target = @import("../exchange/submit.zig");
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const InboundExchange = connection.InboundExchange;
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
    if (!ctx.allowsBusiness(now)) {
        std.log.warn("[AUTH] rejecting exchange, admission not valid: stream={}", .{stream_id});
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "authentication required");
        return false;
    }

    // 传输路径（direct/relay）由服务端注册关系决定，客户端只指定 group + route_key。
    // realm 由网关从这条连接的 SNI 解析后补上：客户端拿不到跨 realm 的键，因此
    // 也无法把请求投进别人的后端（设计文档 §12.2）。
    const target = Target.resolve(&self.backends, ctx.realm, header.routeId().?) catch |err| {
        const message = if (err == error.RouteNotFound) "route not found" else "backend unavailable";
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, message);
        return false;
    };
    const is_last = header.isLast();
    const key = target.open(&self.inflight, now, parsed.bytes, .{ .service = .{
        .ctx = ctx,
        .stream_id = stream_id,
        .mode = header.response_mode,
        .fin = is_last,
    } }) catch |err| {
        const message = switch (err) {
            error.TableFull => "too many in-flight requests",
            error.RealmOverShare => "realm in-flight quota exceeded",
            error.Busy => "gateway busy",
            error.Unavailable => "backend unavailable",
        };
        std.log.warn("[ROUTE] rejected realm={} stream={}: {s}", .{ ctx.realm, stream_id, message });
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, message);
        return false;
    };
    if (!is_last) flow.forwarded(&self.inflight, key, &ctx.transport, stream_id, target.transport, .request);

    // 空 FIN 只表示请求已被网关接纳。ResponseMode.none 不等待后端完成业务处理。
    if (is_last and header.response_mode == .none) {
        ctx.finishResponse(stream_id, &.{});
    }

    std.log.debug("[ROUTE] client_stream={} -> backend_stream={} realm={} group=0x{x} route=0x{x} single={}", .{ stream_id, key.stream, ctx.realm, header.group, header.route_key, is_last });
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
    const transport = self.backends.findById(backend.key.transport) orelse {
        std.log.warn("[STREAM] transport disappeared mid-exchange: stream={}", .{stream_id});
        completion.failRoute(self, backend.key, "backend unavailable");
        return error.InputStopped;
    };

    const bytes = if (frame) |f| f.bytes else &.{};
    const is_last = if (frame) |f| f.header.isLast() else true;
    _ = transport.sendStream(backend.key.stream, bytes, is_last) catch |err| {
        // The transport has observed STOP, but the queued event owns the state
        // transition. In particular, do not turn its still-valid response into an error.
        if (err == error.RequestStopped) return error.InputStopped;
        err_handler.reportError(.session, "Failed to append to backend stream", err);
        completion.failRoute(self, backend.key, "backend unavailable");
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
