//! Raw QUIC 和 WSS 的共同入口。按会话句柄取得连接，再按流分帧。
//! 完整帧交给 ingress/dispatch.zig。传输 FIN、STOP 和 RESET 在这里独立处理。
//! 后端响应由 responses.zig 按 inflight.Tables 中保存的映射投回客户端。

const std = @import("std");

const protocol = @import("../protocol/mod.zig");
const codec = protocol.codec;
const AppError = protocol.frame.AppError;
const completion = @import("exchange/completion.zig");
const service = @import("ingress/service.zig");
const connection = @import("connection.zig");
const ConnectionContext = connection.ConnectionContext;
const client_session = @import("../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const streaming = @import("delivery/streaming.zig");
const DataPlane = @import("data_plane.zig").DataPlane;

const dispatch = @import("ingress/dispatch.zig");
pub const handleEphemeral = @import("ingress/channels.zig").handleEphemeral;

/// 一条客户端流的分帧分派上下文。
///
/// ClientBuffers.drain 接受 comptime 回调，把这三样打包传进去就没有虚函数
/// 调用，逐帧分派可以被内联。
const FrameDispatcher = struct {
    plane: *DataPlane,
    ctx: *ConnectionContext,
    stream_id: u64,
    transport_fin: bool,
    outcome: dispatch.FrameOutcome = .continue_stream,

    /// 逐帧分派；返回 false 让分帧循环立即停止。
    ///
    /// FrameBuffers 保证回调期间残帧字节有效。销毁连接仍须等整个分帧循环退出。
    pub fn onFrame(self: *FrameDispatcher, parsed: codec.Frame) !bool {
        self.outcome = dispatch.dispatchFrame(self.plane, self.ctx, self.stream_id, parsed, self.transport_fin);
        return self.outcome == .continue_stream;
    }
};

/// 流数据到达：把字节切成完整帧，逐帧分派。
///
/// 拿不到 ctx 说明这条连接没在管理器里（例如 drain 期间刚被拒绝），直接丢弃。
///
/// 残帧缓冲是懒创建的：只有一次回调没带来整帧时才写进 ctx。帧边界对齐的
/// 常态下无需拷贝、分配或创建表项——这是热路径的性能前提。
/// 传输无关的 logical stream 入口。Raw QUIC callback 与 WSS envelope 最终都落到这里。
/// `SessionHandle` 先做 generation 校验，迟到的 TCP/QUIC 事件不会命中复用后的槽位。
pub fn handleSessionData(self: *DataPlane, session: SessionHandle, stream_id: u64, data: []const u8, is_fin: bool) void {
    const ctx = self.conn_manager.getByHandle(session) orelse return;

    // 两种传输的请求都只能出现在 client-initiated bidi stream。
    // server-initiated bidi stream 是网关主动推送留下的反向半边，当前协议只允许对端
    // 用空 FIN 收尾，不能借它再发起一轮请求。把两类流在入口处分开，避免一条推送流
    // 被意外解释成客户端 Exchange。
    const stream_type = client_session.StreamType.fromStreamId(stream_id) orelse {
        std.log.warn("[STREAM] invalid or unidirectional application stream: stream={}", .{stream_id});
        closeConnection(ctx, .protocol_violation);
        return;
    };
    if (stream_type == .server_bidi) {
        if (data.len != 0) {
            std.log.warn("[STREAM] client sent application data on gateway-initiated stream {}", .{stream_id});
            closeConnection(ctx, .protocol_violation);
        }
        return;
    }

    // Never infer retirement from the numeric age of an OPEN: QUIC streams are
    // independently ordered. Existing parsers and exchanges take precedence.
    const active = ctx.inboundExchange(stream_id);
    if (active == null and ctx.inputStopped(stream_id) and ctx.spills.get(stream_id) == null) return;

    // Empty records must preserve an early STOP. After Peer EOF only FIN matters.
    if (data.len == 0 or (ctx.peer_node and active != null and active.?.input == .complete)) {
        if (is_fin) endClientInput(self, ctx, stream_id, .fin);
        return;
    }

    var dispatcher = FrameDispatcher{ .plane = self, .ctx = ctx, .stream_id = stream_id, .transport_fin = is_fin };

    ctx.spills.drain(stream_id, data, self.nowUs, &dispatcher) catch |err| {
        if (err == error.TooManyPartialFrames) {
            refusePartialInput(self, ctx, stream_id);
            return;
        }
        // 分帧违规：字节流已经失去边界，任何续读都是猜测。同一个编码器产出的
        // 其他流同样不可信，所以关整条连接而不是只弃这一条流。
        std.log.warn("[STREAM] framing violation on stream {}: {}", .{ stream_id, err });
        closeConnection(ctx, .protocol_violation);
        return;
    };

    switch (dispatcher.outcome) {
        .close_connection => return closeConnection(ctx, .protocol_violation),
        .refused => {
            // 迟到的字节可能在历史窗口淘汰此流号后才到达，交给传输层停止接收。
            if (!is_fin) ctx.transport.stopReceive(stream_id, 0);
            if (ctx.peer_node) ctx.finishResponse(stream_id, &.{});
            return;
        },
        .continue_stream, .stop_stream => {},
    }

    if (is_fin) endClientInput(self, ctx, stream_id, .fin);

    // 关闭连接推迟到分帧循环之外：循环里分派的帧指向 spill 缓冲，
    // 连接一旦销毁，后续迭代就会读到已释放内存。
    if (ctx.close_requested) ctx.transport.close(0);
}

/// An incomplete OPEN cannot be answered with an application frame. Reject only
/// this stream. A fragmented DATA may already have a backend request to cancel.
fn refusePartialInput(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64) void {
    if (ctx.inboundExchange(stream_id) != null) {
        ctx.transport.stopReceive(stream_id, 0);
        endClientInput(self, ctx, stream_id, .reset);
        return;
    }
    if (ctx.transport.claimInboundExchange(stream_id)) ctx.discardInput(stream_id);
}

/// 对端显式取消某个方向。
///
/// RESET_STREAM 取消的是对端→网关的输入方向：只有尚未收到应用 eof 的交换才作废；
/// 已完整提交的请求仍可正常返回。STOP_SENDING 取消的是网关→对端的返回方向：请求
/// 副作用仍可继续，但所有后端响应原地降级为 discard，避免再写一条已被拒收的流。
/// 传输无关的方向取消入口。WSS RESET/STOP record 与 QUIC 对应事件共享同一处状态收敛。
pub fn handleSessionControl(self: *DataPlane, session: SessionHandle, stream_id: u64, event: client_session.StreamControl) void {
    const ctx = self.conn_manager.getByHandle(session) orelse return;
    const kind = client_session.StreamType.fromStreamId(stream_id) orelse return;
    if (kind == .server_bidi) {
        if (event == .stop) streaming.detachLocal(self, ctx, .{ .stop = stream_id });
        return;
    }
    switch (event) {
        .reset => endClientInput(self, ctx, stream_id, .reset),
        .stop => stopClientResponse(self, ctx, stream_id),
    }
}

/// STOP closes only the reply. An upload can precede, follow or outlive it.
fn stopClientResponse(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64) void {
    const session = ctx.session_handle;
    if (ctx.peer_node) return ctx.resetOpenResponse(stream_id);

    if (ctx.inboundExchange(stream_id)) |active| {
        if (active.input == .service) {
            self.inflight.suppressRouteResponse(active.input.service.key);
        } else {
            _ = self.inflight.suppressClientResponse(session, stream_id);
        }
    } else if (ctx.spills.get(stream_id) == null) {
        // After FIN, only an outstanding reply still needs a RESET. Before
        // OPEN, keep the STOP in the bounded input table until bytes arrive.
        if (ctx.inputRetired(stream_id)) {
            if (!self.inflight.suppressClientResponse(session, stream_id)) return;
        } else {
            ctx.spills.reserveInput(stream_id) catch return refusePartialInput(self, ctx, stream_id);
        }
    }
    ctx.resetOpenResponse(stream_id);
}

/// 帧边界上的 FIN 可以代替应用 EOF。截断帧与 RESET 都只能中止未完成的输入。
fn endClientInput(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, end: enum { fin, reset }) void {
    const spill = ctx.spills.get(stream_id);
    const pending = if (spill) |buf| buf.items.len else 0;
    const clean_fin = end == .fin and pending == 0;
    if (end == .fin and pending != 0)
        std.log.warn("[STREAM] stream {} ended with {} bytes of a partial frame", .{ stream_id, pending });

    // 节点单帧投递与 FIN 同批到达时没有输入条目，仍需归还双向流额度。
    if (ctx.peer_node and clean_fin) ctx.finishResponse(stream_id, &.{});

    if (ctx.inboundExchange(stream_id)) |active| {
        switch (active.input) {
            .complete => {},
            .peer => |id| streaming.abortSessionById(self, id),
            .service => |backend| if (clean_fin)
                service.append(self, ctx, stream_id, active, null) catch return
            else
                completion.cancelUpload(self, backend.key),
        }
        // 已提交的认证和业务请求仍可正常返回，RESET 只取消输入。
        if (clean_fin or (active.input == .complete and !ctx.peer_node)) return ctx.retireInput(stream_id);
    } else {
        if (ctx.peer_node and clean_fin) return;
        if (!ctx.peer_node and end == .reset and spill == null and ctx.inputRetired(stream_id)) return;
        // OPEN 未收齐就结束也要消耗 WSS 流号。重复 FIN 不能破坏之前提交的回复。
        if (!ctx.transport.claimInboundExchange(stream_id)) return ctx.spills.drop(stream_id);
    }
    // 先查询残帧中保存的 STOP，避免重复 RESET，然后再释放解析状态。
    ctx.resetOpenResponse(stream_id);
    ctx.markInputStopped(stream_id);
    ctx.retireInput(stream_id);
}

/// 关闭整条连接（协议违规）。
///
/// 带上应用层错误码，客户端才能区分"网关正常下线"和"我发出的字节被判违规"
/// ——后者需要修客户端，前者只需要重连。
fn closeConnection(ctx: *ConnectionContext, code: AppError) void {
    ctx.transport.close(@intFromEnum(code));
}
