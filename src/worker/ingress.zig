//! Raw QUIC 和 WSS 的共同入口。按会话句柄取得连接，再按流分帧。
//! 完整帧交给 ingress/dispatch.zig。传输 FIN、STOP 和 RESET 在这里独立处理。
//! 后端响应由 responses.zig 按 inflight.Tables 中保存的映射投回客户端。

const std = @import("std");

const protocol = @import("../protocol/mod.zig");
const codec = protocol.codec;
const AppError = protocol.frame.AppError;
const service = @import("ingress/service.zig");
const connection = @import("connection.zig");
const ConnectionContext = connection.ConnectionContext;
const client_session = @import("../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const egress = @import("egress.zig");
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
    outcome: dispatch.FrameOutcome = .continue_stream,

    /// 逐帧分派；返回 false 让分帧循环立即停止。
    ///
    /// FrameBuffers 保证回调期间残帧字节有效。销毁连接仍须等整个分帧循环退出。
    fn onFrame(self: *FrameDispatcher, parsed: codec.Frame) bool {
        self.outcome = dispatch.dispatchFrame(self.plane, self.ctx, self.stream_id, parsed);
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
    if (ctx.inboundExchange(stream_id) == null and ctx.spills.get(stream_id) == null and
        ctx.stopped_inputs.contains(stream_id, false))
    {
        // An earlier peer OPEN may have ended the exchange before the transport FIN.
        if (ctx.peer_node and is_fin) finishClientStream(self, ctx, stream_id);
        return;
    }

    var dispatcher = FrameDispatcher{ .plane = self, .ctx = ctx, .stream_id = stream_id };

    ctx.spills.drain(stream_id, data, self.nowUs, FrameDispatcher, &dispatcher, FrameDispatcher.onFrame) catch |err| {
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

    if (is_fin) finishClientStream(self, ctx, stream_id);

    // 关闭连接推迟到分帧循环之外：循环里分派的帧指向 spill 缓冲，
    // 连接一旦销毁，后续迭代就会读到已释放内存。
    if (ctx.close_requested) ctx.transport.close(0);
}

/// An incomplete OPEN cannot be answered with an application frame. Reject only
/// this stream. A fragmented DATA may already have a backend request to cancel.
fn refusePartialInput(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64) void {
    if (ctx.inboundExchange(stream_id) != null) {
        ctx.transport.stopReceive(stream_id, 0);
        resetClientInput(self, ctx, stream_id);
        return;
    }
    ctx.stopped_inputs.remember(stream_id);
    ctx.retired_inputs.remember(stream_id);
    ctx.transport.discard(stream_id, 0);
    ctx.noteResponseClosed(stream_id);
}

/// 对端显式取消某个方向。
///
/// RESET_STREAM 取消的是对端→网关的输入方向：只有尚未收到应用 eof 的交换才作废；
/// 已完整提交的请求仍可正常返回。STOP_SENDING 取消的是网关→对端的返回方向：请求
/// 副作用仍可继续，但所有后端响应原地降级为 discard，避免再写一条已被拒收的流。
/// 传输无关的方向取消入口。WSS RESET/STOP record 与 QUIC 对应事件共享同一处状态收敛。
pub fn handleSessionControl(self: *DataPlane, session: SessionHandle, stream_id: u64, event: client_session.StreamControl) void {
    const ctx = self.conn_manager.getByHandle(session) orelse return;
    switch (event) {
        .reset => resetClientInput(self, ctx, stream_id),
        .stop => {
            const stream_type = client_session.StreamType.fromStreamId(stream_id) orelse return;
            if (stream_type == .server_bidi) {
                // Detach before reset so later chunks and duplicate STOPs leave this stream alone.
                const token = self.conn_manager.tokenFor(session) orelse return;
                if (self.egress.sessions.removeLocal(token, stream_id)) ctx.transport.resetSend(stream_id, 0);
                return;
            }
            if (!ctx.peer_node) _ = self.inflight.suppressClientResponse(ctx.session_handle, stream_id);

            // RFC 9000 的 STOP_SENDING 要求发送方用 RESET_STREAM 收敛自己的发送状态。
            // 不复用 replyControl：任何应用字节都可能被 reset 丢掉，而且对端已经明确
            // 表示不再接收这一方向。
            ctx.resetOpenResponse(stream_id);
        },
    }
}

/// 丢弃一条被 RESET_STREAM 中止的输入方向及其局部分帧状态。
fn resetClientInput(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64) void {
    const had_spill = ctx.spills.get(stream_id) != null;
    ctx.spills.drop(stream_id);

    const active = ctx.inboundExchange(stream_id) orelse {
        if (client_session.StreamType.fromStreamId(stream_id) != .client_bidi) return;
        // A physical FIN may already have removed the parser, while a completed
        // request still owns its response. RESET then only acknowledges input.
        if (self.inflight.ownsClientStream(ctx.session_handle, stream_id)) return;
        if (!had_spill and (ctx.retired_inputs.contains(stream_id, true) or
            ctx.stopped_inputs.contains(stream_id, true))) return;
        // RESET 可能先于同一流已排队的应用字节到达，picoquic 会按最终大小丢弃那些
        // 字节。此时还没有 InboundExchange，但返回方向仍必须明确异常结束。
        ctx.resetOpenResponse(stream_id);
        ctx.stopped_inputs.remember(stream_id);
        ctx.retired_inputs.remember(stream_id);
        return;
    };
    switch (active.input) {
        .complete => {},
        .service => |backend| {
            self.cancelBackendStream(backend.key);
            self.inflight.closeRoute(backend.key);
        },
        .peer => |session_id| egress.abortSessionById(self, session_id),
    }
    if (active.input != .complete or ctx.peer_node) {
        ctx.resetOpenResponse(stream_id);
        ctx.stopped_inputs.remember(stream_id);
    }
    // 已经完整提交的请求只释放输入解析状态，回程映射继续存活；RESET_STREAM 本身
    // 不等同于 STOP_SENDING，客户端仍可能等待另一方向的响应。
    ctx.retireInput(stream_id);
}

/// 对端结束输入方向（Raw QUIC 或 WSS FIN）。
///
/// FIN 恰好落在帧边界时可以代替应用 EOF。残帧表示输入被截断，
/// 此时沿用 RESET 的回收逻辑，不能给未完整的请求回写成功 FIN。
fn finishClientStream(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64) void {
    if (ctx.spills.get(stream_id)) |spill| {
        std.log.warn("[STREAM] stream {} ended with {} bytes of a partial frame", .{ stream_id, spill.items.len });
        return resetClientInput(self, ctx, stream_id);
    }

    // 节点投递没有业务回复，仍需结束双向流的返回半边，才能归还流额度。
    // 单帧投递根本不登记交换，因此必须在查表前执行。
    if (ctx.peer_node) ctx.finishResponse(stream_id, &.{});
    const active = ctx.inboundExchange(stream_id) orelse return;
    switch (active.input) {
        .complete => {},
        .peer => |session_id| {
            // 对等节点提前 FIN，不再有尾帧，终止下游投递。
            egress.abortSessionById(self, session_id);
        },
        .service => service.append(self, ctx, stream_id, active, null) catch return,
    }
    ctx.retireInput(stream_id);
}

/// 关闭整条连接（协议违规）。
///
/// 带上应用层错误码，客户端才能区分"网关正常下线"和"我发出的字节被判违规"
/// ——后者需要修客户端，前者只需要重连。
fn closeConnection(ctx: *ConnectionContext, code: AppError) void {
    ctx.transport.close(@intFromEnum(code));
}
