//! Raw QUIC 和 WSS 的共同入口。按会话句柄取得连接，再按流分帧。
//! 完整帧交给 ingress/dispatch.zig。传输 FIN、STOP 和 RESET 在这里独立处理。
//! 后端响应由 responses.zig 按 inflight.Tables 中保存的映射投回客户端。

const std = @import("std");

const protocol = @import("../protocol/mod.zig");
const codec = protocol.codec;
const AppError = protocol.frame.AppError;
const responses = @import("responses.zig");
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
/// Buffers.drain 接受 comptime 回调，把这三样打包传进去就没有虚函数
/// 调用，逐帧分派可以被内联。
const FrameDispatcher = struct {
    plane: *DataPlane,
    ctx: *ConnectionContext,
    stream_id: u64,
    /// 分帧循环里判定了协议违规，由调用方在循环外关闭连接。
    violation: bool = false,

    /// 逐帧分派；返回 false 让分帧循环立即停止。
    ///
    /// 清理动作一律不在这里做：解出的帧指向 spill 缓冲，循环期间释放它就是
    /// use-after-free，因此只置位，等 drainFrames 返回后再处理。
    fn onFrame(self: *FrameDispatcher, parsed: codec.Frame) bool {
        switch (dispatch.dispatchFrame(self.plane, self.ctx, self.stream_id, parsed)) {
            .continue_stream => return true,
            .stop_stream => return false,
            .close_connection => {
                self.violation = true;
                return false;
            },
        }
    }
};

/// 流数据到达：把字节切成完整帧，逐帧分派。
///
/// 拿不到 ctx 说明这条连接没在管理器里（例如 drain 期间刚被拒绝），直接丢弃。
///
/// 残帧缓冲是懒创建的：只有一次回调没带来整帧时才写进 ctx。帧边界对齐的
/// 常态下全程零拷贝、零分配，也不碰那张表——这是热路径的性能前提。
/// 传输无关的 logical stream 入口。Raw QUIC callback 与 WSS envelope 最终都落到这里。
/// `SessionHandle` 先做 generation 校验，迟到的 TCP/QUIC 事件不会命中复用后的槽位。
pub fn handleSessionData(self: *DataPlane, session: SessionHandle, stream_id: u64, data: []const u8, is_fin: bool) void {
    const ctx = self.conn_manager.getByHandle(session) orelse return;

    // 两种传输的请求都只能出现在 client-initiated bidi stream。
    // server-initiated bidi stream 是网关主动推送留下的反向半边，当前协议只允许对端
    // 用空 FIN 收尾，不能借它再发起一轮请求。把两类流在入口处分开，避免一条推送流
    // 被意外解释成客户端 Exchange。
    switch (client_session.StreamType.fromStreamId(stream_id)) {
        .client_bidi => {},
        .server_bidi => {
            if (data.len != 0) {
                std.log.warn("[STREAM] client sent application data on gateway-initiated stream {}", .{stream_id});
                closeConnection(ctx, .protocol_violation);
            }
            return;
        },
        .client_uni, .server_uni => {
            std.log.warn("[STREAM] unidirectional application stream is not supported: stream={}", .{stream_id});
            closeConnection(ctx, .protocol_violation);
            return;
        },
    }

    // Never infer retirement from the numeric age of an OPEN: QUIC streams are
    // independently ordered. Existing parsers and exchanges take precedence.
    if (!ctx.peer_node and ctx.inboundExchange(stream_id) == null and ctx.spills.get(stream_id) == null and
        ctx.stopped_inputs.contains(stream_id, false)) return;
    if (ctx.inboundExchange(stream_id)) |active| {
        if (active.input_stopped) {
            if (is_fin) ctx.removeInboundExchange(stream_id);
            return;
        }
    }
    var dispatcher = FrameDispatcher{ .plane = self, .ctx = ctx, .stream_id = stream_id };

    ctx.spills.drain(stream_id, data, FrameDispatcher, &dispatcher, FrameDispatcher.onFrame) catch |err| {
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

    if (dispatcher.violation) {
        closeConnection(ctx, .protocol_violation);
        return;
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
            // Push directions are independent of client request routing.
            if (stream_id & 3 != 0 or ctx.peer_node) {
                ctx.transport.resetSend(stream_id, 0);
                return;
            }
            const already_closed = ctx.responseClosed(stream_id);
            _ = self.inflight.suppressClientResponse(ctx.session_handle, stream_id);
            _ = self.inflight.suppressAuthResponse(ctx.session_handle, stream_id);

            // RFC 9000 的 STOP_SENDING 要求发送方用 RESET_STREAM 收敛自己的发送状态。
            // 不复用 replyControl：任何应用字节都可能被 reset 丢掉，而且对端已经明确
            // 表示不再接收这一方向。
            if (!already_closed) ctx.transport.resetSend(stream_id, 0);
            ctx.noteResponseClosed(stream_id);
        },
    }
}

/// 丢弃一条被 RESET_STREAM 中止的输入方向及其局部分帧状态。
fn resetClientInput(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64) void {
    const had_spill = ctx.spills.get(stream_id) != null;
    ctx.spills.drop(stream_id);

    const active = ctx.inboundExchange(stream_id) orelse {
        if (stream_id & 3 != 0) return;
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
    if (!active.input_complete and !active.input_stopped) {
        // 未提交完整输入的主动取消必须取消后端流，不能伪装成正常 FIN。
        if (active.backend) |backend| {
            self.cancelBackendStream(backend.key);
            self.inflight.closeRoute(backend.key);
        }
        if (active.push_session != 0) egress.abortSessionById(self, active.push_session);

        // 输入缺少应用 eof，这次交换不可能再成功。RESET 返回方向让客户端立即得到
        // 异常结束；若只清内部状态，客户端会一直读到自己的 deadline。
        ctx.resetOpenResponse(stream_id);
    }
    if (active.input_stopped or !active.input_complete) ctx.stopped_inputs.remember(stream_id);
    // 已经完整提交的请求只释放输入解析状态，回程映射继续存活；RESET_STREAM 本身
    // 不等同于 STOP_SENDING，客户端仍可能等待另一方向的响应。
    ctx.removeInboundExchange(stream_id);
}

/// 对端结束输入方向（Raw QUIC 或 WSS FIN）。
///
/// 残帧还在说明客户端发了半个帧就关流，那半个帧只能丢弃。
/// 交换也要收尾：客户端可能没来得及发 eof 就把流关了，此时后端流还等着结束标记。
pub fn finishClientStream(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64) void {
    if (ctx.spills.get(stream_id)) |spill| {
        if (spill.items.len > 0) {
            std.log.warn("[STREAM] stream {} ended with {} bytes of a partial frame", .{ stream_id, spill.items.len });
        }
        ctx.spills.drop(stream_id);
    }
    if (ctx.inboundExchange(stream_id)) |active| {
        if (active.input_stopped) {
            ctx.removeInboundExchange(stream_id);
            return;
        }
        if (active.backend) |backend| {
            self.finishBackendStream(backend) catch |err| {
                if (err == error.RequestStopped) {
                    active.transport_fin = true;
                    return;
                }
                responses.failRoute(self, backend.key, "backend unavailable");
                ctx.removeInboundExchange(stream_id);
                return;
            };
        }
        if (!active.input_complete and active.response_mode == .none) {
            self.finishResponseWithoutPayload(ctx.session_handle, stream_id);
        }
        // 会话流被 FIN 掉却没发过 eof：尾巴永远不会来，就地作废，
        // 否则下游客户端会一直等下去。
        if (active.push_session != 0) egress.abortSessionById(self, active.push_session);
        ctx.removeInboundExchange(stream_id);
    }
}

/// 关闭整条连接（协议违规）。
///
/// 带上应用层错误码，客户端才能区分"网关正常下线"和"我发出的字节被判违规"
/// ——后者需要修客户端，前者只需要重连。
fn closeConnection(ctx: *ConnectionContext, code: AppError) void {
    ctx.transport.close(@intFromEnum(code));
}
