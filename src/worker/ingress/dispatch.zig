//! OPEN 决定权限和目的地。后续 DATA 只能沿该交换已固定的后端流或推送会话投递。
//! 客户端和对等网关使用独立的目的地白名单。

const std = @import("std");

const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const auth = @import("../auth.zig");
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const InboundExchange = connection.InboundExchange;
const egress = @import("../egress.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;

const service = @import("service.zig");
const channels = @import("channels.zig");

/// 单条客户端连接允许的并发交换数量。
///
/// 每次进行中的交换都占着一条后端 QUIC 流和一条在途映射。没有这道限制，
/// 单个客户端只要不断开新流就能吃满 Worker 的在途表和后端的流配额。
pub const max_inbound_exchanges_per_connection: usize = 64;

/// 单帧分派的结果。
pub const FrameOutcome = enum {
    /// 继续处理本次回调里剩下的帧。
    continue_stream,
    /// 停止分帧，但不额外清理（连接已被标记关闭）。
    stop_stream,
    /// 停止分帧，并在循环外关闭整条连接。
    close_connection,
};

/// 分派一个完整帧。
///
/// 先看这条流有没有在进行中的交换，再决定这一帧的含义——目的地是流级属性，
/// 只在 OPEN 上声明，所以 DATA 的去向只能从交换状态里查。这也顺带消掉了帧走私：
/// 后续帧即使伪造 8 字节的 OPEN 帧头，也改不了已经定型的投递目标。
pub fn dispatchFrame(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) FrameOutcome {
    if (ctx.inboundExchange(stream_id)) |active| {
        if (active.input_stopped) return .stop_stream;
        // eof 之后这条流上不该再有帧。这是无歧义的编码器错误：网关这边条目还在，
        // 说明它确实见过这次交换的结束标记。
        if (active.input_complete) {
            std.log.warn("[STREAM] frame after eof on stream {}", .{stream_id});
            return .close_connection;
        }
        // 一条流一次交换。交换还没结束就又来 OPEN，说明对端在复用流；
        // 放行会让同一条客户端流上挂两条后端流，响应交错回来无法区分。
        if (parsed.header.isOpen()) {
            std.log.warn("[STREAM] a second OPEN on live stream {}", .{stream_id});
            return .close_connection;
        }
        // 对等节点的会话流：这一帧是流式推送的续传，沿会话投递（设计文档 §5.3）。
        if (active.push_session != 0) return continueSessionFrame(self, active, parsed);
        service.append(self, ctx, stream_id, active, parsed) catch return .stop_stream;
        return .continue_stream;
    }

    if (!ctx.peer_node and ctx.stopped_inputs.contains(stream_id, false)) return .stop_stream;
    if (parsed.header.isOpen()) return openInboundExchange(self, ctx, stream_id, parsed);

    // 查不到交换的 DATA 帧一律丢弃，**不**升级为协议违规。
    //
    // 看起来这违反了"首帧必须是 OPEN"，但网关无法区分两种情形：客户端真的先发了
    // DATA，还是这次交换刚刚被业务级理由拒掉（配额满、路由不存在）而没有留条目。
    // 后者是正常运行中会发生的——客户端收到错误帧时，后面的分片早就在路上了。
    // 既然分不清，就不能升级：否则一次配额拒绝会顺带杀掉整条连接。
    //
    // 丢弃是安全的：这一帧已经被完整解析，帧边界没有丢失，也没有任何字节被转发。
    std.log.warn("[STREAM] DATA frame with no live exchange on stream {}", .{stream_id});
    return .continue_stream;
}

/// OPEN 帧：按目的地开一次新交换。
fn openInboundExchange(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) FrameOutcome {
    // 对等网关节点走完全不同的一套白名单：它只能投递，不能请求。
    if (ctx.peer_node) return openPeerNodeExchange(self, ctx, stream_id, parsed);

    // QUIC 本身不允许复用 stream id；WSS 的 logical stream 必须在 binding 中显式
    // 提供同一保证。必须先 claim 再做认证/配额/路由判断：即使 OPEN 被业务拒绝，
    // 这个 id 也已经被对端使用，不能稍后伪装成一条全新的 exchange。
    if (!ctx.transport.claimInboundExchange(stream_id)) {
        std.log.warn("[STREAM] client reused or reordered logical stream {}", .{stream_id});
        return .close_connection;
    }

    switch (parsed.header.dest_kind) {
        // 客户端无权直接寻址其他客户端（设计文档 §5.4）。可靠广播必须走
        // "客户端 → 后端 → 网关 → N 个客户端"两跳，否则落库、反垃圾、定序
        // 这些业务逻辑全被绕过。越权是编码器在故意构造，按协议违规处理。
        .peer, .multicast => {
            std.log.warn("[STREAM] client tried to address {s} on stream {}", .{ @tagName(parsed.header.dest_kind), stream_id });
            return .close_connection;
        },
        .gateway, .service => {},
    }

    // 每次被接纳的交换都要占一个条目，条目要等 QUIC FIN 才清理。控制交换也算——
    // 否则客户端只要在新流上发心跳而从不关流，就能让这张表无界增长。
    if (ctx.inboundExchangeCount() >= max_inbound_exchanges_per_connection) {
        std.log.warn("[STREAM] too many concurrent exchanges on one connection, rejecting stream={}", .{stream_id});
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "too many concurrent exchanges");
        return .continue_stream;
    }

    if (parsed.header.dest_kind == .gateway) return openGatewayExchange(self, ctx, stream_id, parsed);
    service.open(self, ctx, stream_id, parsed);
    return .continue_stream;
}

/// 对等网关节点发来的一次投递（设计文档 §8.5 的跨节点那一半）。
///
/// ## 权限与客户端正好相反
///
/// 对等节点**只能**发 `.peer` / `.multicast`——它存在的唯一目的就是"把这一帧投给
/// 你节点上的这些目标"。反过来 `.service` 与 `.gateway` 一律拒：
///
/// - `.service`：借这条链路调别的后端等于绕过本节点的路由与配额，而它自己有后端。
/// - `.gateway`：控制交换（kick / 组成员变更）的权威在**后端**，不在别的网关节点。
///   放开它就等于任何一个节点都能指挥全集群，攻击面从"一个节点"扩大到"任意节点"。
///
/// ## realm 从帧头来，这里是唯一的例外
///
/// 对等节点连接的 SNI 不代表任何 realm（它是集群监听器），所以 realm 只能来自
/// `realmHint()`——即发送方节点按**它自己那条后端连接的注册表键**填进去的值。
/// 这不违反"realm 不从帧内容读"：那条规则防的是**不受信的对端**自称 realm，
/// 而对等节点持有集群 CA 签发的证书，它本来就持有所有 realm 的连接。
///
/// ## 一次性与流式都支持
///
/// 一次性投递（OPEN 带 eof）就地扇出、不留状态；流式投递（OPEN + DATA×N）在本节点
/// 开一个会话，**这条链路流就是它的身份**（设计文档 §5.3）。
fn openPeerNodeExchange(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) FrameOutcome {
    // 对等节点发来的都是单向投递语义：接收节点不会生成应用响应。这里钉死模式，
    // 避免发送方误以为这条跨节点流还存在一轮 request/response 生命周期。
    if (parsed.header.response_mode != .none) {
        std.log.warn("[PEER] delivery must use response_mode=none: stream={}", .{stream_id});
        return .close_connection;
    }

    switch (parsed.header.dest_kind) {
        .peer, .multicast => {},
        .gateway, .service => {
            std.log.warn("[PEER] a peer node may not address {s}: stream={}", .{ @tagName(parsed.header.dest_kind), stream_id });
            return .close_connection;
        },
    }

    // realmHint 对 `.peer` / `.multicast` 的 OPEN 恒非 null，上面的 switch 已经保证了。
    const realm = parsed.header.realmHint() orelse return .close_connection;

    if (!parsed.header.isLast()) return openPeerSession(self, ctx, stream_id, realm, parsed);

    egress.deliverFromPeer(self, realm, parsed.bytes);

    // 不登记交换：这一帧已经处理完，这条流上不会再有内容，留条目只会占额度。
    return .continue_stream;
}

/// 对等节点开了一个流式会话：登记"这条流 → 这个会话"，后续 DATA 才找得回来。
fn openPeerSession(
    self: *DataPlane,
    ctx: *ConnectionContext,
    stream_id: u64,
    realm: u16,
    parsed: codec.Frame,
) FrameOutcome {
    // 流式会话要留条目，因此也要受这条连接的并发上限约束——否则对等节点只要不断
    // 开新流就能让这张表无界增长。
    if (ctx.inboundExchangeCount() >= max_inbound_exchanges_per_connection) {
        std.log.warn("[PEER] too many concurrent sessions on one peer link, refusing stream={}", .{stream_id});
        return .continue_stream;
    }

    const session_id = egress.beginPeerSession(self, realm, parsed) orelse return .continue_stream;
    ctx.registerInboundExchange(stream_id, .{ .push_session = session_id, .response_mode = parsed.header.response_mode }) catch |err| {
        err_handler.reportError(.session, "Failed to track a peer streaming session", err);
        // 条目登记不上，后续 DATA 就再也对不上会话，这个会话只能就地作废
        // ——留着它等于让客户端收一段永远等不到尾巴的字节流。
        egress.abortSessionById(self, session_id);
        return .continue_stream;
    };
    return .continue_stream;
}

/// 会话流上的 DATA 帧：沿会话续传。
fn continueSessionFrame(self: *DataPlane, active: *InboundExchange, parsed: codec.Frame) FrameOutcome {
    egress.continuePeerSession(self, active.push_session, parsed);
    if (parsed.header.isLast()) {
        // 会话已经在 egress 那侧收尾。条目留着当"这条流用过了"的凭据，等 QUIC FIN
        // 时清理；会话号清零，免得收尾路径再去作废一个已经正常结束的会话。
        active.push_session = 0;
        active.input_complete = true;
    }
    return .continue_stream;
}

/// 与网关自身的交换：心跳、认证、断开等控制操作。
fn openGatewayExchange(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) FrameOutcome {
    // 流式控制交换（例如客户端持续上报遥测）协议上是允许的（设计文档 §5.1），
    // 但网关侧还没有消费方。明确拒绝而不是把首帧当成完整请求处理——后者会让
    // 客户端以为上报成功了。
    if (!parsed.header.isLast()) {
        std.log.warn("[CTRL] streaming control exchange is not supported yet: stream={}", .{stream_id});
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "streaming control exchange not supported");
        return .continue_stream;
    }

    // 记账在处理之前：handleControlFrame 可能置位 close_requested，此后不该再
    // 往这条连接的表里写东西。
    ctx.registerInboundExchange(stream_id, .{ .response_mode = parsed.header.response_mode, .input_complete = true }) catch |err| {
        err_handler.reportError(.session, "Failed to track control exchange", err);
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "gateway busy");
        return .continue_stream;
    };

    handleControlFrame(self, ctx, stream_id, parsed);
    return if (ctx.close_requested) .stop_stream else .continue_stream;
}

/// 控制帧本地处理：心跳/ping/断开由网关直接响应，认证委托给后端认证服务。
///
/// disconnect 只置位 close_requested，不当场关闭连接：本函数在分帧循环里
/// 被调用，销毁连接会让循环里后续的帧指向已释放内存。
///
/// 未知控制类型回一个错误帧而不是关连接——控制类型是开放空间，用一个网关
/// 还不认识的取值不代表对端的编码器坏了（例如客户端版本更新）。
fn handleControlFrame(self: *DataPlane, ctx: *ConnectionContext, client_stream_id: u64, parsed: codec.Frame) void {
    const ctrl = parsed.header.controlType() orelse {
        self.replyControl(ctx.session_handle, client_stream_id, .gateway_error, "unknown control type");
        return;
    };

    // 控制操作的返回契约是协议的一部分，而不是由实现碰巧决定：断开只触发连接
    // 关闭，不产生应用响应；其余客户端控制操作都必须拿到明确结果。模式不匹配是
    // 一次合法编码但不可执行的请求，因此回业务错误，不升级为连接级协议违规。
    const expected_mode = ctrl.clientRequestMode() orelse {
        self.replyControl(ctx.session_handle, client_stream_id, .gateway_error, "unsupported control type");
        return;
    };
    if (parsed.header.response_mode != expected_mode) {
        const message = if (expected_mode == .none)
            "control requires response_mode=none"
        else
            "control requires response_mode=required";
        self.replyControl(ctx.session_handle, client_stream_id, .gateway_error, message);
        return;
    }
    switch (ctrl) {
        .heartbeat => self.replyControl(ctx.session_handle, client_stream_id, .heartbeat_ack, &.{}),
        .ping => self.replyControl(ctx.session_handle, client_stream_id, .pong, parsed.body),
        .disconnect => {
            ctx.offline_reason = .client_disconnect;
            ctx.close_requested = true;
        },
        .bind_channel => channels.bindChannel(self, ctx, client_stream_id, parsed),
        .unbind_channel => channels.unbindChannel(self, ctx, client_stream_id, parsed),
        .auth_request => auth.delegateAuth(self, ctx, client_stream_id, parsed),
        else => unreachable, // clientRequestMode filters out all other operations.
    }
}
