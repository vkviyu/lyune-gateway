//! State scoped to a single logical client session and its incoming exchanges.
const std = @import("std");
const ClientBuffers = @import("frame_buffers.zig").ClientBuffers;

const foundation = @import("../foundation/mod.zig");
const RealmId = foundation.realm.RealmId;
const protocol = @import("../protocol/mod.zig");
const inflight = @import("inflight.zig");
const client_session = @import("../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const TransportSession = client_session.TransportSession;

/// OPEN 按 realm 选定实例。后续 DATA 和空 FIN 只用原实例和流句柄，不再选路。
pub const BackendStream = struct {
    key: inflight.StreamKey,
    response_mode: protocol.frame.ResponseMode,
    /// 客户端 FIN 抢在已排队的后端 STOP 前到达，消费 STOP 时无需再通知客户端。
    transport_fin: bool = false,
};

/// 入站条目从接纳 OPEN 保留到传输 FIN。应用 EOF 之后只需记住流已用过，
/// 后端回程由 inflight.Tables 独立持有。被拒绝的 OPEN 不登记。
pub const InboundExchange = struct {
    pub const Input = union(enum) {
        service: BackendStream,
        peer: u64, // 跨节点流式推送的会话号
        complete,
    };

    input: Input,
    /// 上传期间响应可能先结束，不能让历史窗口淘汰这个事实。
    response_closed: bool,
};

/// Remember exact matches only. A low QUIC stream ID may be new.
pub const StreamHistory = struct {
    highest: u64 = 0,
    bits: u256 = 0,

    pub fn remember(self: *StreamHistory, stream: u64) void {
        const ordinal = stream / 4;
        if (ordinal > self.highest) {
            const shift = ordinal - self.highest;
            self.bits = if (shift >= 256) 0 else self.bits << @intCast(shift);
            self.highest = ordinal;
        }
        const age = self.highest - ordinal;
        if (age < 256) self.bits |= @as(u256, 1) << @intCast(age);
    }

    pub fn contains(self: StreamHistory, stream: u64) bool {
        const ordinal = stream / 4;
        if (ordinal > self.highest) return false;
        const age = self.highest - ordinal;
        return age < 256 and self.bits & (@as(u256, 1) << @intCast(age)) != 0;
    }
};

/// 一条连接在整个集群里的唯一标识。
///
/// 后端拿它来精确指定"踢掉哪一条连接"（设计文档 §7.2 的后端 → 网关控制交换）。
/// `dest_id` 做不到这件事：它是一对多的（一个账号多台设备，§5.6），而换设备登录
/// 恰恰只想踢掉旧的那一台。
///
/// 它同时**自带位置**：`node_id` + `worker_id` 就是这条连接所在的 (节点, Worker)。
/// 这是 §8.4「两跳都不知道」的破解口——那节说的是客户端**首包**时还不知道自己的
/// `dest_id`，所以位置无法由身份决定；而 kick 的前提是连接已经认证过了，这时网关
/// 完全知道"我在哪"，只要在认证成功那一刻说出来就行。CID 不能事后重贴，token 可以。
///
/// 对后端**不透明**：它只负责原样存下、原样回传。位段布局是网关的内部约定，
/// 后端不解析、也不构造。
pub const ConnToken = packed struct(u128) {
    /// 槽位代次低 16 位。高位随 incarnation 编码，保持 16 字节线格式。
    generation: u16 = 0,
    /// 会话槽位下标。
    slot: foundation.config.SessionSlot = 0,
    /// 这条连接所在的 Worker。
    worker_id: u8 = 0,
    /// 这条连接所在的节点。
    node_id: u16 = 0,

    /// 进程随机基值与本槽位的代次高位组合，其他槽位复用不会改变本连接的 token。
    incarnation: u64 = 0,

    /// 线格式是大端 u128；后端把它当不透明 16 字节值存储。
    pub fn encode(self: ConnToken) u128 {
        return @bitCast(self);
    }

    pub fn decode(raw: u128) ConnToken {
        return @bitCast(raw);
    }
};

/// 业务连接上下文：附加在一条客户端接入传输会话上的业务数据。
pub const ConnectionContext = struct {
    /// Worker-local、传输无关且带槽位代次的会话身份。
    session_handle: SessionHandle,
    /// 接入传输的唯一业务操作入口。Worker 不应绕过它直接写 picoquic。
    transport: TransportSession,
    /// 这条连接所属的隔离域（设计文档 §12）。
    ///
    /// 握手完成时由 SNI 解析一次，此后**不可变**：它是路由键与 `dest_id` 的
    /// 命名空间前缀，中途改变等于把一条连接搬进别人的命名空间。客户端在帧里
    /// 没有任何字段能影响它。
    realm: RealmId,
    auth_policy: foundation.realm.Policy = .{},
    /// 是否已通过接入认证（由后端认证服务返回 auth_success 后置位）
    authenticated: bool = false,
    /// 这是一条**对等网关节点**的连接，不是客户端连接。
    ///
    /// 唯一来源是「它从集群监听器进来的」——那个端口要求由私有集群 CA 签发的客户端
    /// 证书，握手成功即等价于"对端是一个网关节点"（设计文档 §8.5）。
    ///
    /// 判据刻意是**结构性的**（从哪个监听器进来）而不是应用层握手：一条客户端连接
    /// 没有任何方式能让这个字段变成 true，因为它落在另一个 socket 上。这比"一个必须
    /// 被正确设置的标记"强一档——后者只要有一条代码路径忘了检查就是权限逃逸。
    ///
    /// 它放开的能力：可以发 `.peer` / `.multicast`，且 realm 取自帧头的
    /// `realmHint()` 而不是 SNI。对等节点本来就持有所有 realm 的连接，因此
    /// "它能指定任意 realm"不是新增的信任，而是它已有信任的一部分。
    peer_node: bool = false,
    /// 这条连接可被寻址的标识；0 表示不可被寻址（设计文档 §5.6）。
    ///
    /// 由认证服务在 `auth_success` 前缀里下发，网关从不采信客户端声明的值。
    /// 一个 `dest_id` 可以对应多条连接（同一账号的多台设备），因此它不是连接的
    /// 唯一键——连接的唯一键始终是 `session_handle`。只在本连接的 realm 内唯一。
    dest_id: u64 = 0,
    /// 准入失效时刻（微秒，与 DataPlane.nowUs 同一时钟）；0 表示不过期。
    ///
    /// 有它才有"最迟 T 秒后失效"的保证：否则 token 过期、账号吊销都无法反映到
    /// 已经建立的连接上。
    auth_expires_at: u64 = 0,
    /// datagram 通道表：下标即通道号，取值是绑定的组标识；0 表示未绑定（设计文档 §6.1）。
    ///
    /// 用定长数组内联在上下文里而不是哈希表：容量是 8，一次线性扫描比一次哈希更快，
    /// 而连接槽位本来就是启动期一次分配的，内联进去意味着运行期零分配。
    ///
    /// 0 当"未绑定"是安全的：`group_id == 0` 在组索引里本来就查不到任何东西
    /// （见 `groupConnections`），与 `dest_id == 0` 表示"不可寻址"是同一套约定。
    channels: [protocol.datagram.max_channels]u64 = @splat(0),
    connected_at: i64,
    /// 生命周期事件在同一 conn_token 上的严格递增序号。不同事件使用不同 QUIC 流，
    /// 只有这个序号能让 Reactor 在跨流乱序时稳定选择最新状态。
    lifecycle_sequence: u64 = 0,
    /// 最近一次尝试发布 online/refresh 的单调时钟。Reactor 把 online 当租约，
    /// Gateway 周期刷新；进程崩溃来不及发 offline 时，租约也会自行失效。
    lifecycle_refreshed_at: u64 = 0,

    spills: ClientBuffers,

    /// 入站 stream_id -> 接收状态。它不保存后端响应本身的生命周期。
    inbound_exchanges: std.AutoHashMap(u64, InboundExchange),
    stopped_inputs: StreamHistory = .{},
    closed_responses: StreamHistory = .{},

    /// 本次分帧循环结束后需要关闭这条连接。
    ///
    /// 不能在循环里就地关闭：正在分派的帧指向 spill 缓冲，连接一旦被销毁
    /// 后续迭代就会读到已释放内存。因此这里只置位，由分帧调用方收尾时处理。
    close_requested: bool = false,
    /// 主动关闭路径给生命周期事件留下的业务原因；null 时由 QUIC close event 推导。
    offline_reason: ?protocol.body.SessionLifecycle.Reason = null,

    pub fn init(
        allocator: std.mem.Allocator,
        handle: SessionHandle,
        transport: TransportSession,
        realm: RealmId,
    ) ConnectionContext {
        return .{
            .session_handle = handle,
            .transport = transport,
            .realm = realm,
            .connected_at = foundation.time.timestampSeconds(),
            .spills = .{ .allocator = allocator },
            .inbound_exchanges = std.AutoHashMap(u64, InboundExchange).init(allocator),
        };
    }

    pub fn deinit(self: *ConnectionContext) void {
        self.spills.deinit();
        self.inbound_exchanges.deinit();
    }

    /// The returned entry belongs to the context until the next table mutation.
    pub fn inboundExchange(self: *ConnectionContext, stream_id: u64) ?*InboundExchange {
        return self.inbound_exchanges.getPtr(stream_id);
    }

    pub fn responseClosed(self: *ConnectionContext, stream_id: u64) bool {
        if (self.inboundExchange(stream_id)) |active| return active.response_closed;
        if (self.closed_responses.contains(stream_id)) return true;
        const partial = self.spills.state(stream_id) orelse return false;
        return partial.response_closed;
    }

    pub fn noteResponseClosed(self: *ConnectionContext, stream_id: u64) void {
        if (self.inboundExchange(stream_id)) |active| {
            active.response_closed = true;
        } else if (self.spills.state(stream_id)) |partial| {
            partial.response_closed = true;
        }
        self.closed_responses.remember(stream_id);
    }

    /// 控制回复、认证结果和空 FIN 都会结束返回方向。STOP 已先到达时不再写入。
    pub fn finishResponse(self: *ConnectionContext, stream_id: u64, bytes: []const u8) void {
        if (self.responseClosed(stream_id)) return;
        self.transport.write(stream_id, bytes, true) catch |err| {
            foundation.err.reportError(.session, "Failed to finish client response", err);
            self.transport.resetSend(stream_id, 0);
        };
        self.noteResponseClosed(stream_id);
    }

    /// RESET is a terminal write. Preserve any response that already reached FIN.
    pub fn resetOpenResponse(self: *ConnectionContext, stream_id: u64) void {
        if (!self.responseClosed(stream_id)) self.transport.resetSend(stream_id, 0);
        self.noteResponseClosed(stream_id);
    }

    /// 登记一次新交换。
    pub fn registerInboundExchange(self: *ConnectionContext, stream_id: u64, input: InboundExchange.Input) !void {
        try self.reserveInboundExchange();
        _ = self.registerInboundExchangeAssumeCapacity(stream_id, input);
    }

    /// 业务 OPEN 在转发前预留条目，避免后端已处理请求后本地登记失败。
    pub fn reserveInboundExchange(self: *ConnectionContext) !void {
        try self.inbound_exchanges.ensureUnusedCapacity(1);
    }

    pub fn registerInboundExchangeAssumeCapacity(self: *ConnectionContext, stream_id: u64, input: InboundExchange.Input) *InboundExchange {
        // Transfer early STOP from the parser before publishing the input.
        const closed = self.responseClosed(stream_id);
        const slot = self.inbound_exchanges.getOrPutAssumeCapacity(stream_id);
        std.debug.assert(!slot.found_existing);
        slot.value_ptr.* = .{ .input = input, .response_closed = closed };
        return slot.value_ptr;
    }

    /// A new OPEN can be delivered out of order. Only an exact match should
    /// stop its bytes.
    pub fn inputStopped(self: *const ConnectionContext, stream_id: u64) bool {
        return self.stopped_inputs.contains(stream_id);
    }

    pub fn inputRetired(self: *const ConnectionContext, stream_id: u64) bool {
        return self.inputStopped(stream_id) or self.transport.inputEnded(stream_id);
    }

    pub fn markInputStopped(self: *ConnectionContext, stream_id: u64) void {
        self.stopped_inputs.remember(stream_id);
    }

    /// Abort both directions of a refused or timed-out input. An earlier STOP
    /// may already have terminated the response while the input stayed open.
    pub fn discardInput(self: *ConnectionContext, stream_id: u64) void {
        self.markInputStopped(stream_id);
        if (self.responseClosed(stream_id)) {
            self.transport.stopReceive(stream_id, 0);
        } else {
            self.transport.discard(stream_id, 0);
            self.noteResponseClosed(stream_id);
        }
        self.retireInput(stream_id);
    }

    /// 释放输入侧的解析状态和交换条目。分帧回调期间的 drop 会推迟到安全时刻。
    pub fn retireInput(self: *ConnectionContext, stream_id: u64) void {
        self.spills.drop(stream_id);
        _ = self.inbound_exchanges.remove(stream_id);
    }

    /// 当前这条连接上的交换数量，用于按连接限流。
    pub fn inboundExchangeCount(self: *const ConnectionContext) usize {
        return self.inbound_exchanges.count();
    }

    /// 这条连接此刻是否仍然被准入。
    ///
    /// 两个条件都要满足：认证通过过，且没有过期。分开存是因为它们的来源不同——
    /// 前者是认证服务的结论，后者是它给出的有效期。
    pub fn isAdmitted(self: *const ConnectionContext, now: u64) bool {
        return self.authenticated and (self.auth_expires_at == 0 or now < self.auth_expires_at);
    }

    /// 匿名连接可以使用后端授予的成员关系。已过期身份不能沿用清理前的绑定。
    pub fn canUseBindings(self: *const ConnectionContext, now: u64) bool {
        return if (self.authenticated) self.isAdmitted(now) else !self.auth_policy.required;
    }

    /// 可选认证允许匿名业务。在线租约和身份刷新仍需判断实际的认证状态。
    pub fn allowsBusiness(self: *const ConnectionContext, now: u64) bool {
        return !self.auth_policy.required or self.isAdmitted(now);
    }

    // ------------------------------------------------------------------------
    // datagram 通道表（设计文档 §6.1）
    // ------------------------------------------------------------------------

    /// 这个通道绑定的组；未绑定返回 null。
    pub fn channelGroup(self: *const ConnectionContext, channel: u8) ?u64 {
        if (channel >= self.channels.len) return null;
        const group_id = self.channels[channel];
        return if (group_id == 0) null else group_id;
    }

    /// 这条连接为这个组绑定的通道；没绑返回 null。
    ///
    /// 下行要用它：一个 datagram 投给组成员时，用的是**每个成员自己**的通道号
    /// ——通道号是连接本地的资源，不同成员完全可以给同一个组绑不同的号。
    pub fn channelFor(self: *const ConnectionContext, group_id: u64) ?u8 {
        if (group_id == 0) return null;
        for (self.channels, 0..) |bound, channel| {
            if (bound == group_id) return @intCast(channel);
        }
        return null;
    }

    /// 绑定一个通道；重复绑定同一个号即覆盖。
    ///
    /// 覆盖而不是拒绝：通道号是客户端自己的资源，它重用一个号只说明它换了房间，
    /// 而拒绝会逼客户端去猜哪个号还空着。
    pub fn bindChannel(self: *ConnectionContext, channel: u8, group_id: u64) void {
        if (channel >= self.channels.len) return;
        self.channels[channel] = group_id;
    }

    pub fn unbindChannel(self: *ConnectionContext, channel: u8) void {
        if (channel >= self.channels.len) return;
        self.channels[channel] = 0;
    }

    /// A group can have several channels. Remove every binding on leave.
    pub fn clearGroupChannels(self: *ConnectionContext, group_id: u64) void {
        for (&self.channels) |*channel| {
            if (channel.* == group_id) channel.* = 0;
        }
    }

    /// 清空所有绑定。
    ///
    /// **准入被吊销时必须调用。** §6.1 的取舍是"授权只在绑定时查一次，热路径上不做
    /// 任何权限判断"，那么权限消失的那一刻就得把通道一起收走——否则一条被踢掉、
    /// 还没断开的连接仍能继续往组里灌状态包。
    pub fn clearChannels(self: *ConnectionContext) void {
        @memset(&self.channels, 0);
    }
};
