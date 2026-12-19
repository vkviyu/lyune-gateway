//! SWIM 成员协议纯状态机
//!
//! 实现 SWIM（Scalable Weakly-consistent Infection-style Process Group Membership）
//! 的核心状态机：随机轮转探测（ping）、k 委托间接探测（ping-req）、怀疑与反驳
//! （suspect / alive + incarnation）、搭载式 gossip 传播（piggyback）。
//!
//! 设计上的硬约束：本文件【不做任何 I/O、不读系统时钟、不用全局随机源】。
//!   - 输入：handleMessage(收到的字节) 与 tick(当前毫秒时刻)；
//!   - 输出：outbox 里待发送的编码帧 + 通过 EventListener 通知的视图变更。
//! 随机性来自 init 注入的种子。因此给定相同的输入序列，行为完全可复现——
//! 这是 sim.zig 确定性模拟测试的前提（设计文档 §8）。
//!
//! 状态机包含 anti-entropy 分片全量同步、Lifeguard 三项扩展、HMAC 双密钥认证、
//! 有界重放缓存、join/left 与静态 node_id 地址冲突检测。真实时钟和 UDP I/O 由
//! runner.zig 单线程驱动；Coordinator 负责 runner 与节点间转发隧道的进程级装配。

const std = @import("std");
const Params = @import("params.zig").Params;
const membership = @import("table.zig");
const codec = @import("codec.zig");
const foundation = @import("../../foundation/mod.zig");
const net = foundation.net;

const NodeId = membership.NodeId;
const Table = membership.Table;
const probes = @import("probe.zig");
const Probe = probes.Probe;

const gossip = @import("gossip.zig");
pub const Outgoing = gossip.Outgoing;

/// 状态机配置。
pub const Config = struct {
    /// 本节点 id（集群内唯一，静态配置）。
    node_id: NodeId,
    /// 本节点对外通告的 gossip 地址；转发层复用其 IP 并替换为 forward_port。
    address: net.Address,
    /// 成员表容量上限，node_id 必须小于此值。
    max_nodes: u16 = 1024,
    /// 随机种子：生产环境用随机值，模拟测试用固定值以保证可复现。
    seed: u64,
    /// gossip 当前预共享密钥；为空表示单机/开发模式不启用认证。
    secret: []const u8 = &.{},
    /// 轮换期旧密钥，仅用于验收入站消息；发送始终使用 secret。
    previous_secret: []const u8 = &.{},
    params: Params = .{},
};

/// 已认证成员消息暴露出的 node_id 地址冲突。
///
/// node_id 是静态唯一身份；继续运行会让 CID 转发目标不确定，因此真实 runner 必须 fail-fast。
pub const IdentityConflict = struct {
    node_id: NodeId,
    expected_address: net.Address,
    observed_address: net.Address,
};

/// 可观测计数器。只增不减，由协议线程写，诊断路径读（不要求严格同步）。
pub const Stats = struct {
    /// 解码失败而被丢弃的入站消息数（含畸形包与版本不符）。
    decode_failures: u64 = 0,
    /// HMAC 校验失败而被丢弃的消息数。
    auth_failures: u64 = 0,
    /// 发起的直接探测次数。
    probes_sent: u64 = 0,
    /// 对「关于自己的怀疑/死亡断言」的反驳次数。
    refutations: u64 = 0,
    /// 合并规则接受（引起视图变化）的 gossip 事件数。
    events_accepted: u64 = 0,
    /// 发出的消息帧总数。
    messages_sent: u64 = 0,
    /// 发起的 anti-entropy 全量同步次数。
    syncs_started: u64 = 0,
    /// 接收的 anti-entropy 响应分片数。
    sync_chunks_received: u64 = 0,
    /// Buddy System 主动发给被怀疑节点的通知数。
    buddy_notifications: u64 = 0,
    /// 物理源地址与静态身份不匹配而被丢弃的消息数。
    ///
    /// 这类不匹配不进入 fail-fast：源地址不在 HMAC 覆盖范围内，攻击者可以
    /// 从任意地址重放捕获到的合法报文来伪造它。多网卡、容器重调度、NAT 后
    /// 的 gossip 也会正常触发。作为告警信号观察即可。
    address_mismatches: u64 = 0,
    /// 本地健康倍率增加次数。
    health_penalties: u64 = 0,
    /// 本地健康倍率恢复次数。
    health_recoveries: u64 = 0,
};

const changes = @import("events.zig");
const Suspicion = changes.Suspicion;

const anti_entropy = @import("anti_entropy.zig");

const replay_cache_capacity = 128;
const ReplayEntry = struct {
    sender: NodeId,
    tag: [codec.auth_tag_size]u8,
};

/// 单写者 SWIM 状态机。
/// 调用方必须串行执行 tick/handleMessage/join/leave；Table.lookup 可由数据面线程并发读取。
pub const Swim = struct {
    allocator: std.mem.Allocator,
    config: Config,
    /// 集群成员视图（不含本节点自身）。读侧接口见 Table.lookup。
    table: Table,
    /// 本节点 incarnation：每次反驳对自己的怀疑时递增。
    incarnation: u32 = 0,
    /// 优雅离开后保持 left，后续同步和怀疑处理不得把自己复活。
    has_left: bool = false,
    /// 首个已认证身份冲突；真实 runner 观察到后终止进程。
    identity_conflict: ?IdentityConflict = null,
    /// 探测序号计数器（直接探测与代发探测共用，保证本节点内唯一）。
    seq_counter: u32 = 0,
    rng: std.Random.DefaultPrng,
    /// 待发送帧。调用方每轮 tick/handleMessage 后取走并清空（pendingOutgoing/clearOutgoing）。
    outbox: std.ArrayList(Outgoing) = .empty,
    /// gossip 传播队列：每个 node_id 至多一条（新事件覆盖旧事件）。
    gossip_queue: gossip.Queue = .{},
    targets: probes.Targets = .{},
    probe: ?Probe = null,
    relays: probes.Relays = .{},
    /// 按 node_id 索引的 suspicion 状态；到点仍未被反驳则断言 dead。
    suspicions: []?Suspicion,
    /// Lifeguard Local Health Multiplier，范围为 1..params.lhm_max_multiplier。
    health_multiplier: u8 = 1,
    /// anti-entropy 的下一次调度时刻。
    next_sync_at: u64 = 0,
    sync: ?anti_entropy.Session = null,
    /// 已认证报文的有限重放缓存；只由协议线程访问。
    replay_cache: [replay_cache_capacity]?ReplayEntry = @splat(null),
    replay_next: usize = 0,
    /// 下一个协议周期的开始时刻。
    next_period_at: u64 = 0,
    listener: ?membership.EventListener = null,
    stats: Stats = .{},

    /// 初始化确定性状态机并把本节点 alive 事件加入传播队列；不创建线程或 socket。
    pub fn init(allocator: std.mem.Allocator, config: Config) !Swim {
        try config.params.validate();
        if (config.node_id == membership.invalid_node_id) return error.InvalidNodeId;
        if (config.node_id >= config.max_nodes) return error.NodeIdOutOfRange;

        var table = try Table.init(allocator, config.max_nodes);
        errdefer table.deinit();
        const suspicions = try allocator.alloc(?Suspicion, config.max_nodes);
        errdefer allocator.free(suspicions);
        @memset(suspicions, null);

        var self: Swim = .{
            .allocator = allocator,
            .config = config,
            .table = table,
            .rng = std.Random.DefaultPrng.init(config.seed),
            .suspicions = suspicions,
            .next_sync_at = config.params.sync_interval_ms,
        };
        // 把自己的 alive 事件放进传播队列：新节点向种子发起首次探测时，
        // 对方就能从搭载事件里学到我们的 node_id 与地址（最小化的接入通告）。
        try self.queueGossip(self.selfEvent(.alive));
        return self;
    }

    /// 释放成员表、suspicion 槽位及协议队列；调用前不得再有写侧操作。
    pub fn deinit(self: *Swim) void {
        self.outbox.deinit(self.allocator);
        self.gossip_queue.deinit(self.allocator);
        self.targets.deinit(self.allocator);
        self.allocator.free(self.suspicions);
        self.table.deinit();
        self.* = undefined;
    }

    /// 注册成员变更监听器（回调在协议线程内同步执行，不得阻塞）。
    pub fn setListener(self: *Swim, listener: ?membership.EventListener) void {
        self.listener = listener;
    }

    /// 向一个静态种子发起 join。响应使用 anti-entropy 全量同步填充本地视图。
    /// 传输层只需把 pendingOutgoing 投递出去；没有 seeds 时该方法不会被调用。
    pub fn joinSeed(self: *Swim, address: net.Address) !void {
        self.sync = .{ .peer = membership.invalid_node_id, .deadline = self.scaledProtocolPeriod() };
        self.stats.syncs_started += 1;
        try self.sendSyncRequest(address, 1);
    }

    /// 广播优雅下线事件。left 不会被普通 gossip 的 alive 重新覆盖，
    /// 只有后续 join/重新加入并使用更高 incarnation 才能恢复。
    pub fn leave(self: *Swim) !void {
        if (self.has_left) return;
        self.has_left = true;
        self.incarnation +%= 1;
        const event = self.selfEvent(.left);
        try self.queueGossip(event);
        // 用一次控制消息立即把 left 带给当前成员，而不是等待下一轮探测。
        var it = self.table.iterator();
        while (it.next()) |member| {
            if (member.status != .left) try self.send(.ack, self.config.node_id, 0, 0, member.address);
        }
    }

    /// 注入静态种子成员（配置的 seeds 列表）。incarnation 从 0 起，
    /// 与对方节点的初始 incarnation 一致，保证怀疑/反驳的比较基准对齐。
    pub fn addPeer(self: *Swim, node_id: NodeId, address: net.Address) !void {
        if (node_id == self.config.node_id) return error.InvalidNodeId;
        const member: membership.Member = .{
            .node_id = node_id,
            .address = address,
            .status = .alive,
            .incarnation = 0,
        };
        _ = try self.table.upsert(member);
        self.notifyListener(member);
    }

    /// 集群成员只读视图（上层转发路径经由 Table.lookup 消费）。
    pub fn view(self: *const Swim) *const Table {
        return &self.table;
    }

    /// 待发送帧的只读切片。调用方发送完毕后必须调用 clearOutgoing。
    pub fn pendingOutgoing(self: *const Swim) []const Outgoing {
        return self.outbox.items;
    }

    /// 清空已由传输层消费的待发送帧，同时保留容量供后续协议周期复用。
    pub fn clearOutgoing(self: *Swim) void {
        self.outbox.clearRetainingCapacity();
    }

    /// 返回首次检测到的 node_id 地址冲突；冲突一旦出现便保持到状态机销毁。
    pub fn identityConflict(self: *const Swim) ?IdentityConflict {
        return self.identity_conflict;
    }

    // ========================================================================
    // 时间驱动：协议周期、探测超时、suspicion 超时
    // ========================================================================

    /// 推进协议时钟。now_ms 必须单调不减（同一毫秒可重复调用）。
    /// 建议调用频率不低于 probe_timeout 的一半，保证超时判定及时。
    pub fn tick(self: *Swim, now_ms: u64) !void {
        try self.expireSuspicions(now_ms);
        try self.driveProbe(now_ms);
        try self.driveAntiEntropy(now_ms);
        if (self.probe == null and now_ms >= self.next_period_at) {
            self.next_period_at = now_ms + self.scaledProtocolPeriod();
            try self.startProbe(now_ms);
        }
    }

    /// suspicion 到期仍未被反驳的成员，本地断言 dead 并向全集群传播。
    fn expireSuspicions(self: *Swim, now_ms: u64) !void {
        for (self.suspicions, 0..) |suspicion, id| {
            if (suspicion == null or now_ms < suspicion.?.deadline) continue;
            self.suspicions[id] = null;
            const member = self.table.get(@intCast(id)) orelse continue;
            if (member.status != .suspect) continue;
            try self.applyEvent(now_ms, .{
                .node_id = member.node_id,
                .status = .dead,
                .incarnation = member.incarnation,
                .address = member.address,
            });
        }
    }

    /// 推进在途探测：直接超时 → 发起间接探测；周期结束仍无应答 → 断言 suspect。
    fn driveProbe(self: *Swim, now_ms: u64) !void {
        if (self.probe == null) return;
        const probe = &self.probe.?;

        if (!probe.indirect_sent and now_ms >= probe.direct_deadline) {
            probe.indirect_sent = true;
            try self.sendIndirectProbes(probe.target, probe.seq);
        }

        if (now_ms >= probe.period_deadline) {
            const target = probe.target;
            // 注意：置空后 probe 指针即失效，后续只使用局部拷贝的 target。
            self.probe = null;
            self.penalizeHealth();
            const member = self.table.get(target) orelse return;
            if (member.status == .alive) {
                // 直接与间接探测全部失败：本地断言 suspect，等待对方反驳或超时判死。
                try self.applyEvent(now_ms, .{
                    .node_id = member.node_id,
                    .status = .suspect,
                    .incarnation = member.incarnation,
                    .address = member.address,
                });
                try self.sendBuddyNotification(member);
            }
        }
    }

    /// 开启新一轮探测：按随机化轮转顺序选取下一个 alive/suspect 成员。
    fn startProbe(self: *Swim, now_ms: u64) !void {
        const member = try self.targets.next(self.allocator, &self.table, self.rng.random()) orelse return;
        self.seq_counter +%= 1;
        self.probe = .{
            .target = member.node_id,
            .seq = self.seq_counter,
            .direct_deadline = now_ms + self.scaledProbeTimeout(),
            .period_deadline = now_ms + self.scaledProtocolPeriod(),
        };
        self.stats.probes_sent += 1;
        try self.send(.ping, self.config.node_id, self.seq_counter, 0, member.address);
    }

    fn sendIndirectProbes(self: *Swim, target: NodeId, seq: u32) !void {
        var chosen: [Params.max_indirect_probes]membership.Member = undefined;
        const helpers = probes.helpers(&self.table, target, chosen[0..self.config.params.indirect_probes], self.rng.random());
        for (helpers) |helper| {
            try self.send(.ping_req, self.config.node_id, seq, target, helper.address);
        }
    }

    /// 处理一条入站消息。解码失败静默丢弃并计数（网络输入不可信，不上抛）。
    /// 返回错误仅代表内存分配失败。
    pub fn handleMessage(self: *Swim, now_ms: u64, from: net.Address, bytes: []const u8) !void {
        const message = if (self.config.secret.len == 0)
            codec.decode(bytes) catch {
                self.stats.decode_failures += 1;
                return;
            }
        else blk: {
            const authenticated = codec.decodeAuthenticatedWithFallback(bytes, self.config.secret, self.config.previous_secret) catch |err| {
                switch (err) {
                    error.InvalidAuthTag, error.MissingAuthTag, error.SecretTooShort => self.stats.auth_failures += 1,
                    else => self.stats.decode_failures += 1,
                }
                return;
            };
            const tag_start = bytes.len - codec.auth_tag_size;
            var tag: [codec.auth_tag_size]u8 = undefined;
            @memcpy(&tag, bytes[tag_start..]);
            if (!self.acceptReplay(authenticated.sender, tag)) {
                self.stats.auth_failures += 1;
                return;
            }
            break :blk authenticated;
        };
        // 物理源地址不在 HMAC 覆盖范围内：攻击者可以从任意地址重放捕获到的
        // 合法报文，让接收方误判身份冲突。因此这里只丢弃报文并计数，
        // 绝不据此触发 fail-fast。真正的 node_id 克隆由 applyEventFrom
        // 基于已认证的事件内容判定。
        if (message.sender == self.config.node_id) {
            if (!std.meta.eql(self.config.address, from)) self.stats.address_mismatches += 1;
            return;
        }
        // relay ACK 保留逻辑目标为 sender，却由 helper 的地址发出，不能用源地址校验。
        // 其余消息的 sender 就是物理发送者，可检查静态 node_id 的地址绑定。
        if (message.type != .ack) {
            if (self.table.get(message.sender)) |known_sender| {
                if (!std.meta.eql(known_sender.address, from)) {
                    self.stats.address_mismatches += 1;
                    return;
                }
            }
        }

        // 先合并搭载的成员事件——任何消息都是 gossip 的载体。
        for (message.events()) |event| try self.applyEventFrom(now_ms, event, message.sender);

        switch (message.type) {
            .ping => try self.send(.ack, self.config.node_id, message.seq, 0, from),
            .ping_req => try self.handlePingReq(now_ms, from, message),
            .ack => try self.handleAck(now_ms, message),
            .sync => try self.handleSync(now_ms, from, message),
        }
    }

    fn acceptReplay(self: *Swim, sender: NodeId, tag: [codec.auth_tag_size]u8) bool {
        for (self.replay_cache) |entry| {
            if (entry) |cached| {
                if (cached.sender == sender and std.mem.eql(u8, &cached.tag, &tag)) return false;
            }
        }
        self.replay_cache[self.replay_next] = .{ .sender = sender, .tag = tag };
        self.replay_next = (self.replay_next + 1) % replay_cache_capacity;
        return true;
    }

    /// 代发探测：登记中转项，用自己的序号 ping target。
    fn handlePingReq(self: *Swim, now_ms: u64, from: net.Address, message: codec.Message) !void {
        const target = self.table.get(message.target) orelse return;
        self.seq_counter +%= 1;
        self.relays.register(now_ms, .{
            .requester_address = from,
            .target = message.target,
            .original_seq = message.seq,
            .relay_seq = self.seq_counter,
            .deadline = now_ms + self.config.params.probe_timeout_ms,
        });
        try self.send(.ping, self.config.node_id, self.seq_counter, 0, target.address);
    }

    fn handleAck(self: *Swim, now_ms: u64, message: codec.Message) !void {
        // 情形一：应答的是本节点在途的直接探测。
        if (self.probe) |probe| {
            if (probe.seq == message.seq and probe.target == message.sender) {
                self.probe = null;
                self.recoverHealth();
                return;
            }
        }
        // 情形二：应答的是本节点代发的探测，把 ack 转回原请求方。
        // 转发帧的 sender 保持为 target（ack 的逻辑发出者），请求方按 (seq, sender) 匹配。
        const relay = self.relays.take(now_ms, message.seq, message.sender) orelse return;
        try self.send(.ack, message.sender, relay.original_seq, 0, relay.requester_address);
    }

    /// Only events inside the authenticated message can establish an identity
    /// conflict. The UDP source address is useful for diagnostics only.
    fn noteIdentityConflict(self: *Swim, node_id: NodeId, expected: net.Address, observed: net.Address) bool {
        if (std.meta.eql(expected, observed)) return false;
        if (self.identity_conflict == null) {
            self.identity_conflict = .{
                .node_id = node_id,
                .expected_address = expected,
                .observed_address = observed,
            };
        }
        return true;
    }

    /// 把一条成员事件合并进本地视图。
    /// 比较规则：incarnation 高者胜；同 incarnation 时 left > dead > suspect > alive。
    /// 被接受的事件会重新进入传播队列（感染式扩散）。
    fn applyEvent(self: *Swim, now_ms: u64, event: codec.Event) !void {
        return self.applyEventFrom(now_ms, event, null);
    }

    fn applyEventFrom(self: *Swim, now_ms: u64, event: codec.Event, source: ?NodeId) !void {
        if (event.node_id == self.config.node_id) {
            if (self.noteIdentityConflict(event.node_id, self.config.address, event.address)) return;
            return self.handleSelfEvent(event);
        }
        if (event.node_id == membership.invalid_node_id) return;
        if (event.node_id >= self.config.max_nodes) return;

        const current = self.table.get(event.node_id);
        if (current) |member| {
            if (self.noteIdentityConflict(event.node_id, member.address, event.address)) return;
        }
        switch (changes.decide(current, event)) {
            .ignore => return,
            .confirm => {
                const witness = source orelse return;
                if (self.suspicions[event.node_id]) |*suspicion| {
                    suspicion.confirm(witness, now_ms, self.suspicionTimeout(), self.config.params.suspicion_confirmations);
                }
                return;
            },
            .accept => {},
        }

        const member: membership.Member = .{
            .node_id = event.node_id,
            .address = if (current) |c| c.address else event.address,
            .status = event.status,
            .incarnation = event.incarnation,
        };
        _ = try self.table.upsert(member);
        self.stats.events_accepted += 1;

        self.suspicions[event.node_id] = if (event.status == .suspect)
            Suspicion.start(now_ms, self.suspicionTimeout(), source orelse self.config.node_id)
        else
            null;

        try self.queueGossip(.{
            .node_id = member.node_id,
            .status = member.status,
            .incarnation = member.incarnation,
            .address = member.address,
        });
        self.notifyListener(member);
    }

    fn handleSelfEvent(self: *Swim, event: codec.Event) !void {
        if (self.has_left) return;
        if (event.status == .suspect or event.status == .dead or event.status == .left) self.penalizeHealth();
        switch (event.status) {
            .alive => {
                // 比自己 incarnation 还高的 alive 断言：说明存在 node_id 冲突的克隆节点。
                // 纯状态机无法终止进程，这里抬高自己的 incarnation 重申身份；
                // 运行器（后续步骤）应监控此计数并按设计文档 §4.2 fail-fast。
                if (event.incarnation > self.incarnation) {
                    self.incarnation = event.incarnation + 1;
                    try self.queueGossip(self.selfEvent(.alive));
                }
            },
            .suspect, .dead, .left => {
                if (event.incarnation >= self.incarnation) {
                    self.incarnation = event.incarnation + 1;
                    self.stats.refutations += 1;
                    try self.queueGossip(self.selfEvent(.alive));
                }
            },
        }
    }

    // ========================================================================
    // gossip 传播队列与发送
    // ========================================================================

    /// 事件入播队列。同一 node_id 只保留最新事件（旧事件的重传已无意义）。
    fn queueGossip(self: *Swim, event: codec.Event) !void {
        try self.gossip_queue.put(self.allocator, event, self.transmitLimit());
    }

    fn emit(self: *Swim, to: net.Address, packet: gossip.Packet) !void {
        const encoded = try packet.encode(to, self.config.secret);
        try self.outbox.append(self.allocator, encoded);
        self.stats.messages_sent += 1;
    }

    /// 编码并投递一帧消息到 outbox，同时搭载传播队列里的事件。
    /// sender 通常是本节点；转发 ack 时保持为 ack 的逻辑发出者。
    fn send(
        self: *Swim,
        message_type: codec.MessageType,
        sender: NodeId,
        seq: u32,
        target: NodeId,
        to: net.Address,
    ) !void {
        var events: [codec.max_events]codec.Event = undefined;
        try self.emit(to, .{
            .kind = message_type,
            .sender = sender,
            .seq = seq,
            .target = target,
            .events = self.gossip_queue.pick(events[0..self.config.params.max_piggyback]),
        });
    }

    fn sendBuddyNotification(self: *Swim, member: membership.Member) !void {
        var events = [_]codec.Event{.{
            .node_id = member.node_id,
            .status = .suspect,
            .incarnation = member.incarnation,
            .address = member.address,
        }};
        try self.emit(member.address, .{
            .kind = .ping,
            .sender = self.config.node_id,
            .seq = 0,
            .target = member.node_id,
            .events = &events,
        });
        self.stats.buddy_notifications += 1;
    }

    fn penalizeHealth(self: *Swim) void {
        if (self.health_multiplier < self.config.params.lhm_max_multiplier) {
            self.health_multiplier += 1;
            self.stats.health_penalties += 1;
        }
    }

    fn recoverHealth(self: *Swim) void {
        if (self.health_multiplier > 1) {
            self.health_multiplier -= 1;
            self.stats.health_recoveries += 1;
        }
    }

    // ========================================================================
    // anti-entropy：有界、分片的全量视图交换
    // ========================================================================

    fn driveAntiEntropy(self: *Swim, now_ms: u64) !void {
        if (self.config.params.sync_interval_ms == 0) return;
        if (self.sync) |session| {
            if (now_ms < session.deadline) return;
            self.sync = null;
        }
        if (now_ms < self.next_sync_at) return;
        const peer = anti_entropy.choosePeer(&self.table, self.rng.random()) orelse return;
        self.sync = .{ .peer = peer.node_id, .deadline = now_ms + self.scaledProtocolPeriod() };
        self.next_sync_at = now_ms + self.config.params.sync_interval_ms;
        self.stats.syncs_started += 1;
        try self.sendSyncRequest(peer.address, 1);
    }

    fn sendSyncRequest(self: *Swim, to: net.Address, cursor: NodeId) !void {
        var events = [_]codec.Event{self.currentSelfEvent()};
        self.seq_counter +%= 1;
        try self.emit(to, .{
            .kind = .sync,
            .sender = self.config.node_id,
            .seq = self.seq_counter,
            .target = cursor,
            .events = &events,
            .flags = codec.sync_request_flag,
        });
    }

    fn handleSync(self: *Swim, now_ms: u64, from: net.Address, message: codec.Message) !void {
        if ((message.flags & codec.sync_request_flag) != 0) {
            const page = anti_entropy.Page.read(&self.table, message.target, self.currentSelfEvent());
            try self.emit(from, .{
                .kind = .sync,
                .sender = self.config.node_id,
                .seq = message.seq,
                .target = page.next_id,
                .events = page.events[0..page.count],
                .flags = if (page.more) codec.sync_more_flag else 0,
            });
            return;
        }
        const session = if (self.sync) |*active| active else return;
        const more = (message.flags & codec.sync_more_flag) != 0;
        if (!session.accept(message.sender, message.target, more, now_ms +| self.scaledProtocolPeriod())) return;
        self.stats.sync_chunks_received += 1;
        if (more) {
            try self.sendSyncRequest(from, session.next_id);
        } else {
            self.sync = null;
        }
    }

    // ========================================================================
    // Lifeguard 派生量与工具
    // ========================================================================

    fn scaledProbeTimeout(self: *const Swim) u64 {
        return self.config.params.probe_timeout_ms * @as(u64, self.health_multiplier);
    }

    fn scaledProtocolPeriod(self: *const Swim) u64 {
        return self.config.params.protocol_period_ms * @as(u64, self.health_multiplier);
    }

    /// 事件最大搭载次数 = retransmit_mult × ⌈log2(N+1)⌉（N 含自身，感染式扩散的覆盖保证）。
    fn transmitLimit(self: *const Swim) u32 {
        return self.config.params.retransmit_mult * self.logScale();
    }

    /// suspicion 超时 = suspicion_mult × ⌈log2(N+1)⌉ × 协议周期，
    /// 给被怀疑节点留出「听到怀疑 + 反驳传播回来」的时间窗口。
    pub fn suspicionTimeout(self: *const Swim) u64 {
        return @as(u64, self.config.params.suspicion_mult) * self.logScale() * self.config.params.protocol_period_ms * @as(u64, self.health_multiplier);
    }

    fn logScale(self: *const Swim) u32 {
        const n: u32 = @as(u32, self.table.active_count) + 1;
        return @max(1, std.math.log2_int_ceil(u32, n));
    }

    fn currentSelfEvent(self: *const Swim) codec.Event {
        return self.selfEvent(if (self.has_left) .left else .alive);
    }

    fn selfEvent(self: *const Swim, status: membership.NodeStatus) codec.Event {
        return .{
            .node_id = self.config.node_id,
            .status = status,
            .incarnation = self.incarnation,
            .address = self.config.address,
        };
    }

    fn notifyListener(self: *Swim, member: membership.Member) void {
        if (self.listener) |listener| listener.onUpdate(member);
    }
};
