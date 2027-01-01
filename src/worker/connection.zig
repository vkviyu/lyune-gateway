//! Worker-local session slots and their indexes. Connections own their stream
//! state. GroupIndex owns membership edges and the matching quota.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const RealmId = foundation.realm.RealmId;
const client_session = @import("../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const TransportSession = client_session.TransportSession;
const CallbackIndex = @import("index.zig").CallbackIndex;
const GroupIndex = @import("groups.zig").GroupIndex;

const context = @import("context.zig");
pub const ConnectionContext = context.ConnectionContext;
pub const ConnToken = context.ConnToken;
pub const BackendStream = context.BackendStream;
pub const InboundExchange = context.InboundExchange;
pub const StreamHistory = context.StreamHistory;
pub const max_groups_per_connection = @import("groups.zig").max_groups_per_connection;

/// 业务层连接管理器
///
/// 客户端和 Peer 在同一块定容数组中各有一条空闲链。前段供客户端使用，
/// 上限等于 conn_quota.capacity。后段只用于集群监听器，共享回调索引，
/// 不参与客户端身份签发、配额统计和维护扫描。
pub const ConnectionManager = struct {
    allocator: std.mem.Allocator,
    /// 本节点编号；只用于签发/校验 ConnToken。
    node_id: u16,
    /// 本 Worker 编号；只用于签发/校验 ConnToken。
    worker_id: u8,
    /// 本 Worker 的随机基值。进程重启后相同槽位和代次也会生成不同 token。
    incarnation: u64,
    slots: []Slot,
    callback_index: CallbackIndex,
    /// (realm, dest_id) -> 槽位链表头。空表示当前没有任何连接被绑定过标识。
    dest_index: DestIndex,
    /// 组播组成员索引（多对多，见 GroupIndex）。
    groups: GroupIndex,
    /// 会话槽位池的按 realm 公平上限（见 foundation/quota.zig）。
    ///
    /// 水位线以下不管，以上只拒超额的那个 realm。少了它，一个吵闹的接入方能把
    /// `max_connections` 吃干，其他所有接入方一起连不上。
    conn_quota: foundation.quota.Quota,
    /// 各段独立归还槽位。任一段满载都不挤占另一段。
    free_head: ?u32,
    peer_free_head: ?u32,
    live: usize,

    const DestIndex = @import("index.zig").ChainIndex(Slot, .next_by_dest);
    const Slot = struct {
        ctx: ConnectionContext,
        /// 空闲链表的下一个槽位；仅在 in_use 为 false 时有意义。
        next_free: ?u32,
        /// 同一个 dest_id 链上的下一个槽位；仅在 in_use 且 ctx.dest_id != 0 时有意义。
        ///
        /// 与 next_free 分开存而不复用同一个字段：两者的有效期互斥，但复用会让
        /// "槽位在哪条链上"变成需要额外推理的事，而这里省下的 8 字节没有意义。
        next_by_dest: ?u32,
        /// 本连接的组播成员边链表头；null 表示它不在任何组里。
        group_head: ?u32,
        /// 本槽位被占用过多少次；每次 add 自增，构成 ConnToken 的防 ABA 位段。
        ///
        /// 没有它，一个过期 token 会在槽位被复用后精确命中无关的新连接——表现是
        /// "踢错了人"，而且只在高连接更替率下偶发。
        generation: u64,
        in_use: bool,
    };

    pub const Error = error{
        /// 池已满。上限由配置决定，超限必须明确拒绝而不是继续增长。
        TooManyConnections,
        InvalidCallbackKey,
        /// 池还没满，但这个 realm 已经超过它在争用时的公平份额。
        ///
        /// 与 `TooManyConnections` 分成两个错误码，是为了让运维一眼看出
        /// "整机满了"和"你这家接入方超额了"——两者的处置完全不同：前者要扩容，
        /// 后者要么调权重要么让该接入方自己收敛。合成一个就只能靠猜。
        RealmQuotaExceeded,
    } || GroupIndex.Error;

    // 注意：在 Thread-per-Core 架构中，ConnectionManager 是线程局部的，
    // 只会被当前 EventLoop 所在的线程访问，因此不需要互斥锁。
    // 如果需要跨线程访问（如 Admin API），应通过消息传递机制。

    /// `node_id` / `worker_id` 只用于签发与校验 ConnToken：token 自带位置，
    /// 而位置只有本管理器知道，交给调用方拼就会拼错。
    pub fn init(allocator: std.mem.Allocator, max_connections: usize, peer_capacity: u16, node_id: u16, worker_id: u8) !ConnectionManager {
        // 只有客户端槽号进入 u24 ConnToken。Peer 仅持有本地 u32 SessionHandle。
        if (max_connections > foundation.config.max_session_slots) return error.TooManyConnections;
        const effective = @max(max_connections, 1);
        const slots = try allocator.alloc(Slot, effective + peer_capacity);
        errdefer allocator.free(slots);

        // 逆序串联空闲链表，让最先分配的槽位下标最小，日志与调试更直观。
        for (slots, 0..) |*slot, i| {
            slot.* = .{
                .ctx = undefined,
                .next_free = if (i + 1 == effective or i + 1 == slots.len) null else @intCast(i + 1),
                .next_by_dest = null,
                .group_head = null,
                .generation = 0,
                .in_use = false,
            };
        }

        var callback_index = try CallbackIndex.init(allocator, slots.len);
        errdefer callback_index.deinit(allocator);

        var dest_index = try DestIndex.init(allocator, effective);
        errdefer dest_index.deinit(allocator);

        var groups = try GroupIndex.init(allocator, effective);
        errdefer groups.deinit(allocator);

        // 水位线取全局默认：池用量到七成才开始讲公平。理由见 foundation/quota.zig ——
        // 空闲机器上的突发不该被拒。
        var conn_quota = try foundation.quota.Quota.init(allocator, effective, foundation.quota.default_watermark_percent);
        errdefer conn_quota.deinit(allocator);

        var incarnation_bytes: [8]u8 = undefined;
        std.Io.Threaded.global_single_threaded.io().random(&incarnation_bytes);
        var incarnation = std.mem.readInt(u64, &incarnation_bytes, .big);
        if (incarnation == 0) incarnation = 1;

        return .{
            .allocator = allocator,
            .node_id = node_id,
            .worker_id = worker_id,
            .incarnation = incarnation,
            .slots = slots,
            .callback_index = callback_index,
            .dest_index = dest_index,
            .groups = groups,
            .conn_quota = conn_quota,
            .free_head = 0,
            .peer_free_head = if (peer_capacity == 0) null else @intCast(effective),
            .live = 0,
        };
    }

    pub fn deinit(self: *ConnectionManager) void {
        for (self.slots) |*slot| {
            if (slot.in_use) slot.ctx.deinit();
        }
        self.allocator.free(self.slots);
        self.callback_index.deinit(self.allocator);
        self.dest_index.deinit(self.allocator);
        self.groups.deinit(self.allocator);
        self.conn_quota.deinit(self.allocator);
    }

    /// 注册任意客户端传输。只有 ConnectionManager 可以签发 SessionHandle；传输实现
    /// 不得自己拼 slot/generation，否则旧回程会在槽位复用后命中新会话。
    pub fn addSession(
        self: *ConnectionManager,
        transport: TransportSession,
        realm: RealmId,
    ) !*ConnectionContext {
        return self.register(transport, realm);
    }

    /// 只有通过集群监听器认证的对等节点能进入这里。其 realm 来自逐帧的 realmHint。
    pub fn addPeerNode(self: *ConnectionManager, transport: TransportSession) !*ConnectionContext {
        return self.register(transport, null);
    }

    fn register(self: *ConnectionManager, transport: TransportSession, client_realm: ?RealmId) Error!*ConnectionContext {
        const head = if (client_realm != null) &self.free_head else &self.peer_free_head;
        const slot_index = head.* orelse return Error.TooManyConnections;
        if (transport.callbackKey()) |key| {
            // Zero is reserved by FixedIndex. Never steal another live session's callbacks.
            if (key == 0 or self.callback_index.get(.{ .key = key }) != null) return Error.InvalidCallbackKey;
        }
        // 池还有位置，但这个 realm 可能已经超过它在争用时的公平份额。
        // 两个判据分开报错，运维才能区分"整机满了"和"你超额了"。
        if (client_realm) |realm| {
            if (!self.conn_quota.allows(realm)) return Error.RealmQuotaExceeded;
            self.conn_quota.acquire(realm);
        }
        const slot = &self.slots[slot_index];

        head.* = slot.next_free;
        slot.next_free = null;
        slot.next_by_dest = null;
        slot.group_head = null;
        // 在占用时自增而不是在归还时：这样"当前占用者"的代次一定与上一任不同，
        // 上一任的 token 立刻失配，不依赖归还路径是否被走到。
        slot.generation += 1;
        slot.in_use = true;
        const handle = SessionHandle{ .slot = slot_index, .generation = slot.generation };
        slot.ctx = ConnectionContext.init(self.allocator, handle, transport, client_realm orelse foundation.realm.default_realm);
        slot.ctx.peer_node = client_realm == null;

        // Raw QUIC 只有在接入槽位成功后才发布 callback 索引；失败路径不会留下一个
        // 指向空闲槽位的裸指针。WSS 没有这层索引，它的 listener 直接持 SessionHandle。
        if (slot.ctx.transport.callbackKey()) |key| self.callback_index.put(.{ .key = key, .slot = slot_index });

        self.live += 1;
        return &slot.ctx;
    }

    /// Raw QUIC 与 WSS 的关闭都按带代次的句柄回收。
    pub fn removeSession(self: *ConnectionManager, handle: SessionHandle) void {
        const ctx = self.getByHandle(handle) orelse return;
        if (ctx.transport.callbackKey()) |key| _ = self.callback_index.remove(.{ .key = key });
        self.releaseSlot(handle.slot);
    }

    fn releaseSlot(self: *ConnectionManager, slot_index: u32) void {
        const slot = &self.slots[slot_index];
        // 必须先摘掉 dest 链与组播成员边，再销毁 ctx：摘链要读 ctx.dest_id / ctx.realm，
        // 而且残留的链节点会让下行扇出路径遍历到一个已经归还的槽位。
        self.unbindDest(slot_index);
        self.groups.leaveAll(&slot.group_head);
        // 计数在归还槽位的同一个函数里递减，绝不放在调用点：漏掉一条归还路径的后果
        // 是这个 realm 的配额被永久蚕食，症状是"这家接入方过几天就连不上了"。
        const client = slot_index < self.conn_quota.capacity;
        if (client) self.conn_quota.release(slot.ctx.realm);
        slot.ctx.deinit();
        slot.in_use = false;
        self.live -= 1;
        // Never reuse a full-width handle, even if the counter is exhausted.
        if (slot.generation == std.math.maxInt(u64)) return;
        const head = if (client) &self.free_head else &self.peer_free_head;
        slot.next_free = head.*;
        head.* = slot_index;
    }

    // ========================================================================
    // ConnToken
    // ========================================================================

    pub fn tokenFor(self: *ConnectionManager, handle: SessionHandle) ?ConnToken {
        if (handle.slot >= self.conn_quota.capacity) return null;
        _ = self.getByHandle(handle) orelse return null;
        return self.encodeToken(handle);
    }

    /// The low 16 bits stay in the existing wire field. Mix the remaining
    /// bits into this slot's incarnation, without invalidating its siblings.
    fn encodeToken(self: *const ConnectionManager, handle: SessionHandle) ConnToken {
        return .{
            .node_id = self.node_id,
            .worker_id = self.worker_id,
            .slot = @intCast(handle.slot),
            .generation = @truncate(handle.generation),
            .incarnation = self.incarnation ^ (handle.generation >> 16),
        };
    }

    /// 按 ConnToken 找回连接上下文；任一位段不符就返回 null。
    ///
    /// 四道校验缺一不可，每一道对应一种真实的失配：
    /// - node/worker 不是本 Worker：这条 token 指向别处，调用方该转投而不是本地找
    /// - slot 越界：伪造或跨配置（改小了 max_connections）的 token
    /// - 槽位空闲：连接已经关了
    /// - generation 不符：槽位已被新连接复用，旧 token 不能命中新占用者
    ///
    /// 注意它**不校验 realm**：realm 属于授权判断，由调用方按"发起方所属 realm"
    /// 单独比对（见 worker/egress.zig 的 kick 执行）。放在这里会让"定位"与"授权"
    /// 混成一个函数，而两者失败时的处置不同。
    pub fn byToken(self: *ConnectionManager, token: ConnToken) ?*ConnectionContext {
        if (token.slot >= self.conn_quota.capacity) return null;
        const slot = &self.slots[token.slot];
        if (!slot.in_use or self.encodeToken(slot.ctx.session_handle).encode() != token.encode()) return null;
        return &slot.ctx;
    }

    // ========================================================================
    // dest_id 索引
    // ========================================================================

    /// 把 `dest_id` 绑定到这条连接，之后 `.peer` 投递才能找到它。
    ///
    /// 只应由认证成功路径调用，且 `dest_id` 必须来自认证服务下发的
    /// `auth_success` 前缀——采信客户端声明的值等于允许任何人冒领别人的消息。
    ///
    /// realm 不是参数：它取自这条连接自己的上下文。让调用方传 realm 就等于给了
    /// 它一个"把标识绑进别的 realm"的机会，而那正是要防的事。
    ///
    /// `dest_id = 0` 表示不可寻址：解绑原有标识后直接返回。重复认证时会先解绑
    /// 旧标识，因此重新认证换 id 是安全的。
    pub fn bindDest(self: *ConnectionManager, handle: SessionHandle, dest_id: u64) void {
        if (handle.slot >= self.conn_quota.capacity) return;
        const slot_index = self.slotFor(handle) orelse return;
        const slot = &self.slots[slot_index];
        if (slot.ctx.dest_id == dest_id) return;

        const realm = slot.ctx.realm;
        self.unbindDest(slot_index);
        slot.ctx.dest_id = dest_id;
        if (dest_id == 0) return;

        self.dest_index.prepend(realm, dest_id, self.slots, slot_index);
    }

    /// 把槽位从它所在的 dest 链上摘掉，并清空 ctx.dest_id。
    ///
    /// 单链表 + 遍历找前驱：链长等于"同一标识下的在线连接数"，也就是一个账号的
    /// 在线设备数（个位数量级），因此不值得为 O(1) 删除多存一份 prev 指针。
    fn unbindDest(self: *ConnectionManager, slot_index: u32) void {
        const slot = &self.slots[slot_index];
        const dest_id = slot.ctx.dest_id;
        if (dest_id == 0) return;
        const realm = slot.ctx.realm;

        slot.ctx.dest_id = 0;
        self.dest_index.unlink(realm, dest_id, self.slots, slot_index);
    }

    /// 遍历某个 realm 里绑定在某个 `dest_id` 上的所有活连接。
    ///
    /// **迭代期间不得增删连接**：链表节点就是槽位本身，摘链或归还槽位会让游标
    /// 指向已失效的位置。扇出路径只做 `streamWrite`（picoquic 的关闭是异步的，
    /// 槽位要等关闭回调才归还），因此满足这个约定。
    pub fn destConnections(self: *ConnectionManager, realm: RealmId, dest_id: u64) Connections {
        return .{ .manager = self, .index = .dest, .cursor = self.dest_index.first(realm, dest_id) };
    }

    pub fn groupConnections(self: *ConnectionManager, realm: RealmId, group_id: u64) Connections {
        return .{ .manager = self, .index = .group, .cursor = self.groups.first(realm, group_id) };
    }

    pub const Connections = struct {
        manager: *ConnectionManager,
        index: enum { dest, group },
        cursor: ?u32,

        pub fn next(self: *Connections) ?*ConnectionContext {
            const slot = switch (self.index) {
                .dest => blk: {
                    const current = self.cursor orelse return null;
                    self.cursor = self.manager.slots[current].next_by_dest;
                    break :blk current;
                },
                .group => self.manager.groups.nextSlot(&self.cursor) orelse return null,
            };
            return &self.manager.slots[slot].ctx;
        }

        /// 准入失效立即停止投递。解绑仍交给维护扫描，避免边遍历边修改索引。
        pub fn nextRecipient(self: *Connections, now: u64) ?*ConnectionContext {
            while (self.next()) |ctx| if (ctx.canUseBindings(now)) return ctx;
            return null;
        }

        pub fn count(self: Connections) usize {
            var it = self;
            var n: usize = 0;
            while (it.next()) |_| n += 1;
            return n;
        }
    };

    /// Charge every slot, including holes. Slicing up front bounds work even in
    /// a sparse pool and wraps immediately when the batch ends on the last slot.
    pub fn clientBatch(self: *ConnectionManager, cursor: *usize, budget: usize) ClientBatch {
        const end = @min(cursor.* +| budget, self.conn_quota.capacity);
        const slots = self.slots[cursor.*..end];
        cursor.* = if (end == self.conn_quota.capacity) 0 else end;
        return .{ .slots = slots };
    }

    pub const ClientBatch = struct {
        slots: []Slot,

        pub fn next(self: *ClientBatch) ?*ConnectionContext {
            while (self.slots.len > 0) {
                const slot = &self.slots[0];
                self.slots = self.slots[1..];
                if (slot.in_use) return &slot.ctx;
            }
            return null;
        }
    };

    // ========================================================================
    // 组播组成员
    // ========================================================================

    /// 把一条连接加入某个组播组。
    ///
    /// **只应由后端 → 网关的控制交换调用**（设计文档 §7.2）。成员关系的权威在后端：
    /// 谁能进哪个文档、哪局游戏，是业务判断，网关没有任何判据。网关只持有"组 -> 连接"
    /// 这份投递索引，不持有"谁有权进组"这份业务状态。
    ///
    /// realm 不是参数，取自连接自己的上下文——理由同 `bindDest`：让调用方传 realm
    /// 就等于给了它一个"把连接加进别的 realm 的组"的机会。
    ///
    /// 重复加入是幂等的（不会挂两条边），因此后端重发 join 是安全的。
    pub fn joinGroup(self: *ConnectionManager, handle: SessionHandle, group_id: u64) Error!void {
        if (handle.slot >= self.conn_quota.capacity) return;
        const slot_index = self.slotFor(handle) orelse return;
        const slot = &self.slots[slot_index];
        try self.groups.join(&slot.group_head, slot_index, slot.ctx.realm, group_id);
    }

    pub fn isGroupMember(self: *ConnectionManager, handle: SessionHandle, group_id: u64) bool {
        const index = self.slotFor(handle) orelse return false;
        return self.groups.contains(self.slots[index].group_head, group_id);
    }

    pub fn leaveGroup(self: *ConnectionManager, handle: SessionHandle, group_id: u64) void {
        const index = self.slotFor(handle) orelse return;
        const slot = &self.slots[index];
        if (self.groups.leave(&slot.group_head, group_id)) slot.ctx.clearGroupChannels(group_id);
    }

    /// Group membership and channel grants belong to an admission. A transport
    /// can survive expiration and later authenticate as a different identity.
    pub fn clearMemberships(self: *ConnectionManager, handle: SessionHandle) void {
        const index = self.slotFor(handle) orelse return;
        const slot = &self.slots[index];
        self.groups.leaveAll(&slot.group_head);
        slot.ctx.clearChannels();
    }

    /// 当前活跃连接数；drain 期间用它判断存量是否已收敛。
    pub fn count(self: *const ConnectionManager) usize {
        return self.live;
    }

    pub fn clientCount(self: *const ConnectionManager) usize {
        return self.conn_quota.total;
    }

    pub const Stats = struct {
        connections: usize,
        peers: usize,
        exchanges: usize,
        frame_spills: usize,
    };

    /// 低频诊断快照。槽位池定容，遍历成本与 max_connections 成正比；只供周期性
    /// metrics 日志使用，不能放到逐包或逐帧热路径。
    pub fn stats(self: *const ConnectionManager) Stats {
        var exchanges: usize = 0;
        var frame_spills: usize = 0;
        for (self.slots) |*slot| {
            if (!slot.in_use) continue;
            exchanges += slot.ctx.inbound_exchanges.count();
            frame_spills += slot.ctx.spills.count();
        }
        return .{ .connections = self.live, .peers = self.live - self.clientCount(), .exchanges = exchanges, .frame_spills = frame_spills };
    }

    /// A binding with an opaque callback key translates it to a generation-checked
    /// handle at the boundary. All subsequent operations use that handle.
    pub fn handleForCallback(self: *const ConnectionManager, key: usize) ?SessionHandle {
        const index = (self.callback_index.get(.{ .key = key }) orelse return null).slot;
        const slot = &self.slots[index];
        return if (slot.in_use) slot.ctx.session_handle else null;
    }

    /// 通过传输无关、带代次的身份取会话；旧 inflight 在槽位复用后必定失配。
    pub fn getByHandle(self: *ConnectionManager, handle: SessionHandle) ?*ConnectionContext {
        const slot_index = self.slotFor(handle) orelse return null;
        return &self.slots[slot_index].ctx;
    }

    fn slotFor(self: *ConnectionManager, handle: SessionHandle) ?u32 {
        if (handle.slot >= self.slots.len) return null;
        const slot = &self.slots[handle.slot];
        if (!slot.in_use or slot.generation != handle.generation) return null;
        return handle.slot;
    }
};
