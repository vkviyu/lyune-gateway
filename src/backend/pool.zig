//! 每个 Worker 共享一组出站 QUIC 客户端、一张回调索引和一个接收池。
//! 出站端点配置完全相同的连接共用 AsyncClient，目标地址与副本代次由各路由管理。
//! 副本归具体路由所有，后端推送的 realm 始终来自该路由。
const std = @import("std");
const xev = @import("xev");

const foundation = @import("../foundation/mod.zig");
const quic = @import("../quic/mod.zig");
const QUICConnection = quic.connection.Connection;
const reactor = @import("../reactor/mod.zig");
const AsyncClient = reactor.client.AsyncClient;

const SlotArena = @import("receive.zig").SlotArena;

/// 池的容量配置。
pub const Config = struct {
    /// 本 Worker 允许的后端连接总数上限。
    ///
    /// 它同时是 cnx 索引的容量。超限时建连明确失败，而不是让索引退化成线性扫描。
    max_conns: usize = 512,
    /// 共享接收池的槽位总数。
    ///
    /// 默认 4096 × 2 KiB = **8 MiB，整个 Worker 一共**。对比早先的"每条连接 2 MiB"，
    /// 600 条连接是 1.2 GiB → 8 MiB。
    recv_slots: usize = 4096,
    /// 单条连接最多能占用的槽位数。
    ///
    /// 没有它，一个卡住不取的后端会把共享池吃干，把所有其他后端的响应一起拖死
    /// ——这正是"共享定容池"必须配一条公平上限的地方（见 protocol_design §12.4）。
    max_slots_per_conn: usize = 256,
};

pub const Error = error{
    /// 后端连接数超过 `max_conns`。
    TooManyConnections,
    OutOfMemory,
};

/// 依靠稳定的上下文指针转发连接、流数据、流控制和关闭事件。
pub const ConnHooks = struct {
    on_connected: *const fn (ctx: *anyopaque, conn: *QUICConnection) void,
    on_stream_data: *const fn (ctx: *anyopaque, conn: *QUICConnection, stream_id: u64, data: []const u8, is_fin: bool) void,
    on_stream_control: *const fn (ctx: *anyopaque, conn: *QUICConnection, stream_id: u64, event: quic.c.CallbackEvent) void,
    on_close: *const fn (ctx: *anyopaque, conn: *QUICConnection, event: quic.c.CallbackEvent) void,
};

/// cnx 指针 → 注册方的定容开放寻址索引。
///
/// 共享客户端只有一个 `user_context`，而回调只带 cnx，所以必须有这张表。
/// 线性扫描不行：几百条连接下它会落在每一次收包的热路径上。
///
/// 空槽用 `cnx == null` 标记。删除用回移法，不留墓碑——墓碑会让长期运行的进程
/// （连接反复建立/关闭）的探测链无限增长。
const CnxIndex = struct {
    const Entry = struct {
        key: usize = 0,
        ctx: ?*anyopaque = null,
        hooks: ?*const ConnHooks = null,

        pub fn hash(self: Entry) u64 {
            return self.key;
        }

        pub fn matches(self: Entry, other: Entry) bool {
            return self.key == other.key;
        }
    };

    table: foundation.FixedIndex(Entry),

    fn init(allocator: std.mem.Allocator, capacity: usize) !CnxIndex {
        return .{ .table = try foundation.FixedIndex(Entry).init(allocator, capacity) };
    }

    fn deinit(self: *CnxIndex, allocator: std.mem.Allocator) void {
        self.table.deinit(allocator);
    }

    fn find(self: *CnxIndex, cnx: quic.c.QuicCnx) ?*Entry {
        return self.table.get(.{ .key = @intFromPtr(cnx) });
    }

    fn put(self: *CnxIndex, cnx: quic.c.QuicCnx, ctx: *anyopaque, hooks: *const ConnHooks) void {
        self.table.put(.{ .key = @intFromPtr(cnx), .ctx = ctx, .hooks = hooks });
    }

    fn remove(self: *CnxIndex, cnx: quic.c.QuicCnx) bool {
        return self.table.remove(.{ .key = @intFromPtr(cnx) }) != null;
    }
};

pub const BackendPool = struct {
    allocator: std.mem.Allocator,
    event_loop: *xev.Loop,
    config: Config,

    clients: std.ArrayList(*ClientGroup) = .empty,

    index: CnxIndex,
    receive: SlotArena,

    /// 已注册的连接数，用来兑现 `max_conns`。
    live: usize,
    /// 下一个连接 id。
    ///
    /// 只需在**本 Worker 内**唯一：回程映射（`inflight`）是每 Worker 一份的。
    /// 早先它是一个进程级 atomic u16，硬上限 65536 条，而乘数是
    /// realm × 路由 × 副本 × Worker——500 租户规模下会真的耗尽，且是运行期硬失败。
    next_conn_id: u16,

    /// 等待 Worker 消费的 transport 失败通知数。
    ///
    /// 失败不占接收槽位；若不把它并入 idle 判据，池恰好没有数据时 Worker 会走
    /// 快速路径跳过 transport 遍历，失败通知以及对应的在途请求就会悬挂到超时。
    pending_failures: usize,
    recv_rejected_streams: u64 = 0,
    recv_terminal_overflows: u64 = 0,

    /// Reuse the exact configuration passed to AsyncClient. A second list of
    /// identity fields can silently omit a new credential or transport option.
    const ClientGroup = struct { config: quic.Config, client: AsyncClient };

    pub fn init(allocator: std.mem.Allocator, event_loop: *xev.Loop, config: Config) !BackendPool {
        var index = try CnxIndex.init(allocator, @max(config.max_conns, 1));
        errdefer index.deinit(allocator);
        var arena = try SlotArena.init(allocator, config.recv_slots, config.max_slots_per_conn);
        errdefer arena.deinit(allocator);

        return .{
            .allocator = allocator,
            .event_loop = event_loop,
            .config = config,
            .index = index,
            .receive = arena,
            .live = 0,
            .next_conn_id = 0,
            .pending_failures = 0,
        };
    }

    /// 释放池。
    ///
    /// 调用方必须先销毁所有后端连接（它们会 `unregister` 并把槽位还回来）。
    /// 池不主动关连接：连接的所有权不在这里（见文件头）。
    pub fn deinit(self: *BackendPool) void {
        for (self.clients.items) |group| {
            group.client.deinit();
            self.allocator.destroy(group);
        }
        self.clients.deinit(self.allocator);
        self.index.deinit(self.allocator);
        self.receive.deinit(self.allocator);
    }

    /// 回调和 xev completion 会保存客户端地址，单独分配以允许列表扩容。
    pub fn acquireClient(self: *BackendPool, config: quic.Config) !*AsyncClient {
        for (self.clients.items) |group| {
            if (foundation.config.eql(group.config, config)) return &group.client;
        }
        try self.clients.ensureUnusedCapacity(self.allocator, 1);
        const group = try self.allocator.create(ClientGroup);
        errdefer self.allocator.destroy(group);
        group.* = .{ .config = config, .client = try AsyncClient.init(self.allocator, config, self.event_loop) };
        const client = &group.client;
        self.clients.appendAssumeCapacity(group);
        client.start(.{
            .context = self,
            .on_ready = dispatchConnected,
            .on_stream_data = dispatchStreamData,
            .on_stream_control = dispatchStreamControl,
            .on_close = dispatchClose,
        });
        return client;
    }

    /// 分配一个 Worker 内唯一的连接 id。
    pub fn allocConnId(self: *BackendPool) Error!u16 {
        if (self.next_conn_id == std.math.maxInt(u16)) return Error.TooManyConnections;
        const id = self.next_conn_id;
        self.next_conn_id += 1;
        return id;
    }

    /// 把一条已建立的 QUIC 连接登记到索引上。
    pub fn register(self: *BackendPool, cnx: quic.c.QuicCnx, ctx: *anyopaque, hooks: *const ConnHooks) Error!void {
        if (self.index.find(cnx) == null) {
            if (self.live >= self.config.max_conns) return Error.TooManyConnections;
            self.live += 1;
        }
        self.index.put(cnx, ctx, hooks);
    }

    pub fn unregister(self: *BackendPool, cnx: quic.c.QuicCnx) void {
        if (self.index.remove(cnx)) self.live -= 1;
    }

    /// 登记/消费一条连接失败通知。DirectTransport 会逐连接保留故障域，因此这里
    /// 按连接通知计数；只要还有一项未消费，Worker 的空闲快速路径就不能跳过轮询。
    pub fn signalFailure(self: *BackendPool) void {
        self.pending_failures += 1;
    }

    pub fn acknowledgeFailure(self: *BackendPool) void {
        std.debug.assert(self.pending_failures > 0);
        self.pending_failures -= 1;
    }

    /// 过载时可能只剩无载荷的单流通知，也必须让 Worker 轮询到它。
    pub fn idle(self: *const BackendPool) bool {
        return self.receive.used() == 0 and self.receive.control_used == 0 and self.pending_failures == 0;
    }

    pub const Stats = struct {
        connections: usize,
        recv_slots_used: usize,
        recv_slots_capacity: usize,
        pending_failures: usize,
        recv_control_used: usize = 0,
        recv_rejected_streams: u64 = 0,
        recv_terminal_overflows: u64 = 0,
    };

    /// Worker 线程上的低频诊断快照；所有字段都是同线程维护的精确计数。
    pub fn stats(self: *const BackendPool) Stats {
        return .{
            .connections = self.live,
            .recv_slots_used = self.receive.used(),
            .recv_slots_capacity = self.receive.capacity(),
            .pending_failures = self.pending_failures,
            .recv_control_used = self.receive.control_used,
            .recv_rejected_streams = self.recv_rejected_streams,
            .recv_terminal_overflows = self.recv_terminal_overflows,
        };
    }

    // ------------------------------------------------------------------------
    // 共享客户端的回调 → 按 cnx 转交给注册方
    //
    // 查不到注册方就丢弃：连接可能刚刚被销毁而 picoquic 还在派发它的尾部事件。
    // ------------------------------------------------------------------------

    fn dispatchConnected(ctx: ?*anyopaque, conn: *QUICConnection) void {
        const self = castSelf(ctx);
        const entry = self.index.find(conn.inner) orelse return;
        entry.hooks.?.on_connected(entry.ctx.?, conn);
    }

    fn dispatchStreamData(ctx: ?*anyopaque, conn: *QUICConnection, stream_id: u64, data: []const u8, is_fin: bool) void {
        const self = castSelf(ctx);
        const entry = self.index.find(conn.inner) orelse return;
        entry.hooks.?.on_stream_data(entry.ctx.?, conn, stream_id, data, is_fin);
    }

    fn dispatchStreamControl(ctx: ?*anyopaque, conn: *QUICConnection, stream_id: u64, event: quic.c.CallbackEvent) void {
        const self = castSelf(ctx);
        const entry = self.index.find(conn.inner) orelse return;
        entry.hooks.?.on_stream_control(entry.ctx.?, conn, stream_id, event);
    }

    fn dispatchClose(ctx: ?*anyopaque, conn: *QUICConnection, event: quic.c.CallbackEvent) void {
        const self = castSelf(ctx);
        const entry = self.index.find(conn.inner) orelse return;
        // 先转交再摘链：注册方在回调里还要读自己的状态。
        entry.hooks.?.on_close(entry.ctx.?, conn, event);
        self.unregister(conn.inner);
    }

    inline fn castSelf(ctx: ?*anyopaque) *BackendPool {
        return @ptrCast(@alignCast(ctx.?));
    }
};

// ============================================================================
// 测试
// ============================================================================

test "pool shares equal settings across arenas and isolates identity and transport limits" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var pool = try BackendPool.init(t.allocator, &loop, .{ .max_conns = 4, .recv_slots = 4 });
    defer pool.deinit();

    const original: quic.Config = .{
        .bind_address = .{ 127, 0, 0, 1 },
        .root_cert_file = "server.crt",
        .cert_file = "server.crt",
        .key_file = "server.key",
    };
    const first = try pool.acquireClient(original);
    var copy = original;
    copy.alpn = try arena.allocator().dupeSentinel(u8, original.alpn, 0);
    copy.cert_file = try arena.allocator().dupeSentinel(u8, original.cert_file.?, 0);
    try t.expectEqual(first, try pool.acquireClient(copy));

    var anonymous = copy;
    anonymous.cert_file = null;
    anonymous.key_file = null;
    try t.expect(first != try pool.acquireClient(anonymous));

    var limited = copy;
    limited.initial_max_streams_bidi = 16;
    try t.expect(first != try pool.acquireClient(limited));
    try t.expectEqual(@as(usize, 3), pool.clients.items.len);
    try t.expectEqual(first, try pool.acquireClient(original));
}

test "the cnx index survives insert, lookup and removal" {
    var index = try CnxIndex.init(std.testing.allocator, 8);
    defer index.deinit(std.testing.allocator);

    const hooks = ConnHooks{
        .on_connected = struct {
            fn f(_: *anyopaque, _: *QUICConnection) void {}
        }.f,
        .on_stream_data = struct {
            fn f(_: *anyopaque, _: *QUICConnection, _: u64, _: []const u8, _: bool) void {}
        }.f,
        .on_stream_control = struct {
            fn f(_: *anyopaque, _: *QUICConnection, _: u64, _: quic.c.CallbackEvent) void {}
        }.f,
        .on_close = struct {
            fn f(_: *anyopaque, _: *QUICConnection, _: quic.c.CallbackEvent) void {}
        }.f,
    };

    var owners: [8]usize = @splat(0);
    var handles: [8]quic.c.QuicCnx = undefined;
    for (&handles, 0..) |*handle, i| {
        handle.* = @ptrFromInt(0x1000 + i * 0x40);
        index.put(handle.*, &owners[i], &hooks);
    }
    for (handles, 0..) |handle, i| {
        try std.testing.expectEqual(@as(*anyopaque, &owners[i]), index.find(handle).?.ctx.?);
    }

    // 摘掉中间一个之后，其余的仍然都能查到——回移法不能打断别人的探测链。
    try std.testing.expect(index.remove(handles[3]));
    try std.testing.expect(!index.remove(handles[3]));
    try std.testing.expect(index.find(handles[3]) == null);
    for (handles, 0..) |handle, i| {
        if (i == 3) continue;
        try std.testing.expectEqual(@as(*anyopaque, &owners[i]), index.find(handle).?.ctx.?);
    }
}
