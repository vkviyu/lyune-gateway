//! Each worker tracks service responses and delegated authentication separately.
//! An exchange is complete only after both directions finish. Session close,
//! timeout and backend failure all use one reverse sweep of the live entries.
//! Detaching always returns realm quota. Callers own detached auth buffers
//! and handle transport effects in exchange/completion.zig.

const std = @import("std");

const foundation = @import("../foundation/mod.zig");
const backend = @import("../backend/mod.zig").transport;
const SessionHandle = @import("../session/mod.zig").SessionHandle;

const RealmId = foundation.realm.RealmId;

/// 本 Worker 内的后端流标识。不同 transport 可以同时分配相同的流句柄，
/// 业务回程、认证等待和分片推送都必须按实例与句柄一起查找。
pub const StreamKey = struct {
    /// `BackendTransport.id()`：发出这个句柄的 transport 实例。
    transport: usize,
    /// 该实例内部的流句柄。
    stream: backend.StreamHandle,
};

/// 同一失败范围用于请求、认证以及后端主动推送。不同传输的流号可以相同。
pub const FailedStreams = struct {
    transport: usize,
    selector: backend.StreamSelector,

    pub fn matches(self: FailedStreams, key: StreamKey) bool {
        return key.transport == self.transport and self.selector.matches(key.stream);
    }
};

/// 单个 Worker 允许的在途请求上限（两张表各自计）。
///
/// 没有上限就是一条无界内存增长路径。超限时拒绝新请求并回 gateway_error，
/// 比静默膨胀到 OOM 更可诊断。
pub const max_requests: u32 = 16384;

/// 普通回程映射与认证等待的超时周期（微秒）。
///
/// 普通回程映射按双向应用帧的最后活动时刻计算；认证等待仍按创建时刻计算，
/// 避免恶意认证服务靠零碎响应无限占住 buffer。真正的请求 deadline 仍需要
/// transport 层支持取消，不由这张兜底表表达。
pub const request_timeout_us: u64 = 60 * std.time.us_per_s;

/// A client or Peer input, scoped to the generation that accepted it.
pub const InboundStream = struct {
    session: SessionHandle,
    stream_id: u64,

    fn matches(self: InboundStream, session: SessionHandle, stream_id: u64) bool {
        return self.stream_id == stream_id and self.session.eql(session);
    }
};

/// A backend exchange has at most one client. STOP and no-response
/// suppress writes without changing ownership of an unfinished upload.
pub const Route = struct {
    /// Only gateway lifecycle notifications have no client.
    owner: ?InboundStream,
    response_suppressed: bool = false,
    /// 单帧请求在 OPEN 时已提交完毕，流式请求在收到 EOF 或 FIN 后才完成。
    request_done: bool = true,
    /// A failure may send a gateway error only while no response bytes have
    /// been forwarded. The response can finish before the upload.
    response: enum { pending, streaming, finished } = .pending,
    /// 归还配额时沿用准入时的 realm。
    realm: RealmId,
    /// 最近一次成功转发完整应用帧或某方向首次结束的时刻（微秒）。
    /// 后端不回包、双方都停止活动或 fin 丢失时，条目最终由空闲超时回收。
    last_active_at: u64,

    pub fn responseTarget(self: *const Route) ?InboundStream {
        return if (self.response_suppressed) null else self.owner;
    }
};

/// 摘除后按 key 取消原后端流，按 route 收尾客户端的两个方向。
pub const DetachedRoute = struct {
    key: StreamKey,
    route: Route,
};

/// 已转发给认证服务、等待回包的认证请求。
pub const PendingAuth = struct {
    client: InboundStream,
    /// 发起这次认证的连接所属 realm；配额归还时从这里取。
    realm: RealmId,
    /// 累积认证服务的响应分片，收到 fin 后整体解码。
    buffer: std.ArrayList(u8),
    /// 创建时刻（微秒），用于兜底过期。
    created_at: u64,
    /// 客户端发来 STOP_SENDING 后仍要消费认证结果并完成准入状态变更，但不能再向
    /// 那条流写响应。把它留在等待项里可避免把合法后端收尾误记为孤儿响应。
    response_suppressed: bool = false,
};

pub const DetachedAuth = struct {
    key: StreamKey,
    pending: PendingAuth,
};

/// 表满、单域超额和内存不足分别报告，预留失败时尚未写入后端。
pub const ReserveError = error{ TableFull, RealmOverShare, Busy };

/// 批量摘除的选择条件。两半方向不必同时完成，只有仍需客户端的路由才随会话关闭。
pub const Filter = union(enum) {
    session: SessionHandle,
    failed: FailedStreams,
    expired_at: u64,
};

pub const Paused = struct {
    request: bool = false,
    response: bool = false,

    fn any(self: Paused) bool {
        return self.request or self.response;
    }
};

const PausedRoute = struct { key: StreamKey, state: Paused, route: Route };

/// One Worker owns both tables and the subset waiting for credit.
pub const Tables = struct {
    // A subset of live routes. No allocation or scanning for healthy streams.
    paused: std.array_hash_map.Auto(StreamKey, Paused) = .empty,
    resume_cursor: usize = 0,
    pauses: u64 = 0,
    allocator: std.mem.Allocator,
    routes: std.array_hash_map.Auto(StreamKey, Route),
    auths: std.array_hash_map.Auto(StreamKey, PendingAuth),
    /// 回程映射的按 realm 公平上限（见 foundation/quota.zig）。
    ///
    /// 少了它，一个吵闹的接入方能把 `max_requests` 吃干，其他所有接入方的请求
    /// 一起被拒——而它们的后端明明是空闲的。
    route_quota: foundation.quota.Quota,
    /// 认证等待表的按 realm 公平上限。
    ///
    /// 这个池更值得单独限：认证是连接建立的必经一步，被它挡住的表现是
    /// "整个 realm 谁都登录不上"。
    auth_quota: foundation.quota.Quota,
    /// 当前已知的最早过期时刻。它可能因为条目被刷新或提前删除而偏早，但绝不偏晚：
    /// 到点扫描后重新计算即可。这样既不会每轮维护都扫全表，也不会因固定
    /// 扫描相位把 60 秒超时放大到接近 120 秒。
    next_expiry_at: ?u64 = null,
    /// 回调可能在已扫描的位置新增或替换条目。此时保留原来的早提示。
    commits: u64 = 0,

    pub fn init(allocator: std.mem.Allocator) foundation.quota.Error!Tables {
        var route_quota = try foundation.quota.Quota.init(
            allocator,
            max_requests,
            foundation.quota.default_watermark_percent,
        );
        errdefer route_quota.deinit(allocator);

        var auth_quota = try foundation.quota.Quota.init(
            allocator,
            max_requests,
            foundation.quota.default_watermark_percent,
        );
        errdefer auth_quota.deinit(allocator);

        return .{
            .allocator = allocator,
            .routes = .empty,
            .auths = .empty,
            .route_quota = route_quota,
            .auth_quota = auth_quota,
        };
    }

    /// 释放两张表。
    ///
    /// auths 的每个 value 里都有独立分配的 buffer，HashMap.deinit 不会替你释放，
    /// 必须先逐个 deinit。配额计数不必逐个归还——整块计数数组随即释放。
    pub fn deinit(self: *Tables) void {
        for (self.auths.values()) |*pending| pending.buffer.deinit(self.allocator);
        self.auths.deinit(self.allocator);
        self.paused.deinit(self.allocator);
        self.routes.deinit(self.allocator);
        self.route_quota.deinit(self.allocator);
        self.auth_quota.deinit(self.allocator);
    }

    // ========================================================================
    // 回程映射
    // ========================================================================

    /// 发送前完成准入和扩容；只在发送成功后计费。Worker 同步调用 send 后立即
    /// commitRoute / commitAuth，中间不得再向同一张表插入条目。发送失败无需回滚。
    pub fn reserve(self: *Tables, kind: enum { route, auth }, realm: RealmId) ReserveError!void {
        const quota = switch (kind) {
            .route => &self.route_quota,
            .auth => &self.auth_quota,
        };
        if (quota.total >= quota.capacity) return error.TableFull;
        if (!quota.allows(realm)) return error.RealmOverShare;
        const space = switch (kind) {
            .route => self.routes.ensureUnusedCapacity(self.allocator, 1),
            .auth => self.auths.ensureUnusedCapacity(self.allocator, 1),
        };
        space catch return error.Busy;
    }

    pub fn commitRoute(self: *Tables, key: StreamKey, route: Route) void {
        const entry = self.routes.getOrPutAssumeCapacity(key);
        // 键复用不是纯理论：句柄只在单个 transport 实例内唯一，而实例在后端重连后
        // 会从头发号。直接覆盖旧条目就等于悄悄丢掉一次归还——那正是"配额被永久蚕食"
        // 的成因，而且症状要几天后才显现。
        if (entry.found_existing) {
            self.route_quota.release(entry.value_ptr.realm);
            self.forgetPause(key);
        }
        entry.value_ptr.* = route;
        self.route_quota.acquire(route.realm);
        self.recordCommit(route.last_active_at);
    }

    pub fn lookupRoute(self: *const Tables, key: StreamKey) ?Route {
        return self.routes.get(key);
    }

    pub fn pausedCount(self: *const Tables) usize {
        return self.paused.count();
    }

    pub fn pauseState(self: *const Tables, key: StreamKey) Paused {
        return self.paused.get(key) orelse .{};
    }

    /// Allocation is possible only on the first pause. A resume never adds
    /// back an entry removed by cancellation or replacement.
    pub fn setPaused(self: *Tables, key: StreamKey, was: Paused, state: Paused) !void {
        if (std.meta.eql(was, state)) return;
        if (!state.any()) return self.forgetPause(key);
        if (was.any()) {
            const entry = self.paused.getPtr(key) orelse return;
            entry.* = state;
        } else {
            try self.paused.putNoClobber(self.allocator, key, state);
        }
        if ((!was.request and state.request) or (!was.response and state.response)) self.pauses +|= 1;
    }

    fn forgetPause(self: *Tables, key: StreamKey) void {
        const i = self.paused.getIndex(key) orelse return;
        self.paused.swapRemoveAt(i);
        // If the just-inspected entry resumed, check its replacement next.
        if (self.resume_cursor == i + 1) self.resume_cursor = i;
    }

    /// Return values, never pointers into an array across a transport call.
    pub fn nextPaused(self: *Tables) ?PausedRoute {
        if (self.paused.count() == 0) return null;
        if (self.resume_cursor >= self.paused.count()) self.resume_cursor = 0;
        const i = self.resume_cursor;
        self.resume_cursor += 1;
        const key = self.paused.keys()[i];
        return .{ .key = key, .state = self.paused.values()[i], .route = self.lookupRoute(key).? };
    }

    /// 刷新普通回程映射的空闲时钟。返回 false 表示映射已经被其他回收路径删除。
    ///
    /// Tables 是 Worker 线程私有的，因此更新 value 不需要锁；调用方只在接纳完整
    /// 上行帧或成功写回完整下行事件时刷新，残帧与纯 QUIC keepalive 不能续命。
    pub fn touchRoute(self: *Tables, key: StreamKey, now: u64) bool {
        const route = self.routes.getPtr(key) orelse return false;
        route.last_active_at = now;
        return true;
    }

    pub fn responseProgress(self: *Tables, key: StreamKey, now: u64) void {
        const route = self.routes.getPtr(key) orelse return;
        if (route.response == .finished) return;
        route.response = .streaming;
        route.last_active_at = now;
    }

    pub fn closeRoute(self: *Tables, key: StreamKey) void {
        _ = self.takeRoute(key);
    }

    /// 两个方向均已结束才归还配额。重复通知不得推迟空闲超时。
    pub fn finish(self: *Tables, key: StreamKey, direction: enum { request, response }, now: u64) void {
        const index = self.routes.getIndex(key) orelse return;
        const route = &self.routes.values()[index];
        switch (direction) {
            .request => {
                if (route.request_done) return;
                route.request_done = true;
            },
            .response => {
                if (route.response == .finished) return;
                route.response = .finished;
            },
        }
        route.last_active_at = now;
        if (route.request_done and route.response == .finished) _ = self.takeRouteAt(index);
    }

    /// Active uploads already have a backend key in the input table.
    pub fn suppressRouteResponse(self: *Tables, key: StreamKey) void {
        const route = self.routes.getPtr(key) orelse return;
        route.response_suppressed = true;
    }

    /// After input completion a late STOP has only the client identity.
    /// Keep consuming the response, including any authentication decision.
    /// True only on the first suppression of a still-open reply.
    pub fn suppressClientResponse(self: *Tables, session: SessionHandle, stream_id: u64) bool {
        for (self.routes.values()) |*route| {
            const owner = route.owner orelse continue;
            if (!owner.matches(session, stream_id)) continue;
            if (route.response_suppressed or route.response == .finished) return false;
            route.response_suppressed = true;
            return true;
        }
        for (self.auths.values()) |*pending| {
            if (!pending.client.matches(session, stream_id)) continue;
            if (pending.response_suppressed) return false;
            pending.response_suppressed = true;
            return true;
        }
        return false;
    }

    pub fn routeCount(self: *const Tables) u32 {
        return @intCast(self.routes.count());
    }

    // ========================================================================
    // 认证等待表
    // ========================================================================

    /// 登记一条等待中的认证请求，接管其 buffer 的所有权。
    pub fn commitAuth(self: *Tables, key: StreamKey, pending: PendingAuth) void {
        const entry = self.auths.getOrPutAssumeCapacity(key);
        // 覆盖旧条目会同时漏掉一次 buffer 释放和一次配额归还，理由同 commitRoute。
        if (entry.found_existing) {
            entry.value_ptr.buffer.deinit(self.allocator);
            self.auth_quota.release(entry.value_ptr.realm);
        }
        entry.value_ptr.* = pending;
        self.auth_quota.acquire(pending.realm);
        self.recordCommit(pending.created_at);
    }

    pub fn hasAuth(self: *const Tables, key: StreamKey) bool {
        return self.auths.contains(key);
    }

    /// 取可写引用，用于往 buffer 里累积响应分片。
    pub fn authPtr(self: *Tables, key: StreamKey) ?*PendingAuth {
        return self.auths.getPtr(key);
    }

    /// 摘出条目并转移 buffer 所有权：调用方负责 deinit 它。
    pub fn takeAuth(self: *Tables, key: StreamKey) ?PendingAuth {
        return self.takeAuthAt(self.auths.getIndex(key) orelse return null);
    }

    fn takeAuthAt(self: *Tables, index: usize) PendingAuth {
        const pending = self.auths.values()[index];
        self.auths.swapRemoveAt(index);
        self.auth_quota.release(pending.realm);
        return pending;
    }

    pub fn authCount(self: *const Tables) u32 {
        return @intCast(self.auths.count());
    }

    fn recordCommit(self: *Tables, timestamp: u64) void {
        self.commits +%= 1;
        const deadline = timestamp +| request_timeout_us;
        if (self.next_expiry_at == null or deadline < self.next_expiry_at.?) {
            self.next_expiry_at = deadline;
        }
    }

    /// 最早已知 deadline 到达才需要扫表。next_expiry_at 允许偏早，因此 true 只表示
    /// “应当扫描并重算”，不保证一定能摘到条目。
    pub fn expirationDue(self: *const Tables, now: u64) bool {
        return if (self.next_expiry_at) |deadline| now >= deadline else false;
    }

    // ========================================================================
    // 回收
    // ========================================================================

    pub fn takeRoute(self: *Tables, key: StreamKey) ?Route {
        return self.takeRouteAt(self.routes.getIndex(key) orelse return null);
    }

    fn takeRouteAt(self: *Tables, index: usize) Route {
        const route = self.routes.values()[index];
        if (self.paused.count() != 0) self.forgetPause(self.routes.keys()[index]);
        self.routes.swapRemoveAt(index);
        self.route_quota.release(route.realm);
        return route;
    }

    /// 在两张表的紧凑数组上各扫一遍，避免每处理一批都从表头重找。
    /// 倒序删除时 swapRemoveAt 换入的末项已检查过，可以直接继续向前。
    /// 回调可能又摘除了其他条目，每次恢复时将上界收窄到当前长度，不跨回调持有指针。
    pub fn sweep(self: *Tables, filter: Filter) Sweep {
        return .{
            .tables = self,
            .filter = filter,
            .route_end = self.routes.count(),
            .auth_end = self.auths.count(),
            .commits = self.commits,
        };
    }

    pub const Sweep = struct {
        tables: *Tables,
        filter: Filter,
        route_end: usize,
        auth_end: usize,
        commits: u64,
        earliest: u64 = std.math.maxInt(u64),

        fn matches(self: *Sweep, key: *const StreamKey, owner: ?InboundStream, timestamp: u64) bool {
            switch (self.filter) {
                .session => |target| return if (owner) |client| client.session.eql(target) else false,
                .failed => |failure| return failure.matches(key.*),
                .expired_at => |now| {
                    if (now -| timestamp >= request_timeout_us) return true;
                    self.earliest = @min(self.earliest, timestamp);
                    return false;
                },
            }
        }

        /// 两张表都扫完才发布。中断扫描或回调内提交新请求时，旧提示仍然安全。
        pub fn finish(self: *const Sweep) void {
            if (self.filter != .expired_at) return;
            std.debug.assert(self.route_end == 0 and self.auth_end == 0);
            const tables = self.tables;
            if (tables.commits != self.commits) return;
            tables.next_expiry_at = if (tables.routes.count() == 0 and tables.auths.count() == 0)
                null
            else
                self.earliest +| request_timeout_us;
        }

        pub fn nextRoute(self: *Sweep) ?DetachedRoute {
            const routes = &self.tables.routes;
            self.route_end = @min(self.route_end, routes.count());
            while (self.route_end > 0) {
                self.route_end -= 1;
                const index = self.route_end;
                const route = &routes.values()[index];
                if (!self.matches(&routes.keys()[index], route.owner, route.last_active_at)) continue;
                // 已提交且不再写回客户端的请求，独立于客户端会话继续收尾。
                if (self.filter == .session and route.response_suppressed and route.request_done) continue;
                const key = routes.keys()[index];
                return .{ .key = key, .route = self.tables.takeRouteAt(index) };
            }
            return null;
        }

        /// 认证响应缓冲的所有权随条目移交给调用方。
        pub fn nextAuth(self: *Sweep) ?DetachedAuth {
            const auths = &self.tables.auths;
            self.auth_end = @min(self.auth_end, auths.count());
            while (self.auth_end > 0) {
                self.auth_end -= 1;
                const index = self.auth_end;
                const pending = &auths.values()[index];
                const key = auths.keys()[index];
                if (!self.matches(&key, pending.client, pending.created_at)) continue;
                return .{ .key = key, .pending = self.tables.takeAuthAt(index) };
            }
            return null;
        }
    };

    // 测试辅助函数可直接填表，以便单独验证配额与回收行为。
    fn openRoute(self: *Tables, key: StreamKey, route: Route) !void {
        try self.routes.ensureUnusedCapacity(self.allocator, 1);
        self.commitRoute(key, route);
    }

    fn trackAuth(self: *Tables, key: StreamKey, pending: PendingAuth) !void {
        try self.auths.ensureUnusedCapacity(self.allocator, 1);
        self.commitAuth(key, pending);
    }

    fn purge(self: *Tables, filter: Filter) void {
        var cursor = self.sweep(filter);
        while (cursor.nextRoute() != null) {}
        while (cursor.nextAuth()) |item| {
            var buffer = item.pending.buffer;
            buffer.deinit(self.allocator);
        }
        cursor.finish();
    }
};

// ============================================================================
// 测试
// ============================================================================

fn fakeSession(slot: u32) SessionHandle {
    return .{ .slot = slot, .generation = 1 };
}

/// 测试里的默认 transport 身份；只有跨 transport 隔离的用例才换成别的。
const test_transport: usize = 0xA000;

fn streamKey(stream: backend.StreamHandle) StreamKey {
    return .{ .transport = test_transport, .stream = stream };
}

fn clientRoute(session: SessionHandle, stream_id: u64, realm: RealmId, last_active_at: u64) Route {
    return .{
        .owner = .{ .session = session, .stream_id = stream_id },
        .realm = realm,
        .last_active_at = last_active_at,
    };
}

test "route completion in either order is idempotent and releases quota once" {
    for ([_]bool{ false, true }) |request_first| {
        for ([_]bool{ false, true }) |discard| {
            var tables = try Tables.init(std.testing.allocator);
            defer tables.deinit();
            const key = streamKey(7);
            var route = clientRoute(fakeSession(1), 4, 3, 100);
            route.request_done = false;
            route.response_suppressed = discard;
            try tables.openRoute(key, route);

            if (request_first) tables.finish(key, .request, 200) else tables.finish(key, .response, 200);
            const half = tables.lookupRoute(key).?;
            try std.testing.expectEqual(request_first, half.request_done);
            try std.testing.expectEqual(!request_first, half.response == .finished);
            try std.testing.expectEqual(@as(u64, 200), half.last_active_at);
            try std.testing.expectEqual(@as(u32, 1), tables.routeCount());
            try std.testing.expectEqual(@as(u32, 1), tables.route_quota.count(3));

            if (request_first) tables.finish(key, .request, 300) else tables.finish(key, .response, 300);
            try std.testing.expectEqualDeep(half, tables.lookupRoute(key).?);
            if (request_first) tables.finish(key, .response, 400) else tables.finish(key, .request, 400);
            try std.testing.expect(tables.lookupRoute(key) == null);
            tables.finish(key, .request, 500);
            tables.finish(key, .response, 600);
            tables.closeRoute(key);
            try std.testing.expectEqual(@as(u32, 0), tables.routeCount());
            try std.testing.expectEqual(@as(u32, 0), tables.route_quota.count(3));
            try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
            try std.testing.expectEqual(@as(usize, 0), tables.route_quota.active_realms);
        }
    }
}

test "route completion defaults preserve the owner of a submitted request" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();
    const key = streamKey(1);
    const route = clientRoute(fakeSession(1), 4, 1, 100);
    try tables.openRoute(key, route);
    const stored = tables.lookupRoute(key).?;
    try std.testing.expectEqualDeep(route.owner, stored.responseTarget());
    try std.testing.expect(stored.request_done);
    try std.testing.expect(stored.response != .finished);
    tables.finish(key, .request, 200);
    try std.testing.expectEqual(@as(u64, 100), tables.lookupRoute(key).?.last_active_at);
    tables.finish(key, .response, 300);
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);

    var replacement = route;
    replacement.owner = .{ .session = fakeSession(2), .stream_id = 8 };
    replacement.request_done = false;
    try tables.openRoute(key, replacement);
    try std.testing.expectEqualDeep(replacement.owner, tables.lookupRoute(key).?.owner);
    tables.finish(key, .response, 400);
    replacement.realm = 2;
    try tables.openRoute(key, replacement);
    try std.testing.expect(tables.lookupRoute(key).?.response != .finished);
    try std.testing.expectEqual(@as(u32, 0), tables.route_quota.count(1));
    try std.testing.expectEqual(@as(u32, 1), tables.route_quota.count(2));
    tables.finish(key, .request, 500);
    tables.finish(key, .response, 600);
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
}

test "half closed routes expire from the genuine transition despite duplicate FIN" {
    for ([_]bool{ false, true }) |request_first| {
        var tables = try Tables.init(std.testing.allocator);
        defer tables.deinit();
        const key = streamKey(1);
        var route = clientRoute(fakeSession(1), 4, 1, 100);
        route.request_done = false;
        try tables.openRoute(key, route);
        if (request_first) tables.finish(key, .request, 200) else tables.finish(key, .response, 200);
        if (request_first) tables.finish(key, .request, 900) else tables.finish(key, .response, 900);
        var cursor = tables.sweep(.{ .expired_at = 100 + request_timeout_us });
        try std.testing.expect(cursor.nextRoute() == null);
        cursor.finish();
        try std.testing.expect(!tables.expirationDue(200 + request_timeout_us - 1));
        try std.testing.expect(tables.expirationDue(200 + request_timeout_us));
        cursor = tables.sweep(.{ .expired_at = 200 + request_timeout_us - 1 });
        try std.testing.expect(cursor.nextRoute() == null);
        cursor = tables.sweep(.{ .expired_at = 200 + request_timeout_us });
        const item = cursor.nextRoute().?;
        try std.testing.expectEqual(key, item.key);
        try std.testing.expectEqual(request_first, item.route.request_done);
        try std.testing.expectEqual(!request_first, item.route.response == .finished);
        tables.finish(key, .request, 1_000);
        tables.finish(key, .response, 1_000);
        try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
        cursor.finish();
        try std.testing.expect(tables.next_expiry_at == null);
    }
}

test "session extraction filters discard requests by ownership and submission" {
    const session = fakeSession(1);
    const owner = InboundStream{ .session = session, .stream_id = 4 };
    const other = InboundStream{ .session = fakeSession(2), .stream_id = 4 };
    const reused = InboundStream{ .session = .{ .slot = session.slot, .generation = 2 }, .stream_id = 4 };
    const Case = struct {
        owner: ?InboundStream = null,
        response_suppressed: bool = false,
        request_done: bool = false,
        response_done: bool = false,
        cancel: bool = false,
    };
    const cases = [_]Case{
        .{ .owner = owner, .cancel = true },
        .{ .owner = owner, .request_done = true, .cancel = true },
        .{ .owner = owner, .response_done = true, .cancel = true },
        .{ .owner = owner, .response_suppressed = true, .cancel = true },
        .{ .owner = owner, .response_suppressed = true, .response_done = true, .cancel = true },
        .{ .owner = owner, .response_suppressed = true, .request_done = true },
        .{},
        .{ .request_done = true },
        .{ .owner = other },
        .{ .owner = reused },
        .{ .owner = other, .response_suppressed = true },
    };
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();
    for (cases, 0..) |case, i| {
        try tables.openRoute(streamKey(@intCast(i)), .{
            .response_suppressed = case.response_suppressed,
            .owner = case.owner,
            .request_done = case.request_done,
            .response = if (case.response_done) .finished else .pending,
            .realm = @intCast(i + 1),
            .last_active_at = 100,
        });
    }
    var cursor = tables.sweep(.{ .session = session });
    var seen = [_]bool{false} ** cases.len;
    var total: usize = 0;
    while (cursor.nextRoute()) |item| {
        const i: usize = @intCast(item.key.stream);
        try std.testing.expect(cases[i].cancel);
        try std.testing.expect(!seen[i]);
        seen[i] = true;
        total += 1;
        try std.testing.expect(item.route.owner.?.session.eql(session));
        try std.testing.expectEqual(cases[i].request_done, item.route.request_done);
        try std.testing.expectEqual(cases[i].response_done, item.route.response == .finished);
    }
    for (cases, 0..) |case, i| {
        try std.testing.expectEqual(case.cancel, seen[i]);
        try std.testing.expectEqual(!case.cancel, tables.lookupRoute(streamKey(@intCast(i))) != null);
        try std.testing.expectEqual(@as(u32, if (case.cancel) 0 else 1), tables.route_quota.count(@intCast(i + 1)));
    }
    try std.testing.expectEqual(cases.len - total, tables.route_quota.total);
    tables.purge(.{ .expired_at = request_timeout_us + 100 });
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
}

test "session extraction keeps suppressed submitted requests and cancels active requests" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();
    const session = fakeSession(1);
    try tables.openRoute(streamKey(0), clientRoute(session, 0, 1, 100));
    try std.testing.expect(tables.suppressClientResponse(session, 0));
    const total = 133;
    for (0..total) |i| {
        var route = clientRoute(session, @intCast(i + 1), 2, 100);
        route.request_done = false;
        try tables.openRoute(streamKey(@intCast(i + 1)), route);
        try std.testing.expect(tables.suppressClientResponse(session, @intCast(i + 1)));
    }
    var cursor = tables.sweep(.{ .session = session });
    var taken: usize = 0;
    while (cursor.nextRoute()) |item| {
        try std.testing.expect(item.route.responseTarget() == null);
        try std.testing.expect(!item.route.request_done);
        try std.testing.expect(item.route.owner.?.session.eql(session));
        try std.testing.expectEqual(item.key.stream, item.route.owner.?.stream_id);
        taken += 1;
    }
    try std.testing.expectEqual(total, taken);
    try std.testing.expectEqual(@as(u32, 1), tables.routeCount());
    try std.testing.expectEqual(@as(u32, 0), tables.route_quota.count(2));
    tables.purge(.{ .session = session });
    try std.testing.expectEqual(@as(u32, 1), tables.routeCount());
    tables.finish(streamKey(0), .response, 200);
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
}

test "route lifecycle: open, lookup, close" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const session = fakeSession(1);
    try tables.openRoute(streamKey(7), clientRoute(session, 4, 1, 100));

    const found = tables.lookupRoute(streamKey(7)).?;
    try std.testing.expectEqual(@as(u64, 4), found.responseTarget().?.stream_id);
    try std.testing.expectEqual(@as(u32, 1), tables.routeCount());

    tables.closeRoute(streamKey(7));
    try std.testing.expect(tables.lookupRoute(streamKey(7)) == null);
    try std.testing.expectEqual(@as(u32, 0), tables.routeCount());
}

test "the same handle from two transports is two different entries" {
    // 关键回归：句柄只在单个 transport 内部唯一，两个实例都从同样的编号开始发号。
    // 键里漏掉实例身份时，后一次登记会顶掉前一次，A 的响应就被写进 B 的客户端流。
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const client_a = fakeSession(1);
    const client_b = fakeSession(2);
    const from_a = StreamKey{ .transport = 0xA000, .stream = 4 };
    const from_b = StreamKey{ .transport = 0xB000, .stream = 4 };

    try tables.openRoute(from_a, clientRoute(client_a, 1, 1, 10));
    try tables.openRoute(from_b, clientRoute(client_b, 2, 2, 10));

    try std.testing.expectEqual(@as(u32, 2), tables.routeCount());
    try std.testing.expect(client_a.eql(tables.lookupRoute(from_a).?.responseTarget().?.session));
    try std.testing.expect(client_b.eql(tables.lookupRoute(from_b).?.responseTarget().?.session));

    // 关掉一个不影响另一个。
    tables.closeRoute(from_a);
    try std.testing.expect(tables.lookupRoute(from_a) == null);
    try std.testing.expect(tables.lookupRoute(from_b) != null);
}

test "backend failure takes only streams in its transport and selector" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const transport_a: usize = 0xA000;
    const transport_b: usize = 0xB000;
    const conn_1 = @as(backend.StreamHandle, 1) << 80;
    const conn_2 = @as(backend.StreamHandle, 2) << 80;
    const client = fakeSession(1);

    try tables.openRoute(.{ .transport = transport_a, .stream = conn_1 | 4 }, clientRoute(client, 4, 1, 10));
    try tables.openRoute(.{ .transport = transport_a, .stream = conn_2 | 8 }, clientRoute(client, 8, 1, 10));
    try tables.openRoute(.{ .transport = transport_b, .stream = conn_1 | 4 }, clientRoute(client, 12, 2, 10));
    try tables.trackAuth(.{ .transport = transport_a, .stream = conn_1 | 12 }, .{
        .client = .{ .session = client, .stream_id = 16 },
        .realm = 1,
        .buffer = .{ .items = &.{}, .capacity = 0 },
        .created_at = 10,
    });

    const selector = backend.StreamSelector{
        .mask = @as(backend.StreamHandle, std.math.maxInt(u16)) << 80,
        .value = conn_1,
    };
    var cursor = tables.sweep(.{ .failed = .{ .transport = transport_a, .selector = selector } });
    const route = cursor.nextRoute().?;
    try std.testing.expectEqual(streamKey(conn_1 | 4), route.key);
    try std.testing.expectEqual(@as(u64, 4), route.route.responseTarget().?.stream_id);
    try std.testing.expect(cursor.nextRoute() == null);

    var auth = cursor.nextAuth().?;
    try std.testing.expectEqual(streamKey(conn_1 | 12), auth.key);
    auth.pending.buffer.deinit(std.testing.allocator);
    try std.testing.expect(cursor.nextAuth() == null);

    try std.testing.expectEqual(@as(u32, 2), tables.routeCount());
    try std.testing.expect(tables.lookupRoute(.{ .transport = transport_a, .stream = conn_2 | 8 }) != null);
    try std.testing.expect(tables.lookupRoute(.{ .transport = transport_b, .stream = conn_1 | 4 }) != null);
    try std.testing.expectEqual(@as(u32, 0), tables.authCount());
    try std.testing.expectEqual(@as(usize, 2), tables.route_quota.total);
    try std.testing.expectEqual(@as(usize, 0), tables.auth_quota.total);
}

// 连接关闭必须清空属于它的全部条目。
//
// 漏掉一条就意味着后端响应到达时 lookupRoute 返回一个已被 picoquic 释放的
// 会话身份，随后被交给传输写入——生产上表现为命中已释放资源甚至随机崩溃。
test "purge by connection removes only that connection's entries" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const doomed = fakeSession(1);
    const survivor = fakeSession(2);

    try tables.openRoute(streamKey(1), clientRoute(doomed, 0, 1, 10));
    try tables.openRoute(streamKey(2), clientRoute(survivor, 0, 1, 10));
    try tables.openRoute(streamKey(3), clientRoute(doomed, 4, 1, 10));
    try tables.trackAuth(streamKey(11), .{
        .client = .{ .session = doomed, .stream_id = 8 },
        .realm = 1,
        .buffer = .{ .items = &.{}, .capacity = 0 },
        .created_at = 10,
    });
    try tables.trackAuth(streamKey(12), .{
        .client = .{ .session = survivor, .stream_id = 8 },
        .realm = 1,
        .buffer = .{ .items = &.{}, .capacity = 0 },
        .created_at = 10,
    });

    tables.purge(.{ .session = doomed });

    try std.testing.expectEqual(@as(u32, 1), tables.routeCount());
    try std.testing.expect(tables.lookupRoute(streamKey(2)) != null);
    try std.testing.expectEqual(@as(u32, 1), tables.authCount());
    try std.testing.expect(tables.hasAuth(streamKey(12)));
}

test "one sweep detaches alternating expired routes and auths exactly once" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const session = fakeSession(1);
    const total = 1024;
    for (0..total) |i| {
        const key = streamKey(i);
        try tables.openRoute(key, clientRoute(session, i, 1, i % 2));
        try tables.trackAuth(key, .{
            .client = .{ .session = session, .stream_id = i },
            .realm = 2,
            .buffer = .empty,
            .created_at = 1 - i % 2,
        });
    }
    tables.purge(.{ .expired_at = request_timeout_us });
    try std.testing.expectEqual(total / 2, tables.route_quota.total);
    try std.testing.expectEqual(total / 2, tables.auth_quota.total);
    for (0..total) |i| {
        try std.testing.expectEqual(i % 2 == 1, tables.lookupRoute(streamKey(i)) != null);
        try std.testing.expectEqual(i % 2 == 0, tables.hasAuth(streamKey(i)));
    }
    tables.purge(.{ .expired_at = request_timeout_us + 1 });
    try std.testing.expectEqual(0, tables.route_quota.total);
    try std.testing.expectEqual(0, tables.auth_quota.total);
}

test "purge by age keeps fresh entries" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    try tables.openRoute(streamKey(1), clientRoute(cnx, 0, 1, 100));
    try tables.openRoute(streamKey(2), clientRoute(cnx, 1, 1, 900));

    tables.purge(.{ .expired_at = request_timeout_us + 499 });

    try std.testing.expect(tables.lookupRoute(streamKey(1)) == null);
    try std.testing.expect(tables.lookupRoute(streamKey(2)) != null);
}

test "no-response routes outlive the client but still expire" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    try tables.openRoute(streamKey(1), .{
        .owner = .{ .session = cnx, .stream_id = 0 },
        .response_suppressed = true,
        .realm = 1,
        .last_active_at = 100,
    });
    try tables.openRoute(streamKey(2), clientRoute(cnx, 4, 1, 100));

    // 无响应请求已提交完毕，虽然保留 owner，也不再依赖客户端连接。
    // 必须留到后端 FIN/失败/超时，否则它的合法收尾会被误报成孤儿响应。
    tables.purge(.{ .session = cnx });
    try std.testing.expectEqual(@as(u32, 1), tables.routeCount());
    const retained = tables.lookupRoute(streamKey(1)).?;
    try std.testing.expect(retained.responseTarget() == null);

    // 后端永远不收尾时仍受同一空闲超时约束，不能成为无界泄漏。
    tables.purge(.{ .expired_at = request_timeout_us + 499 });
    try std.testing.expectEqual(@as(u32, 0), tables.routeCount());
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
}

test "backend failure returns discard routes without a client handle" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    try tables.openRoute(streamKey(7), .{
        .owner = null,
        .realm = 3,
        .last_active_at = 10,
    });

    var cursor = tables.sweep(.{ .failed = .{ .transport = test_transport, .selector = .{} } });
    try std.testing.expect(cursor.nextRoute().?.route.responseTarget() == null);
    try std.testing.expectEqual(@as(u32, 0), tables.routeCount());
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
}

test "STOP_SENDING suppresses response without losing cleanup state" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    try tables.openRoute(streamKey(3), clientRoute(cnx, 8, 1, 100));
    try tables.trackAuth(streamKey(4), .{
        .client = .{ .session = cnx, .stream_id = 12 },
        .realm = 1,
        .buffer = .{ .items = &.{}, .capacity = 0 },
        .created_at = 100,
    });

    try std.testing.expect(tables.suppressClientResponse(cnx, 8));
    try std.testing.expect(!tables.suppressClientResponse(cnx, 99));
    const route = tables.lookupRoute(streamKey(3)).?;
    try std.testing.expect(route.responseTarget() == null);
    try std.testing.expect(route.owner.?.matches(cnx, 8));

    try std.testing.expect(tables.suppressClientResponse(cnx, 12));
    try std.testing.expect(!tables.suppressClientResponse(cnx, 99));
    try std.testing.expect(tables.authPtr(streamKey(4)).?.response_suppressed);

    // 客户端连接清理不再删除已降级的普通路由，但认证仍属于连接并正常释放。
    tables.purge(.{ .session = cnx });
    try std.testing.expectEqual(@as(u32, 1), tables.routeCount());
    try std.testing.expectEqual(@as(u32, 0), tables.authCount());
}

test "route activity refreshes idle deadline without extending auth lifetime" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    try tables.openRoute(streamKey(1), clientRoute(cnx, 0, 1, 100));
    try tables.trackAuth(streamKey(2), .{
        .client = .{ .session = cnx, .stream_id = 4 },
        .realm = 1,
        .buffer = .{ .items = &.{}, .capacity = 0 },
        .created_at = 100,
    });

    try std.testing.expect(tables.touchRoute(streamKey(1), 900));
    try std.testing.expectEqual(@as(u64, 900), tables.lookupRoute(streamKey(1)).?.last_active_at);

    // 同一个 cutoff 下，活跃的普通路由存活；认证仍按创建时刻到期。
    tables.purge(.{ .expired_at = request_timeout_us + 499 });
    try std.testing.expect(tables.lookupRoute(streamKey(1)) != null);
    try std.testing.expectEqual(@as(u32, 0), tables.authCount());

    tables.closeRoute(streamKey(1));
    try std.testing.expect(!tables.touchRoute(streamKey(1), 1_000));
}

// 过期调度按最早真实 deadline 触发；不能受固定扫描相位影响而多挂一个周期。
test "expiration follows the earliest real deadline and returns owned entries" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    try tables.openRoute(streamKey(1), clientRoute(cnx, 0, 1, 100));
    try tables.trackAuth(streamKey(2), .{
        .client = .{ .session = cnx, .stream_id = 4 },
        .realm = 1,
        .buffer = .{ .items = &.{}, .capacity = 0 },
        .created_at = 200,
    });

    try std.testing.expect(!tables.expirationDue(100 + request_timeout_us - 1));
    try std.testing.expect(tables.expirationDue(100 + request_timeout_us));

    var cursor = tables.sweep(.{ .expired_at = 100 + request_timeout_us });
    const route = cursor.nextRoute().?;
    try std.testing.expectEqual(streamKey(1), route.key);
    try std.testing.expectEqual(@as(u64, 0), route.route.responseTarget().?.stream_id);
    try std.testing.expect(cursor.nextAuth() == null);
    cursor.finish();

    try std.testing.expect(!tables.expirationDue(200 + request_timeout_us - 1));
    try std.testing.expect(tables.expirationDue(200 + request_timeout_us));
    cursor = tables.sweep(.{ .expired_at = 200 + request_timeout_us });
    var auth = cursor.nextAuth().?;
    try std.testing.expectEqual(streamKey(2), auth.key);
    auth.pending.buffer.deinit(std.testing.allocator);
    cursor.finish();
    try std.testing.expect(tables.next_expiry_at == null);
}

test "route activity can move a stale earliest deadline later" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    try tables.openRoute(streamKey(1), clientRoute(cnx, 0, 1, 100));
    try std.testing.expect(tables.touchRoute(streamKey(1), 900));

    // 旧提示允许偏早：扫描摘不到条目后重算到刷新后的 deadline。
    try std.testing.expect(tables.expirationDue(100 + request_timeout_us));
    var cursor = tables.sweep(.{ .expired_at = 100 + request_timeout_us });
    try std.testing.expect(cursor.nextRoute() == null);
    cursor.finish();
    try std.testing.expect(!tables.expirationDue(900 + request_timeout_us - 1));
    try std.testing.expect(tables.expirationDue(900 + request_timeout_us));
}

test "auth buffers are freed by take, purge and deinit" {
    var tables = try Tables.init(std.testing.allocator);
    const cnx = fakeSession(1);

    // 1) takeAuth 转移所有权，由调用方释放。
    var owned: std.ArrayList(u8) = .{ .items = &.{}, .capacity = 0 };
    try owned.appendSlice(std.testing.allocator, "taken");
    try tables.trackAuth(streamKey(1), .{ .client = .{ .session = cnx, .stream_id = 0 }, .realm = 1, .buffer = owned, .created_at = 10 });
    var taken = tables.takeAuth(streamKey(1)).?;
    try std.testing.expectEqualStrings("taken", taken.buffer.items);
    taken.buffer.deinit(std.testing.allocator);

    // 2) purge 自己释放。
    var purged: std.ArrayList(u8) = .{ .items = &.{}, .capacity = 0 };
    try purged.appendSlice(std.testing.allocator, "purged");
    try tables.trackAuth(streamKey(2), .{ .client = .{ .session = cnx, .stream_id = 0 }, .realm = 1, .buffer = purged, .created_at = 10 });
    tables.purge(.{ .session = cnx });
    try std.testing.expectEqual(@as(u32, 0), tables.authCount());

    // 3) deinit 兜底释放剩下的。testing.allocator 会在泄漏时让本用例失败。
    var leftover: std.ArrayList(u8) = .{ .items = &.{}, .capacity = 0 };
    try leftover.appendSlice(std.testing.allocator, "leftover");
    try tables.trackAuth(streamKey(3), .{ .client = .{ .session = cnx, .stream_id = 0 }, .realm = 1, .buffer = leftover, .created_at = 10 });
    tables.deinit();
}

test "a realm over its fair share is refused while others still get in" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    const high: RealmId = std.math.maxInt(RealmId);
    // 回程与认证配额都必须统计高编号：唯一活跃 realm 可以超过水位线。
    const above_watermark = max_requests * foundation.quota.default_watermark_percent / 100 + 1;
    var i: u64 = 0;
    while (i < above_watermark) : (i += 1) {
        try tables.reserve(.route, high);
        tables.commitRoute(streamKey(i), clientRoute(cnx, i, high, 0));
        try tables.reserve(.auth, high);
        tables.commitAuth(streamKey(i), .{
            .client = .{ .session = cnx, .stream_id = i },
            .realm = high,
            .buffer = .{ .items = &.{}, .capacity = 0 },
            .created_at = 0,
        });
    }

    // realm 2 进来，活跃变 2，份额腰斩。高编号已经超了，realm 2 照常放行
    // ——这就是"只拒超额的那个"。
    try tables.reserve(.route, 2);
    tables.commitRoute(streamKey(above_watermark), clientRoute(cnx, 0, 2, 0));
    try std.testing.expectError(error.RealmOverShare, tables.reserve(.route, high));
    try tables.reserve(.route, 2);

    try tables.reserve(.auth, 2);
    tables.commitAuth(streamKey(above_watermark), .{
        .client = .{ .session = cnx, .stream_id = 0 },
        .realm = 2,
        .buffer = .{ .items = &.{}, .capacity = 0 },
        .created_at = 0,
    });
    try std.testing.expectError(error.RealmOverShare, tables.reserve(.auth, high));
    try tables.reserve(.auth, 2);
    try std.testing.expectEqual(above_watermark, tables.route_quota.count(high));
    try std.testing.expectEqual(above_watermark, tables.auth_quota.count(high));

    tables.purge(.{ .session = cnx });
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
    try std.testing.expectEqual(@as(usize, 0), tables.auth_quota.total);
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.active_realms);
    try std.testing.expectEqual(@as(usize, 0), tables.auth_quota.active_realms);
    try std.testing.expectEqual(@as(u32, 0), tables.route_quota.count(high));
    try std.testing.expectEqual(@as(u32, 0), tables.auth_quota.count(high));
}

test "quota counters return to zero through all three reclaim paths" {
    // 这条钉住的是最难查的那类故障：某条回收路径没归还计数 → 那个 realm 的配额被
    // 永久蚕食 → "这家接入方过几天就连不上了"。三条路径必须逐一覆盖。
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    var round: usize = 0;
    while (round < 3) : (round += 1) {
        var realm: RealmId = 1;
        while (realm <= 4) : (realm += 1) {
            const base = @as(u64, realm) * 100;
            try tables.openRoute(streamKey(base), clientRoute(cnx, 0, realm, 0));
            try tables.openRoute(streamKey(base + 1), clientRoute(cnx, 1, realm, 0));
            try tables.openRoute(streamKey(base + 2), clientRoute(cnx, 2, realm, 0));
            try tables.trackAuth(streamKey(base + 3), .{
                .client = .{ .session = cnx, .stream_id = 3 },
                .realm = realm,
                .buffer = .{ .items = &.{}, .capacity = 0 },
                .created_at = 0,
            });
            try tables.trackAuth(streamKey(base + 4), .{
                .client = .{ .session = cnx, .stream_id = 4 },
                .realm = realm,
                .buffer = .{ .items = &.{}, .capacity = 0 },
                .created_at = 0,
            });
        }

        // 路径 1：正常回收。
        realm = 1;
        while (realm <= 4) : (realm += 1) {
            const base = @as(u64, realm) * 100;
            tables.closeRoute(streamKey(base));
            var entry = tables.takeAuth(streamKey(base + 3)).?;
            entry.buffer.deinit(std.testing.allocator);
        }

        // 路径 3：过期兜底（先做，剩下的留给连接关闭）。
        tables.purge(.{ .expired_at = request_timeout_us });
        try std.testing.expectEqual(@as(u32, 0), tables.routeCount());
        try std.testing.expectEqual(@as(u32, 0), tables.authCount());

        // 路径 2：连接关闭。表已空，这一趟只验证空表回收不会把计数减穿。
        tables.purge(.{ .session = cnx });
    }

    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.total);
    try std.testing.expectEqual(@as(usize, 0), tables.route_quota.active_realms);
    try std.testing.expectEqual(@as(usize, 0), tables.auth_quota.total);
    try std.testing.expectEqual(@as(usize, 0), tables.auth_quota.active_realms);
}

test "reusing a stream key does not leak a quota slot" {
    // 后端重连后同一个 transport 实例会从头发号，键复用是真实场景。覆盖旧条目时
    // 漏掉一次归还，计数就再也回不到零。
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    const cnx = fakeSession(1);
    try tables.openRoute(streamKey(4), clientRoute(cnx, 0, 1, 0));
    try tables.openRoute(streamKey(4), clientRoute(cnx, 1, 2, 0));
    try std.testing.expectEqual(@as(usize, 1), tables.route_quota.total);
    try std.testing.expectEqual(@as(u32, 0), tables.route_quota.count(1));
    try std.testing.expectEqual(@as(u32, 1), tables.route_quota.count(2));

    // 认证表同理，而且覆盖时还得把旧 buffer 释放掉，否则 testing.allocator 会报泄漏。
    var first: std.ArrayList(u8) = .{ .items = &.{}, .capacity = 0 };
    try first.appendSlice(std.testing.allocator, "first");
    try tables.trackAuth(streamKey(9), .{ .client = .{ .session = cnx, .stream_id = 0 }, .realm = 1, .buffer = first, .created_at = 0 });
    var second: std.ArrayList(u8) = .{ .items = &.{}, .capacity = 0 };
    try second.appendSlice(std.testing.allocator, "second");
    try tables.trackAuth(streamKey(9), .{ .client = .{ .session = cnx, .stream_id = 1 }, .realm = 2, .buffer = second, .created_at = 0 });
    try std.testing.expectEqual(@as(usize, 1), tables.auth_quota.total);
    try std.testing.expectEqual(@as(u32, 0), tables.auth_quota.count(1));
}

test "a nested cancellation can shrink both tables between sweep steps" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();
    for (0..8) |i| {
        const session = fakeSession(@intCast(i % 2));
        try tables.openRoute(streamKey(i), clientRoute(session, i, 1, 0));
        try tables.trackAuth(streamKey(i + 8), .{
            .client = .{ .session = session, .stream_id = i },
            .realm = 1,
            .buffer = .empty,
            .created_at = 0,
        });
    }
    var cursor = tables.sweep(.{ .expired_at = request_timeout_us });
    const first = cursor.nextRoute().?;
    const closing = first.route.owner.?.session;
    tables.purge(.{ .session = closing });
    try std.testing.expectEqual(4, tables.routeCount());
    try std.testing.expectEqual(4, tables.authCount());
    while (cursor.nextRoute()) |item| {
        try std.testing.expect(!item.route.owner.?.session.eql(closing));
    }
    while (cursor.nextAuth()) |item| {
        try std.testing.expect(!item.pending.client.session.eql(closing));
        var buffer = item.pending.buffer;
        buffer.deinit(std.testing.allocator);
    }
    cursor.finish();
    try std.testing.expect(tables.next_expiry_at == null);
    try std.testing.expectEqual(0, tables.route_quota.total);
    try std.testing.expectEqual(0, tables.auth_quota.total);
}

test "reserve leaves quota untouched and committing both tables needs no allocation" {
    var tables = try Tables.init(std.testing.allocator);
    defer tables.deinit();

    try tables.reserve(.route, 1);
    try tables.reserve(.auth, 2);
    try std.testing.expectEqual(0, tables.route_quota.total);
    try std.testing.expectEqual(0, tables.auth_quota.total);
    try std.testing.expect(tables.next_expiry_at == null);

    const session = fakeSession(1);
    tables.allocator = std.testing.failing_allocator;
    defer tables.allocator = std.testing.allocator;
    tables.commitRoute(streamKey(4), clientRoute(session, 0, 1, 10));
    tables.commitAuth(streamKey(8), .{
        .client = .{ .session = session, .stream_id = 4 },
        .realm = 2,
        .buffer = .empty,
        .created_at = 20,
    });
    try std.testing.expectEqual(1, tables.route_quota.count(1));
    try std.testing.expectEqual(1, tables.auth_quota.count(2));
    try std.testing.expectEqual(10 + request_timeout_us, tables.next_expiry_at.?);
}

test "late progress cannot reopen a completed response or postpone expiry" {
    const t = std.testing;
    var tables = try Tables.init(t.allocator);
    defer tables.deinit();
    const key = streamKey(8);
    var route = clientRoute(fakeSession(1), 4, 7, 0);
    route.request_done = false;
    try tables.openRoute(key, route);
    tables.responseProgress(key, 1);
    tables.finish(key, .response, 2);
    tables.responseProgress(key, 3);
    const stored = tables.lookupRoute(key).?;
    try t.expectEqual(.finished, stored.response);
    try t.expectEqual(2, stored.last_active_at);
    try t.expect(stored.owner.?.matches(fakeSession(1), 4));
    tables.finish(key, .request, 4);
    try t.expect(tables.lookupRoute(key) == null);
}

test "paused route rotation follows moved entries and drops canceled or reused keys" {
    const t = std.testing;
    var tables = try Tables.init(t.allocator);
    defer tables.deinit();
    const n = 300;
    for (0..n) |i| {
        const key = streamKey(i);
        try tables.openRoute(key, clientRoute(fakeSession(1), i, 7, 0));
        try tables.setPaused(key, .{}, .{ .response = true });
    }
    var seen = [_]bool{false} ** n;
    for (0..n) |i| {
        const entry = tables.nextPaused().?;
        const index: usize = @intCast(entry.key.stream);
        try t.expect(!seen[index]);
        seen[index] = true;
        if (i % 2 == 0) try tables.setPaused(entry.key, entry.state, .{});
    }
    try t.expectEqual(n / 2, tables.pausedCount());
    const canceled = tables.nextPaused().?;
    tables.closeRoute(canceled.key);
    const reused = tables.nextPaused().?;
    try tables.openRoute(reused.key, clientRoute(fakeSession(2), 0, 7, 1));
    try t.expect(!tables.pauseState(reused.key).any());
    try t.expectEqual(n / 2 - 2, tables.pausedCount());
    try t.expectEqual(n, tables.pauses);
}

test "an aborted sweep and a replacement in an already visited slot cannot delay expiry" {
    const t = std.testing;
    var tables = try Tables.init(t.allocator);
    defer tables.deinit();
    const session = fakeSession(1);
    try tables.openRoute(streamKey(1), clientRoute(session, 4, 1, 400));
    try tables.openRoute(streamKey(2), clientRoute(session, 8, 1, 0));
    try tables.openRoute(streamKey(3), clientRoute(session, 12, 1, 900));
    var cursor = tables.sweep(.{ .expired_at = request_timeout_us });
    try t.expectEqual(streamKey(2), cursor.nextRoute().?.key);
    try t.expect(tables.expirationDue(request_timeout_us));

    // The callback replaces a survivor already seen by the reverse cursor.
    tables.commitRoute(streamKey(3), clientRoute(session, 12, 1, 100));
    try t.expect(cursor.nextRoute() == null and cursor.nextAuth() == null);
    cursor.finish();
    try t.expect(tables.expirationDue(request_timeout_us + 100));
    tables.purge(.{ .expired_at = request_timeout_us + 100 });
    try t.expect(tables.lookupRoute(streamKey(3)) == null);
    try t.expectEqual(request_timeout_us + 400, tables.next_expiry_at.?);
}

test "expiry keeps the earliest surviving auth deadline and saturates timestamps" {
    const t = std.testing;
    var tables = try Tables.init(t.allocator);
    defer tables.deinit();
    const session = fakeSession(1);
    try tables.openRoute(streamKey(1), clientRoute(session, 4, 1, std.math.maxInt(u64)));
    try tables.trackAuth(streamKey(2), .{
        .client = .{ .session = session, .stream_id = 8 },
        .realm = 1,
        .buffer = .empty,
        .created_at = 200,
    });
    try tables.openRoute(streamKey(3), clientRoute(session, 12, 1, 100));
    tables.purge(.{ .expired_at = request_timeout_us + 100 });
    try t.expectEqual(request_timeout_us + 200, tables.next_expiry_at.?);
    tables.purge(.{ .expired_at = request_timeout_us + 200 });
    try t.expectEqual(std.math.maxInt(u64), tables.next_expiry_at.?);
    try t.expectEqual(1, tables.routeCount());
}
