const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const RealmId = foundation.realm.RealmId;
const protocol = @import("../../protocol/mod.zig");
const quic = @import("../../quic/mod.zig");
const TransportSession = @import("../../session/mod.zig").TransportSession;
const SessionHandle = @import("../../session/mod.zig").SessionHandle;
const connection = @import("../connection.zig");
const ConnectionManager = connection.ConnectionManager;
const ConnectionContext = connection.ConnectionContext;
const ConnToken = connection.ConnToken;
const max_groups_per_connection = connection.max_groups_per_connection;

const test_realm: RealmId = foundation.realm.default_realm;
const test_node: u16 = 1;
const test_worker: u8 = 0;

fn testManager(capacity: usize) !ConnectionManager {
    return ConnectionManager.init(std.testing.allocator, capacity, 0, test_node, test_worker);
}

fn testTransport(key: usize) TransportSession {
    return quic.session.init(@ptrFromInt(key));
}

fn handleOf(manager: *const ConnectionManager, transport: *const TransportSession) SessionHandle {
    return manager.handleForCallback(transport.callbackKey().?).?;
}

fn findSession(manager: *ConnectionManager, transport: *const TransportSession) ?*ConnectionContext {
    const handle = manager.handleForCallback(transport.callbackKey().?) orelse return null;
    return manager.getByHandle(handle);
}

test "business access honors required authentication without treating anonymous clients as admitted" {
    const t = std.testing;
    var manager = try testManager(1);
    defer manager.deinit();
    const ctx = try manager.addSession(testTransport(0x1000), test_realm);
    try t.expect(ctx.allowsBusiness(10));
    try t.expect(!ctx.isAdmitted(10));
    try t.expect(ctx.canUseBindings(10));
    ctx.auth_policy.required = true;
    try t.expect(!ctx.allowsBusiness(10));
    try t.expect(!ctx.canUseBindings(10));
    ctx.authenticated = true;
    try t.expect(ctx.allowsBusiness(10));
    ctx.auth_expires_at = 11;
    try t.expect(ctx.allowsBusiness(10));
    try t.expect(!ctx.allowsBusiness(11));
    ctx.auth_policy.required = false;
    try t.expect(ctx.allowsBusiness(11));
    try t.expect(!ctx.isAdmitted(11));
    try t.expect(ctx.canUseBindings(10));
    try t.expect(!ctx.canUseBindings(11));
}

test "connection pool reuses slots and refuses overflow" {
    var manager = try testManager(2);
    defer manager.deinit();

    const first = testTransport(0x1000);
    const second = testTransport(0x2000);
    const third = testTransport(0x3000);

    const ctx_first = try manager.addSession(first, test_realm);
    _ = try manager.addSession(second, test_realm);
    try std.testing.expectEqual(@as(usize, 2), manager.count());

    // 超过配置上限必须明确拒绝，而不是继续增长。
    try std.testing.expectError(ConnectionManager.Error.TooManyConnections, manager.addSession(third, test_realm));

    // 关闭一条后槽位应当被回收复用。
    manager.removeSession(handleOf(&manager, &first));
    try std.testing.expectEqual(@as(usize, 1), manager.count());
    const ctx_third = try manager.addSession(third, test_realm);
    try std.testing.expectEqual(ctx_first, ctx_third);

    try std.testing.expect(findSession(&manager, &first) == null);
    try std.testing.expect(findSession(&manager, &second) != null);
    try std.testing.expect(handleOf(&manager, &third).eql(findSession(&manager, &third).?.session_handle));
}

test "peer admission and slot reuse are independent of client and realm capacity" {
    const t = std.testing;
    var manager = try ConnectionManager.init(t.allocator, 1, 1, test_node, test_worker);
    defer manager.deinit();

    const first = try manager.addSession(testTransport(0x1000), test_realm);
    const client = first.session_handle;
    try t.expectError(error.TooManyConnections, manager.addSession(testTransport(0x2000), 7));
    try t.expectError(error.InvalidCallbackKey, manager.addPeerNode(testTransport(0x1000)));
    const peer = (try manager.addPeerNode(testTransport(0x2000))).session_handle;
    try t.expect(manager.getByHandle(peer).?.peer_node);
    try t.expectEqual(2, manager.count());
    try t.expectEqual(1, manager.clientCount());
    try t.expectEqual(1, manager.stats().peers);
    try t.expectEqual(1, manager.conn_quota.count(test_realm));
    try t.expect(manager.tokenFor(peer) == null);
    var token = manager.tokenFor(client).?;
    token.slot = @intCast(peer.slot);
    try t.expect(manager.byToken(token) == null);
    manager.bindDest(peer, 11);
    try manager.joinGroup(peer, 12);
    try t.expectEqual(0, manager.destConnections(test_realm, 11).count());
    try t.expectEqual(0, manager.groupConnections(test_realm, 12).count());

    manager.removeSession(client);
    try t.expectEqual(0, manager.conn_quota.active_realms);
    try t.expectEqual(0, manager.clientCount());
    try t.expectError(error.TooManyConnections, manager.addPeerNode(testTransport(0x3000)));
    try t.expectError(error.InvalidCallbackKey, manager.addSession(testTransport(0x2000), 7));
    const next = (try manager.addSession(testTransport(0x3000), 7)).session_handle;
    try t.expectEqual(client.slot, next.slot);
    manager.removeSession(peer);
    try t.expectEqual(1, manager.conn_quota.count(7));
    const replacement = (try manager.addPeerNode(testTransport(0x4000))).session_handle;
    try t.expectEqual(peer.slot, replacement.slot);
    manager.removeSession(peer);
    try t.expect(manager.getByHandle(replacement) != null);
    try t.expect(manager.handleForCallback(0x2000) == null);
    manager.removeSession(replacement);
    manager.removeSession(next);
    try t.expectEqual(0, manager.count());
    try t.expectEqual(0, manager.conn_quota.total);
}

test "peer slots are optional and do not reduce the u24 client token range" {
    const t = std.testing;
    var manager = try testManager(1);
    defer manager.deinit();
    try t.expectError(error.TooManyConnections, manager.addPeerNode(testTransport(0x1000)));
    try t.expectEqual(1, manager.slots.len);
    const limit = foundation.config.max_session_slots;
    // The legal maximum reaches allocation. No giant array is needed to verify the boundary.
    try t.expectError(error.OutOfMemory, ConnectionManager.init(t.failing_allocator, limit, 64, test_node, test_worker));
    try t.expectError(error.TooManyConnections, ConnectionManager.init(t.failing_allocator, limit + 1, 64, test_node, test_worker));
}

test "maintenance batches charge client holes, skip the peer pool and keep independent cursors" {
    var manager = try ConnectionManager.init(std.testing.allocator, 5, 1, test_node, test_worker);
    defer manager.deinit();
    const first = try manager.addSession(testTransport(0x1000), test_realm);
    const hole = try manager.addSession(testTransport(0x2000), test_realm);
    _ = try manager.addPeerNode(testTransport(0x3000));
    const last = try manager.addSession(testTransport(0x4000), test_realm);
    manager.removeSession(hole.session_handle);

    var a: usize = 0;
    var b: usize = 0;
    var batch = manager.clientBatch(&a, 2);
    try std.testing.expectEqual(first, batch.next().?);
    try std.testing.expect(batch.next() == null);
    var other = manager.clientBatch(&b, 1);
    try std.testing.expectEqual(first, other.next().?);
    batch = manager.clientBatch(&a, 2);
    try std.testing.expectEqual(last, batch.next().?);
    try std.testing.expect(batch.next() == null);
    try std.testing.expectEqual(4, a);
    batch = manager.clientBatch(&a, 2);
    try std.testing.expect(batch.next() == null);
    try std.testing.expectEqual(0, a);
    try std.testing.expectEqual(1, b);
    try std.testing.expect(batch.next() == null);
}

test "an exact maintenance batch boundary wraps without an empty tick" {
    var manager = try testManager(4);
    defer manager.deinit();
    const first = try manager.addSession(testTransport(0x1000), test_realm);
    var cursor: usize = 0;
    for (0..2) |_| {
        var batch = manager.clientBatch(&cursor, 2);
        try std.testing.expectEqual(first, batch.next().?);
        try std.testing.expect(batch.next() == null);
        try std.testing.expectEqual(2, cursor);
        batch = manager.clientBatch(&cursor, 2);
        try std.testing.expect(batch.next() == null);
        try std.testing.expectEqual(0, cursor);
    }
}

test "index table keeps probe chains intact after churn" {
    // 回移删除的回归测试：同一簇里删掉中间的键之后，后面的键仍要能查到。
    // 用墓碑或直接置空都会在这里暴露成 null。
    const capacity = 64;
    var manager = try testManager(capacity);
    defer manager.deinit();

    var conns: [capacity]TransportSession = undefined;
    for (&conns, 0..) |*conn, i| {
        // 指针间隔 16 字节，散列后大量落在相邻桶里，正好压测探测链。
        conn.* = testTransport(0x10000 + i * 16);
        _ = try manager.addSession(conn.*, test_realm);
    }
    try std.testing.expectEqual(@as(usize, capacity), manager.count());

    // 删掉一半（隔一个删一个），剩下的必须全部仍可查到。
    var i: usize = 0;
    while (i < capacity) : (i += 2) manager.removeSession(handleOf(&manager, &conns[i]));

    i = 0;
    while (i < capacity) : (i += 1) {
        const found = findSession(&manager, &conns[i]);
        if (i % 2 == 0) {
            try std.testing.expect(found == null);
        } else {
            try std.testing.expect(found != null);
            try std.testing.expect(handleOf(&manager, &conns[i]).eql(found.?.session_handle));
        }
    }

    // 槽位全部回收后可以重新填满。
    i = 0;
    while (i < capacity) : (i += 2) _ = try manager.addSession(conns[i], test_realm);
    try std.testing.expectEqual(@as(usize, capacity), manager.count());
}

/// dest 链上是否包含某条连接。链是无序的（挂到链头），因此测试不能依赖顺序。
fn destChainHas(manager: *ConnectionManager, realm: RealmId, dest_id: u64, handle: SessionHandle) bool {
    var it = manager.destConnections(realm, dest_id);
    while (it.next()) |ctx| {
        if (ctx.session_handle.eql(handle)) return true;
    }
    return false;
}

test "one dest_id addresses every connection bound to it" {
    // §5.6 的核心：一个标识对多条连接（同一账号的多台设备）。
    var manager = try testManager(8);
    defer manager.deinit();

    const phone = testTransport(0x1000);
    const desktop = testTransport(0x2000);
    const other = testTransport(0x3000);

    _ = try manager.addSession(phone, test_realm);
    _ = try manager.addSession(desktop, test_realm);
    _ = try manager.addSession(other, test_realm);

    manager.bindDest(handleOf(&manager, &phone), 42);
    manager.bindDest(handleOf(&manager, &desktop), 42);
    manager.bindDest(handleOf(&manager, &other), 99);

    try std.testing.expectEqual(@as(usize, 2), manager.destConnections(test_realm, 42).count());
    try std.testing.expect(destChainHas(&manager, test_realm, 42, handleOf(&manager, &phone)));
    try std.testing.expect(destChainHas(&manager, test_realm, 42, handleOf(&manager, &desktop)));
    try std.testing.expect(!destChainHas(&manager, test_realm, 42, handleOf(&manager, &other)));

    try std.testing.expectEqual(@as(usize, 1), manager.destConnections(test_realm, 99).count());
    // 没有人绑定过的标识就是"不可达"，这是投递回报的判据。
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(test_realm, 7).count());
}

test "dest_id 0 means not addressable and never enters the index" {
    var manager = try testManager(4);
    defer manager.deinit();

    const conn = testTransport(0x1000);
    const ctx = try manager.addSession(conn, test_realm);

    manager.bindDest(ctx.session_handle, 0);
    try std.testing.expectEqual(@as(u64, 0), ctx.dest_id);
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(test_realm, 0).count());
}

test "removing a connection unlinks it and keeps the rest of the chain reachable" {
    // 关键回归：摘链只能摘掉自己。摘错前驱会让链尾整段丢失，表现为"某些设备
    // 收不到推送"，而且只在多端在线时出现。
    var manager = try testManager(8);
    defer manager.deinit();

    const a = testTransport(0x1000);
    const b = testTransport(0x2000);
    const c = testTransport(0x3000);

    _ = try manager.addSession(a, test_realm);
    _ = try manager.addSession(b, test_realm);
    _ = try manager.addSession(c, test_realm);
    const a_handle = handleOf(&manager, &a);
    const b_handle = handleOf(&manager, &b);
    const c_handle = handleOf(&manager, &c);
    manager.bindDest(a_handle, 5);
    manager.bindDest(b_handle, 5);
    manager.bindDest(c_handle, 5);
    try std.testing.expectEqual(@as(usize, 3), manager.destConnections(test_realm, 5).count());

    // 摘掉链中间那个（挂链是前插，所以 b 在 c 与 a 之间）。
    manager.removeSession(handleOf(&manager, &b));
    try std.testing.expectEqual(@as(usize, 2), manager.destConnections(test_realm, 5).count());
    try std.testing.expect(destChainHas(&manager, test_realm, 5, a_handle));
    try std.testing.expect(destChainHas(&manager, test_realm, 5, c_handle));
    try std.testing.expect(!destChainHas(&manager, test_realm, 5, b_handle));

    // 摘掉链头。
    manager.removeSession(handleOf(&manager, &c));
    try std.testing.expectEqual(@as(usize, 1), manager.destConnections(test_realm, 5).count());
    try std.testing.expect(destChainHas(&manager, test_realm, 5, a_handle));
}

test "the index entry disappears when its last connection goes away" {
    // 关键回归：链空了必须把哈希条目也删掉。留下来的话 head 指向一个已经归还
    // 给空闲链表的槽位，下一次扇出会把数据写给一条早就不存在的连接。
    var manager = try testManager(4);
    defer manager.deinit();

    const conn = testTransport(0x1000);
    _ = try manager.addSession(conn, test_realm);
    manager.bindDest(handleOf(&manager, &conn), 77);
    try std.testing.expectEqual(@as(usize, 1), manager.destConnections(test_realm, 77).count());

    manager.removeSession(handleOf(&manager, &conn));
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(test_realm, 77).count());

    // 槽位复用之后也不能"复活"旧绑定。
    const reused = testTransport(0x4000);
    const ctx = try manager.addSession(reused, test_realm);
    try std.testing.expectEqual(@as(u64, 0), ctx.dest_id);
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(test_realm, 77).count());
}

test "rebinding moves a connection off its old dest_id" {
    // 重新认证换 id 的路径：旧链上不能留残影，否则老标识仍能寻址到它。
    var manager = try testManager(4);
    defer manager.deinit();

    const conn = testTransport(0x1000);
    const ctx = try manager.addSession(conn, test_realm);

    manager.bindDest(ctx.session_handle, 1);
    manager.bindDest(ctx.session_handle, 2);

    try std.testing.expectEqual(@as(u64, 2), ctx.dest_id);
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(test_realm, 1).count());
    try std.testing.expectEqual(@as(usize, 1), manager.destConnections(test_realm, 2).count());
}

test "dest chains survive a churn that stresses the probe sequence" {
    // 把大量连接绑到少数几个 dest_id 上，再从每条链上删掉一半：探测链的回移删除与
    // 槽位链表的摘链必须同时正确，否则剩下的连接会查不到。
    const capacity = 64;
    var manager = try testManager(capacity);
    defer manager.deinit();

    var conns: [capacity]TransportSession = undefined;
    var session_handles: [capacity]SessionHandle = undefined;
    for (&conns, 0..) |*conn, i| {
        conn.* = testTransport(0x10000 + i * 16);
        _ = try manager.addSession(conn.*, test_realm);
        session_handles[i] = handleOf(&manager, conn);
        // 4 个标识，每个标识下 16 条连接。
        manager.bindDest(session_handles[i], @as(u64, i % 4) + 1);
    }
    for (1..5) |d| {
        try std.testing.expectEqual(@as(usize, 16), manager.destConnections(test_realm, @intCast(d)).count());
    }

    // 按 4 个一组隔组删除。这样每条 dest 链都只丢一半，而不是整条消失——
    // "只摘掉自己"这条不变量才真正被压到。
    const doomed = struct {
        fn f(i: usize) bool {
            return (i / 4) % 2 == 0;
        }
    }.f;

    for (&conns, 0..) |*conn, i| {
        if (doomed(i)) manager.removeSession(handleOf(&manager, conn));
    }

    for (1..5) |d| {
        try std.testing.expectEqual(@as(usize, 8), manager.destConnections(test_realm, @intCast(d)).count());
    }
    for (conns, 0..) |conn, i| {
        const dest: u64 = @as(u64, i % 4) + 1;
        _ = conn;
        try std.testing.expectEqual(!doomed(i), destChainHas(&manager, test_realm, dest, session_handles[i]));
    }
}

test "the same dest_id in two realms addresses two different connections" {
    // §12.2 的核心回归：dest_id 由各接入方的认证服务自己发号，两家都从 1 开始是常态。
    // 索引键漏掉 realm 时，A 的后端推一条消息会同时投给 B 的同号用户。
    var manager = try testManager(8);
    defer manager.deinit();

    const realm_a: RealmId = 7;
    const realm_b: RealmId = 9;

    const in_a = testTransport(0x1000);
    const in_b = testTransport(0x2000);

    _ = try manager.addSession(in_a, realm_a);
    _ = try manager.addSession(in_b, realm_b);

    // 两条连接绑同一个 dest_id，但属于不同 realm。
    const in_a_handle = handleOf(&manager, &in_a);
    const in_b_handle = handleOf(&manager, &in_b);
    manager.bindDest(in_a_handle, 1);
    manager.bindDest(in_b_handle, 1);

    try std.testing.expectEqual(@as(usize, 1), manager.destConnections(realm_a, 1).count());
    try std.testing.expectEqual(@as(usize, 1), manager.destConnections(realm_b, 1).count());
    try std.testing.expect(destChainHas(&manager, realm_a, 1, in_a_handle));
    try std.testing.expect(!destChainHas(&manager, realm_a, 1, in_b_handle));
    try std.testing.expect(destChainHas(&manager, realm_b, 1, in_b_handle));
    try std.testing.expect(!destChainHas(&manager, realm_b, 1, in_a_handle));

    // 第三个 realm 里这个号码根本不存在，不会回落到任何人。
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(8, 1).count());

    // 摘掉一个 realm 的连接不影响另一个（回移删除必须按整键比较）。
    manager.removeSession(handleOf(&manager, &in_a));
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(realm_a, 1).count());
    try std.testing.expectEqual(@as(usize, 1), manager.destConnections(realm_b, 1).count());
}

test "a ConnToken locates exactly one connection and expires with its slot" {
    // kick_off 的定位基础：token 必须只命中它签发时的那条连接。
    var manager = try testManager(2);
    defer manager.deinit();

    const first = testTransport(0x1000);
    _ = try manager.addSession(first, test_realm);

    const first_handle = handleOf(&manager, &first);
    const token = manager.tokenFor(first_handle).?;
    try std.testing.expectEqual(test_node, token.node_id);
    try std.testing.expectEqual(test_worker, token.worker_id);
    try std.testing.expect(first_handle.eql(manager.byToken(token).?.session_handle));

    // 线格式往返：后端只原样存回一个大端 u128。
    try std.testing.expectEqual(token, ConnToken.decode(token.encode()));

    // 连接关掉后 token 立刻失效。
    manager.removeSession(handleOf(&manager, &first));
    try std.testing.expect(manager.byToken(token) == null);

    // 关键回归：槽位被复用后旧 token 不能命中新占用者，否则就是"踢错人"。
    const reused = testTransport(0x2000);
    _ = try manager.addSession(reused, test_realm);
    const reused_handle = handleOf(&manager, &reused);
    const fresh = manager.tokenFor(reused_handle).?;
    try std.testing.expectEqual(token.slot, fresh.slot);
    try std.testing.expect(fresh.generation != token.generation);
    try std.testing.expect(manager.byToken(token) == null);
    try std.testing.expect(reused_handle.eql(manager.byToken(fresh).?.session_handle));

    // 指向别的节点/Worker，或越界的槽位，一律不在本地解析。
    var elsewhere = fresh;
    elsewhere.node_id = test_node + 1;
    try std.testing.expect(manager.byToken(elsewhere) == null);
    elsewhere = fresh;
    elsewhere.worker_id = test_worker + 1;
    try std.testing.expect(manager.byToken(elsewhere) == null);
    elsewhere = fresh;
    elsewhere.slot = 99;
    try std.testing.expect(manager.byToken(elsewhere) == null);
}

test "slot reuse past the wire generation width invalidates old handles and tokens only" {
    const t = std.testing;
    var manager = try testManager(2);
    defer manager.deinit();
    const sibling = (try manager.addSession(testTransport(0x1000), test_realm)).session_handle;
    const sibling_token = manager.tokenFor(sibling).?;
    const transport = testTransport(0x2000);
    const first = (try manager.addSession(transport, test_realm)).session_handle;
    const old = manager.tokenFor(first).?;
    var current = first;
    for (0..1 << @bitSizeOf(@TypeOf(old.generation))) |_| {
        manager.removeSession(current);
        current = (try manager.addSession(transport, test_realm)).session_handle;
    }
    const latest = manager.tokenFor(current).?;
    try t.expectEqual(first.slot, current.slot);
    try t.expectEqual(old.generation, latest.generation);
    try t.expect(!first.eql(current));
    try t.expect(manager.getByHandle(first) == null);
    try t.expect(manager.byToken(old) == null);
    try t.expect(current.eql(manager.byToken(latest).?.session_handle));
    try t.expect(sibling.eql(manager.byToken(sibling_token).?.session_handle));
    try t.expectEqual(16, @sizeOf(ConnToken));
}

test "a ConnToken from a previous process incarnation never locates a new connection" {
    var previous = try testManager(1);
    defer previous.deinit();
    var current = try testManager(1);
    defer current.deinit();

    // 固定成不同值，让回归测试确定而不依赖随机碰撞概率。
    previous.incarnation = 0x1111_2222_3333_4444;
    current.incarnation = 0x5555_6666_7777_8888;

    const old_connection = testTransport(0x1000);
    const new_connection = testTransport(0x2000);
    _ = try previous.addSession(old_connection, test_realm);
    _ = try current.addSession(new_connection, test_realm);

    const old_token = previous.tokenFor(handleOf(&previous, &old_connection)).?;
    const new_handle = handleOf(&current, &new_connection);
    const new_token = current.tokenFor(new_handle).?;

    // node/worker/slot/generation 在重启后可以完全相同，incarnation 仍保证隔离。
    try std.testing.expectEqual(old_token.node_id, new_token.node_id);
    try std.testing.expectEqual(old_token.worker_id, new_token.worker_id);
    try std.testing.expectEqual(old_token.slot, new_token.slot);
    try std.testing.expectEqual(old_token.generation, new_token.generation);
    try std.testing.expect(old_token.incarnation != new_token.incarnation);
    try std.testing.expect(current.byToken(old_token) == null);
    try std.testing.expect(new_handle.eql(current.byToken(new_token).?.session_handle));
}

test "admission needs both a successful auth and a live TTL" {
    var ctx = ConnectionContext.init(
        std.testing.allocator,
        .{ .slot = 0, .generation = 1 },
        quic.session.init(@ptrFromInt(0x1000)),
        test_realm,
    );
    defer ctx.deinit();

    // 没认证过：任何时刻都不放行。
    try std.testing.expect(!ctx.isAdmitted(0));

    ctx.authenticated = true;
    // TTL 为 0 表示不过期。
    try std.testing.expect(ctx.isAdmitted(std.math.maxInt(u64)));

    ctx.auth_expires_at = 1_000;
    try std.testing.expect(ctx.isAdmitted(999));
    // 边界即失效：expires_at 那一刻已经不算有效。
    try std.testing.expect(!ctx.isAdmitted(1_000));
    try std.testing.expect(!ctx.isAdmitted(1_001));
}

test "a noisy realm is refused before it starves the others" {
    // §12.4 的吵闹邻居：池是每 Worker 全局的，没有按 realm 的公平上限时，
    // 一个接入方能把 max_connections 吃干，其他所有接入方一起连不上。
    var manager = try testManager(10);
    defer manager.deinit();

    var handles: [10]TransportSession = undefined;
    for (&handles, 0..) |*handle, i| handle.* = testTransport(0x1000 + i * 0x100);

    const high: RealmId = 1024;
    // 高编号是唯一活跃 realm 时，可超过水位线。留出一条尚未入组的连接。
    var taken: usize = 0;
    while (taken < 8) : (taken += 1) _ = try manager.addSession(handles[taken], high);

    // 7 条连接各占 8 个组播成员边，合计 56/80，恰好达到边池水位线。
    for (handles[0..7]) |*conn| {
        for (1..max_groups_per_connection + 1) |group_id| {
            try manager.joinGroup(handleOf(&manager, conn), group_id);
        }
    }
    try std.testing.expectEqual(@as(u32, 8), manager.conn_quota.count(high));
    try std.testing.expectEqual(@as(u32, 56), manager.groups.quota.count(high));

    // realm 2 进入后，连接份额降为 5，成员边份额降为 40。
    const newcomer = try manager.addSession(handles[8], 2);
    try manager.joinGroup(newcomer.session_handle, 1);

    // 两个池都还有空位：拒绝必须来自 realm 配额，不能被池满或单连接组数上限掩盖。
    try std.testing.expectError(
        ConnectionManager.Error.RealmQuotaExceeded,
        manager.addSession(handles[9], high),
    );
    try std.testing.expectError(
        ConnectionManager.Error.RealmQuotaExceeded,
        manager.joinGroup(handleOf(&manager, &handles[7]), 1),
    );
    try std.testing.expectEqual(@as(usize, 9), manager.count());
    try std.testing.expectEqual(@as(usize, 57), manager.groups.quota.total);
    _ = try manager.addSession(handles[9], 2);
    try manager.joinGroup(newcomer.session_handle, 2);

    // 连接关闭同时归还会话与成员边，包括高编号的所有占用。
    for (&handles) |*conn| manager.removeSession(handleOf(&manager, conn));
    try std.testing.expectEqual(@as(usize, 0), manager.count());
    try std.testing.expectEqual(@as(usize, 0), manager.conn_quota.total);
    try std.testing.expectEqual(@as(usize, 0), manager.groups.quota.total);
    try std.testing.expectEqual(@as(usize, 0), manager.conn_quota.active_realms);
    try std.testing.expectEqual(@as(usize, 0), manager.groups.quota.active_realms);
    try std.testing.expectEqual(@as(u32, 0), manager.conn_quota.count(high));
    try std.testing.expectEqual(@as(u32, 0), manager.groups.quota.count(high));
}

test "quota counters return to zero after a churn cycle" {
    // 这条钉住的是最难查的那类故障：漏掉一条归还路径 → 某个 realm 的配额被永久蚕食 →
    // "这家接入方过几天就连不上了"。所以计数必须与槽位/边的取还严格配对。
    var manager = try testManager(4);
    defer manager.deinit();

    var round: usize = 0;
    while (round < 3) : (round += 1) {
        var conns: [4]TransportSession = undefined;
        for (&conns, 0..) |*conn, i| {
            conn.* = testTransport(0x1000 + i * 0x100);
            _ = try manager.addSession(conn.*, @intCast(i + 1));
            // 顺手也占几条组播成员边，一起验证它们的归还。
            const handle = handleOf(&manager, conn);
            try manager.joinGroup(handle, 100 + i);
            try manager.joinGroup(handle, 200 + i);
        }
        // remove 会连带 leaveAllGroups，两个配额都该被还干净。
        for (&conns) |*conn| manager.removeSession(handleOf(&manager, conn));
    }

    try std.testing.expectEqual(@as(usize, 0), manager.conn_quota.total);
    try std.testing.expectEqual(@as(usize, 0), manager.conn_quota.active_realms);
    try std.testing.expectEqual(@as(usize, 0), manager.groups.quota.total);
    try std.testing.expectEqual(@as(usize, 0), manager.groups.quota.active_realms);
    try std.testing.expectEqual(@as(usize, 0), manager.live);
}

test "a connection can belong to several groups and a group to several connections" {
    var manager = try testManager(4);
    defer manager.deinit();

    const phone = testTransport(0x1000);
    const desktop = testTransport(0x2000);
    _ = try manager.addSession(phone, test_realm);
    _ = try manager.addSession(desktop, test_realm);

    // 一条连接进两个组（一个协作文档 + 一个游戏房间），一个组有两条连接。
    const phone_handle = handleOf(&manager, &phone);
    const desktop_handle = handleOf(&manager, &desktop);
    try manager.joinGroup(phone_handle, 100);
    try manager.joinGroup(phone_handle, 200);
    try manager.joinGroup(desktop_handle, 100);

    try std.testing.expectEqual(@as(usize, 2), manager.groupConnections(test_realm, 100).count());
    try std.testing.expectEqual(@as(usize, 1), manager.groupConnections(test_realm, 200).count());

    // 重复加入必须幂等：后端重发 join 不该让同一条连接在组里出现两次
    // （否则一次扇出会给它投两遍）。
    try manager.joinGroup(phone_handle, 100);
    try std.testing.expectEqual(@as(usize, 2), manager.groupConnections(test_realm, 100).count());

    // 退一个组不影响另一个组，也不影响同组的其他连接。
    manager.leaveGroup(phone_handle, 100);
    try std.testing.expectEqual(@as(usize, 1), manager.groupConnections(test_realm, 100).count());
    try std.testing.expectEqual(@as(usize, 1), manager.groupConnections(test_realm, 200).count());
    var remaining = manager.groupConnections(test_realm, 100);
    try std.testing.expect(desktop_handle.eql(remaining.next().?.session_handle));
}

test "closing a connection leaves every group it was in" {
    // 关键回归：残留的成员边会让扇出遍历到一个已经归还的槽位，
    // 也就是把消息写给一条不存在的连接。
    var manager = try testManager(2);
    defer manager.deinit();

    const conn = testTransport(0x1000);
    _ = try manager.addSession(conn, test_realm);
    const handle = handleOf(&manager, &conn);
    try manager.joinGroup(handle, 1);
    try manager.joinGroup(handle, 2);
    try manager.joinGroup(handle, 3);

    manager.removeSession(handleOf(&manager, &conn));
    try std.testing.expectEqual(@as(usize, 0), manager.groupConnections(test_realm, 1).count());
    try std.testing.expectEqual(@as(usize, 0), manager.groupConnections(test_realm, 2).count());
    try std.testing.expectEqual(@as(usize, 0), manager.groupConnections(test_realm, 3).count());

    // 边池必须真的还回来了，否则连接反复建立/关闭会把它耗干。
    const again = testTransport(0x3000);
    _ = try manager.addSession(again, test_realm);
    var i: u64 = 0;
    const again_handle = handleOf(&manager, &again);
    while (i < max_groups_per_connection) : (i += 1) try manager.joinGroup(again_handle, i + 1);
}

test "groups are isolated per realm" {
    // 组标识由各接入方自己发号，两家都从 1 开始是常态。只用 group_id 做键，
    // A 的一次组播就会同时投给 B 的同号组——跨 realm 消息泄露。
    var manager = try testManager(2);
    defer manager.deinit();

    const in_a = testTransport(0x1000);
    const in_b = testTransport(0x2000);
    _ = try manager.addSession(in_a, 7);
    _ = try manager.addSession(in_b, 9);

    const in_a_handle = handleOf(&manager, &in_a);
    const in_b_handle = handleOf(&manager, &in_b);
    try manager.joinGroup(in_a_handle, 1);
    try manager.joinGroup(in_b_handle, 1);

    try std.testing.expectEqual(@as(usize, 1), manager.groupConnections(7, 1).count());
    try std.testing.expectEqual(@as(usize, 1), manager.groupConnections(9, 1).count());
    var in_realm_7 = manager.groupConnections(7, 1);
    var in_realm_9 = manager.groupConnections(9, 1);
    try std.testing.expect(in_a_handle.eql(in_realm_7.next().?.session_handle));
    try std.testing.expect(in_b_handle.eql(in_realm_9.next().?.session_handle));
}

test "the membership edge pool has a hard ceiling per connection" {
    // A second slot keeps the shared edge pool below capacity.
    var manager = try testManager(2);
    defer manager.deinit();

    const conn = testTransport(0x1000);
    _ = try manager.addSession(conn, test_realm);

    var i: u64 = 0;
    const handle = handleOf(&manager, &conn);
    while (i < max_groups_per_connection) : (i += 1) try manager.joinGroup(handle, i + 1);
    // 超限必须明确拒绝而不是静默无操作：静默会表现成"某些人收不到这个组的广播"。
    try std.testing.expectError(
        ConnectionManager.Error.TooManyGroupMemberships,
        manager.joinGroup(handle, max_groups_per_connection + 1),
    );
    try manager.joinGroup(handle, 1); // Idempotent even at the limit.
    manager.leaveGroup(handle, 1);
    try manager.joinGroup(handle, max_groups_per_connection + 1);
    try std.testing.expectEqual(@as(usize, max_groups_per_connection), manager.groups.quota.total);
}

test "group membership is queryable per connection, and scoped by realm" {
    // `bind_channel` 的授权就靠这一问（设计文档 §6.1）：客户端能往哪个组发状态包，
    // 判据是后端**已经**把它放进了那个组。
    var manager = try testManager(2);
    defer manager.deinit();

    const mine = testTransport(0x1000);
    const theirs = testTransport(0x2000);
    _ = try manager.addSession(mine, test_realm);
    _ = try manager.addSession(theirs, test_realm + 1);

    const mine_handle = handleOf(&manager, &mine);
    const theirs_handle = handleOf(&manager, &theirs);
    try manager.joinGroup(mine_handle, 100);

    try std.testing.expect(manager.isGroupMember(mine_handle, 100));
    try std.testing.expect(!manager.isGroupMember(mine_handle, 200));
    // 同号的组在别的 realm 里是另一个组——否则绑定就是一条跨 realm 的通路。
    try std.testing.expect(!manager.isGroupMember(theirs_handle, 100));
    // 0 号组不存在；不认识的连接也一律 false。
    try std.testing.expect(!manager.isGroupMember(mine_handle, 0));
    try std.testing.expect(!manager.isGroupMember(.{ .slot = 99, .generation = 1 }, 100));

    manager.leaveGroup(mine_handle, 100);
    try std.testing.expect(!manager.isGroupMember(mine_handle, 100));
}

test "the datagram channel table maps both ways and is cleared on revocation" {
    var manager = try testManager(1);
    defer manager.deinit();

    const conn = testTransport(0x1000);
    const ctx = try manager.addSession(conn, test_realm);

    ctx.bindChannel(0, 100);
    ctx.bindChannel(3, 200);

    // 上行方向：通道号 → 组。
    try std.testing.expectEqual(@as(u64, 100), ctx.channelGroup(0).?);
    try std.testing.expectEqual(@as(u64, 200), ctx.channelGroup(3).?);
    try std.testing.expect(ctx.channelGroup(1) == null);

    // 下行方向：组 → 这条连接自己的通道号。两个方向都要有，因为通道号是连接本地的
    // 资源——不同成员完全可以给同一个组绑不同的号。
    try std.testing.expectEqual(@as(u8, 0), ctx.channelFor(100).?);
    try std.testing.expectEqual(@as(u8, 3), ctx.channelFor(200).?);
    try std.testing.expect(ctx.channelFor(300) == null);
    try std.testing.expect(ctx.channelFor(0) == null);

    // 重绑同一个号即覆盖：客户端换房间时重用通道号是正常操作。
    ctx.bindChannel(0, 400);
    try std.testing.expectEqual(@as(u64, 400), ctx.channelGroup(0).?);
    try std.testing.expect(ctx.channelFor(100) == null);

    // 越界的通道号既写不进也读不出——解码期已经拦过一道，这里是第二道。
    ctx.bindChannel(@intCast(protocol.datagram.max_channels), 500);
    try std.testing.expect(ctx.channelFor(500) == null);

    ctx.unbindChannel(3);
    try std.testing.expect(ctx.channelGroup(3) == null);

    // 吊销准入时必须清空：热路径上没有授权查找，所以权限消失只能落在这张表上。
    ctx.clearChannels();
    try std.testing.expect(ctx.channelGroup(0) == null);
    try std.testing.expect(ctx.channelFor(400) == null);
}

test "leaving a group clears only that group's channel bindings" {
    var manager = try testManager(2);
    defer manager.deinit();
    const conn = testTransport(0x1000);
    const ctx = try manager.addSession(conn, test_realm);
    const handle = ctx.session_handle;
    try manager.joinGroup(handle, 111);
    try manager.joinGroup(handle, 222);
    ctx.bindChannel(0, 111);
    ctx.bindChannel(1, 222);
    ctx.bindChannel(2, 111);
    manager.leaveGroup(handle, 111);
    try std.testing.expect(ctx.channelGroup(0) == null);
    try std.testing.expect(ctx.channelGroup(2) == null);
    try std.testing.expectEqual(@as(u64, 222), ctx.channelGroup(1).?);
    try std.testing.expect(manager.isGroupMember(handle, 222));
    try std.testing.expectEqual(@as(usize, 1), manager.groups.quota.total);
}

test "callback keys cannot steal an existing session or occupy a slot twice" {
    var manager = try testManager(2);
    defer manager.deinit();
    const transport = testTransport(0x1000);
    const original = (try manager.addSession(transport, test_realm)).session_handle;
    try std.testing.expectError(error.InvalidCallbackKey, manager.addSession(transport, 7));
    var invalid = transport;
    invalid.callback_key = 0;
    try std.testing.expectError(error.InvalidCallbackKey, manager.addSession(invalid, 7));
    try std.testing.expectEqual(@as(usize, 1), manager.count());
    try std.testing.expect(handleOf(&manager, &transport).eql(original));
    manager.removeSession(original);
    const replacement = try manager.addSession(transport, 7);
    manager.removeSession(original);
    try std.testing.expect(handleOf(&manager, &transport).eql(replacement.session_handle));
}
