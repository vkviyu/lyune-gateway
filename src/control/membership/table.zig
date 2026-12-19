//! 成员视图。SWIM 线程负责写，数据面通过每个槽位的序列锁读取一致快照。
const std = @import("std");
const net = @import("../../foundation/mod.zig").net;

/// 节点标识。集群内唯一、静态配置分配（见设计文档 §4.2），同时被编码进 CID v1。
pub const NodeId = u16;

/// 0 保留为非法值：CID 中 node_id 为 0 说明布局损坏，配置中为 0 说明未正确配置。
pub const invalid_node_id: NodeId = 0;

/// 成员状态机。合并规则见 events.zig decide：
/// incarnation 高者胜；同 incarnation 时 left > dead > suspect > alive。
pub const NodeStatus = enum(u8) {
    /// 正常存活，可作为转发目标。
    alive = 0,
    /// 疑似故障（探测超时）。仍然转发——宁可多转一跳，不误杀活节点的连接。
    suspect = 1,
    /// 确认死亡（suspicion 超时未被反驳）。迷路包不再转发给它。
    dead = 2,
    /// 主动优雅下线（drain 广播）。与 dead 的区别：不经过 suspicion 流程。
    left = 3,
};

/// 成员表中一条成员的完整快照（按值拷贝返回，读取方拿到的是一致性副本）。
pub const Member = struct {
    node_id: NodeId,
    /// gossip 通告地址；转发层复用其 IP 并替换为集群统一的 forward_port。
    address: net.Address,
    status: NodeStatus,
    /// SWIM incarnation：节点每次反驳对自己的怀疑时递增，是消息新旧比较的依据。
    incarnation: u32,

    /// 该成员当前是否可作为迷路包转发目标（alive/suspect 都转发，见设计文档 §6.4）。
    pub fn isForwardable(self: Member) bool {
        return self.status == .alive or self.status == .suspect;
    }
};

/// 成员状态变更监听器（vtable 类型擦除，风格同 foundation.resolver.Resolver）。
/// 回调在 SWIM 协议线程内同步执行，实现方不得阻塞。
pub const EventListener = struct {
    ptr: *anyopaque,
    onUpdateFn: *const fn (ptr: *anyopaque, member: Member) void,

    /// 在 SWIM 协议线程同步通知一次已接受的成员变化；实现不得阻塞或回入状态机。
    pub fn onUpdate(self: EventListener, member: Member) void {
        self.onUpdateFn(self.ptr, member);
    }
};

/// 成员表：集群成员视图的唯一权威存储，也是上层依赖的「MembershipView」实现。
///
/// 存储用 node_id 直接索引的定长槽位数组（node_id 必须 < max_nodes），
/// 读侧 lookup 是转发热路径，每包一次，因此用 per-slot seqlock 实现零锁读：
/// 写入前把版本号置为奇数、写完置回偶数；读取方前后各读一次版本号，
/// 不一致或为奇数则重试。写侧只有单个 SWIM 线程，seqlock 无写写竞争。
pub const Table = struct {
    allocator: std.mem.Allocator,
    slots: []Slot,
    /// 已占用槽位数（含 dead/left），只由写线程维护/读取。
    used_count: u16 = 0,
    /// alive + suspect 的成员数，用于 log2 缩放与探测轮转，只由写线程维护/读取。
    active_count: u16 = 0,

    // A reader may be descheduled for any number of updates. Do not copy a
    // concurrently written tagged union or assume the writer cannot lap it.
    // Keep every shared word atomic, including the payload. The tagged address
    // is constructed only from a local snapshot with a stable even sequence.
    const Slot = struct {
        const Word = std.atomic.Value(u64);
        sequence: Word = .init(0),
        payload: [4]Word = @splat(.init(0)),

        const Header = packed struct(u64) {
            incarnation: u32,
            port: u16,
            status: NodeStatus,
            ipv6: bool,
            reserved: u7 = 0,
        };

        // In-process storage only. No wire layout or host byte order is exposed.
        fn encode(member: Member) [4]u64 {
            const header: Header = .{
                .incarnation = member.incarnation,
                .port = net.addressPort(member.address),
                .status = member.status,
                .ipv6 = member.address == .ip6,
            };
            return switch (member.address) {
                .ip4 => |addr| .{ @bitCast(header), @as(u32, @bitCast(addr.bytes)), 0, 0 },
                .ip6 => |addr| blk: {
                    const address: [2]u64 = @bitCast(addr.bytes);
                    const scope = [2]u32{ addr.flow, addr.interface.index };
                    break :blk .{ @bitCast(header), address[0], address[1], @bitCast(scope) };
                },
            };
        }

        fn decode(node_id: NodeId, words: [4]u64) Member {
            const header: Header = @bitCast(words[0]);
            const scope: [2]u32 = @bitCast(words[3]);
            const address: net.Address = if (header.ipv6)
                .{ .ip6 = .{
                    .bytes = @bitCast([2]u64{ words[1], words[2] }),
                    .port = header.port,
                    .flow = scope[0],
                    .interface = .{ .index = scope[1] },
                } }
            else
                net.initIp4(@bitCast(@as(u32, @truncate(words[1]))), header.port);
            return .{
                .node_id = node_id,
                .address = address,
                .status = header.status,
                .incarnation = header.incarnation,
            };
        }

        fn load(self: *const Slot, comptime order: std.builtin.AtomicOrder) [4]u64 {
            var local: [4]u64 = undefined;
            inline for (&self.payload, 0..) |*word, i| local[i] = word.load(order);
            return local;
        }

        fn publish(self: *Slot, member: Member) void {
            const words = encode(member);
            const current = self.sequence.load(.monotonic);
            const next = current +% 2;
            self.sequence.store(current +% 1, .seq_cst);
            inline for (&self.payload, words) |*word, value| word.store(value, .seq_cst);
            self.sequence.store(if (next == 0) 2 else next, .seq_cst);
        }
    };

    /// upsert 的结果，供调用方决定是否通知监听器/重新 gossip。
    pub const UpsertResult = enum { inserted, updated };

    /// 分配按 node_id 直接索引的固定容量成员表。
    pub fn init(allocator: std.mem.Allocator, max_nodes: u16) !Table {
        if (max_nodes == 0) return error.InvalidMaxNodes;
        const slots = try allocator.alloc(Slot, max_nodes);
        for (slots) |*slot| slot.* = .{};
        return .{ .allocator = allocator, .slots = slots };
    }

    /// 释放全部槽位；调用前必须停止唯一写线程和并发读者。
    pub fn deinit(self: *Table) void {
        self.allocator.free(self.slots);
        self.* = undefined;
    }

    /// 容量上限（node_id 必须小于此值）。
    pub fn capacity(self: *const Table) u16 {
        return @intCast(self.slots.len);
    }

    /// Any thread may read one coherent member. Sequence zero denotes an unused
    /// slot. Sequential consistency orders the payload between both version reads.
    pub fn lookup(self: *const Table, node_id: NodeId) ?Member {
        if (node_id == invalid_node_id or node_id >= self.slots.len) return null;
        const slot = &self.slots[node_id];
        while (true) {
            const first = slot.sequence.load(.seq_cst);
            if (first == 0) return null;
            if (first & 1 == 0) {
                const words = slot.load(.seq_cst);
                if (slot.sequence.load(.seq_cst) == first) return Slot.decode(node_id, words);
            }
            std.atomic.spinLoopHint();
        }
    }

    /// Owner thread only. No writer can overlap this call.
    pub fn get(self: *const Table, node_id: NodeId) ?Member {
        if (node_id == invalid_node_id or node_id >= self.slots.len) return null;
        const slot = &self.slots[node_id];
        if (slot.sequence.load(.monotonic) == 0) return null;
        return Slot.decode(node_id, slot.load(.monotonic));
    }

    /// 【写侧，仅 SWIM 线程】插入或更新一条成员记录。
    /// 只负责存储与计数，状态迁移的合法性由调用方（events.zig 合并规则）保证。
    pub fn upsert(self: *Table, member: Member) !UpsertResult {
        if (member.node_id == invalid_node_id) return error.InvalidNodeId;
        if (member.node_id >= self.slots.len) return error.NodeIdOutOfRange;
        const slot = &self.slots[member.node_id];
        const current = self.get(member.node_id);
        const inserted = current == null;
        const was_active = if (current) |existing| existing.isForwardable() else false;
        const now_active = member.isForwardable();
        slot.publish(member);

        if (inserted) self.used_count += 1;
        if (was_active and !now_active) self.active_count -= 1;
        if (!was_active and now_active) self.active_count += 1;
        return if (inserted) .inserted else .updated;
    }

    /// 【写侧，仅 SWIM 线程】遍历所有已占用槽位。
    pub fn iterator(self: *const Table) Iterator {
        return .{ .table = self };
    }

    /// 单写协议线程使用的成员遍历器；不提供并发读快照语义，数据面应使用 lookup/snapshot。
    pub const Iterator = struct {
        table: *const Table,
        next_id: usize = 0,

        /// 返回下一条已占用成员记录，遍历结束返回 null。
        pub fn next(self: *Iterator) ?Member {
            while (self.next_id < self.table.slots.len) {
                const id: NodeId = @intCast(self.next_id);
                self.next_id += 1;
                if (self.table.get(id)) |member| return member;
            }
            return null;
        }
    };

    /// 【读侧，任意线程】全量快照（诊断/管理接口用），调用方负责释放返回的切片。
    pub fn snapshot(self: *const Table, allocator: std.mem.Allocator) ![]Member {
        var list: std.ArrayList(Member) = .empty;
        errdefer list.deinit(allocator);
        for (0..self.slots.len) |id| {
            if (self.lookup(@intCast(id))) |member| try list.append(allocator, member);
        }
        return list.toOwnedSlice(allocator);
    }
};

test {
    @import("std").testing.refAllDecls(@This());
}

test "table lookup/upsert roundtrip and counts" {
    var table = try Table.init(std.testing.allocator, 16);
    defer table.deinit();

    const addr = net.initIp4(.{ 10, 0, 0, 1 }, 7946);
    try std.testing.expect(table.lookup(3) == null);

    try std.testing.expectEqual(Table.UpsertResult.inserted, try table.upsert(.{
        .node_id = 3,
        .address = addr,
        .status = .alive,
        .incarnation = 0,
    }));
    try std.testing.expectEqual(@as(u16, 1), table.used_count);
    try std.testing.expectEqual(@as(u16, 1), table.active_count);

    const member = table.lookup(3).?;
    try std.testing.expectEqual(NodeStatus.alive, member.status);
    try std.testing.expect(member.isForwardable());

    // 转为 dead：active_count 归零，used_count 不变，不再可转发。
    try std.testing.expectEqual(Table.UpsertResult.updated, try table.upsert(.{
        .node_id = 3,
        .address = addr,
        .status = .dead,
        .incarnation = 1,
    }));
    try std.testing.expectEqual(@as(u16, 1), table.used_count);
    try std.testing.expectEqual(@as(u16, 0), table.active_count);
    try std.testing.expect(!table.lookup(3).?.isForwardable());
}

test "table rejects invalid node ids" {
    var table = try Table.init(std.testing.allocator, 4);
    defer table.deinit();
    const addr = net.initIp4(.{ 10, 0, 0, 1 }, 7946);

    try std.testing.expectError(error.InvalidNodeId, table.upsert(.{ .node_id = 0, .address = addr, .status = .alive, .incarnation = 0 }));
    try std.testing.expectError(error.NodeIdOutOfRange, table.upsert(.{ .node_id = 4, .address = addr, .status = .alive, .incarnation = 0 }));
    try std.testing.expect(table.lookup(0) == null);
    try std.testing.expect(table.lookup(9999) == null);
}

fn sampleMember(counter: u32) Member {
    const tag: u8 = @truncate(counter);
    var address = if (counter & 1 == 0)
        net.initIp4(.{ 10, 0, tag, tag }, @truncate(counter))
    else
        net.initIp6(@splat(tag), @truncate(counter));
    if (address == .ip6) {
        address.ip6.flow = counter ^ 0x5555;
        address.ip6.interface.index = counter ^ 0xaaaa;
    }
    return .{
        .node_id = 1,
        .address = address,
        .status = @enumFromInt(@as(u2, @truncate(counter >> 1))),
        .incarnation = counter,
    };
}

test "member publication preserves IPv4 and scoped IPv6 even when sequence wraps" {
    var table = try Table.init(std.testing.allocator, 4);
    defer table.deinit();
    _ = try table.upsert(sampleMember(1));
    table.slots[1].sequence.store(std.math.maxInt(u64) - 1, .monotonic);
    for (0..8) |i| {
        const value = sampleMember(@intCast(i + 70000));
        _ = try table.upsert(value);
        try std.testing.expectEqualDeep(value, table.lookup(1).?);
        try std.testing.expectEqualDeep(value, table.get(1).?);
    }
}

test "lookup returns self-consistent snapshots under concurrent writes" {
    var table = try Table.init(std.testing.allocator, 4);
    defer table.deinit();
    _ = try table.upsert(sampleMember(0));

    const Writer = struct {
        table: *Table,
        stop: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            var counter: u32 = 1;
            while (!self.stop.load(.acquire)) : (counter +%= 1) {
                _ = self.table.upsert(sampleMember(counter)) catch unreachable;
            }
        }
    };

    var writer: Writer = .{ .table = &table };
    const thread = try std.Thread.spawn(.{}, Writer.run, .{&writer});
    defer {
        writer.stop.store(true, .release);
        thread.join();
    }

    for (0..200_000) |_| {
        const member = table.lookup(1) orelse return error.LostPublication;
        try std.testing.expectEqualDeep(sampleMember(member.incarnation), member);
    }
}
