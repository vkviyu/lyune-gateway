//! Worker 共享的后端接收内存。每个副本仅持有自己的 FIFO 队头和队尾。
//! 入队按整个回调预检容量，出队只转移槽位的借用权，release 时才归还容量。
const std = @import("std");

const foundation = @import("../foundation/mod.zig");
const StreamHandle = @import("transport.zig").StreamHandle;
const RecvKind = @import("transport.zig").RecvKind;

const RealmId = foundation.realm.RealmId;

/// 单个接收槽位的字节容量。
///
/// picoquic 一次流数据回调通常只带来几 KB；超过槽位容量的分片会被拆到多个槽位，
/// 顺序不变、语义不变（后端响应对网关就是一条字节流）。
pub const slot_bytes: usize = 2048;

// 数据池耗尽后仍要能交付终止事件。只预留元数据，与普通槽位共用 FIFO；
// 同一副本不能占满整个 Worker 的通知空间。
const control_reserve = 4096;
const control_reserve_per_conn = 256;

/// 一个接收槽位：数据本体在 arena 的字节缓冲里，槽位只记长度与流语义。
const Slot = struct {
    stream_id: StreamHandle = 0,
    len: u32 = 0,
    is_fin: bool = false,
    kind: RecvKind = .data,
    /// 这一格算在哪个 realm 头上。
    ///
    /// 取自入队时队列的 realm，一直留到归还为止。存在槽位上而不是靠调用方回忆：
    /// 归还只有一个入口（`releaseRecvImpl` → `release(index)`），那里手里只有下标。
    /// 让它去反查"这个下标属于哪条连接"就得多一张表，而且一旦反查失败就是一次
    /// 永久漏还——症状是这个 realm 的接收份额被慢慢蚕食掉。
    realm: RealmId = 0,
    /// 空闲链表或某条连接的待取队列里的下一个槽位。
    next: ?u32 = null,
};

/// 一条连接在共享池上的待取队列。
///
/// 存储共享，**队列不共享**：每条连接一个 FIFO，因此字节序与归属都还是按连接算的
/// ——这是"只共享设施、不共享所有权"落到数据结构上的样子。
pub const SlotList = struct {
    head: ?u32 = null,
    tail: ?u32 = null,
    /// 队列总长度及其中仅占用预留元数据的事件数。
    count: usize = 0,
    reserved: usize = 0,
    /// 这条队列属于哪个 realm；建队列时定死，之后不变。
    ///
    /// 一条后端连接归一个 `DirectTransport`，而 transport 的注册键是
    /// `ScopedRoute(realm, group, route_key)`——所以一条队列里绝不会混两个 realm。
    /// 把 realm 钉在队列上（而不是让 `enqueue` 每次传一个参数）意味着调用点没有
    /// 传错的机会。
    realm: RealmId = 0,
};

/// 共享接收槽位池。
pub const SlotArena = struct {
    slots: []Slot,
    buffers: []u8,
    free_head: ?u32,
    free_count: usize,
    max_per_conn: usize,
    /// slots[capacity()..] 没有字节缓冲，独立于数据配额和空闲链表。
    control_head: ?u32,
    control_used: usize = 0,
    /// 槽位池的按 realm 公平上限（见 foundation/quota.zig）。
    ///
    /// `max_per_conn` 只按连接算，挡不住"一个 realm 开一百条后端连接"：
    /// 100 × 256 槽位远超整池 4096，于是 A 的响应把 B 的挤光（设计文档 §12.4）。
    quota: foundation.quota.Quota,

    pub fn init(allocator: std.mem.Allocator, count: usize, max_per_conn: usize) !SlotArena {
        const effective = @max(count, 1);
        if (effective > std.math.maxInt(u32) - control_reserve) return error.OutOfMemory;
        const slots = try allocator.alloc(Slot, effective + control_reserve);
        errdefer allocator.free(slots);
        const buffers = try allocator.alloc(u8, effective * slot_bytes);
        errdefer allocator.free(buffers);
        var quota = try foundation.quota.Quota.init(
            allocator,
            effective,
            foundation.quota.default_watermark_percent,
        );
        errdefer quota.deinit(allocator);

        for (slots, 0..) |*slot, i| {
            slot.* = .{ .next = if (i + 1 == effective or i + 1 == slots.len) null else @intCast(i + 1) };
        }
        return .{
            .slots = slots,
            .buffers = buffers,
            .free_head = 0,
            .free_count = effective,
            .control_head = @intCast(effective),
            .max_per_conn = @max(@min(max_per_conn, effective), 1),
            .quota = quota,
        };
    }

    pub fn deinit(self: *SlotArena, allocator: std.mem.Allocator) void {
        allocator.free(self.slots);
        allocator.free(self.buffers);
        self.quota.deinit(allocator);
    }

    fn slotBytes(self: *SlotArena, index: u32) []u8 {
        const start = @as(usize, index) * slot_bytes;
        return self.buffers[start .. start + slot_bytes];
    }

    /// 取一格并记账。计数与取格贴在同一个函数里，理由见 foundation/quota.zig。
    fn take(self: *SlotArena, realm: RealmId) u32 {
        const index = self.free_head.?;
        self.free_head = self.slots[index].next;
        self.free_count -= 1;
        self.slots[index].next = null;
        self.slots[index].realm = realm;
        self.quota.acquire(realm);
        return index;
    }

    /// 把一次回调带来的分片拷进池，必要时拆成多个槽位。
    ///
    /// 容量不足时**整段拒绝**并返回 false：只入一半会让上层拿到被截断的字节流，
    /// 那是静默数据损坏，比明确失败糟得多。判据有三条——共享池的剩余量、本连接
    /// 自己的公平上限、以及本 realm 在争用时的公平份额。
    ///
    /// realm 份额只在整段入队之前判一次，因此一段多槽位的分片可以略微越过份额。
    /// 这是有意的：为了守住一个整数把一条可靠流截断，代价远大于超出的那几格。
    pub fn enqueue(self: *SlotArena, list: *SlotList, stream_id: StreamHandle, data: []const u8, is_fin: bool) bool {
        return self.enqueueEvent(list, stream_id, data, is_fin, .data);
    }

    pub fn enqueueControl(self: *SlotArena, list: *SlotList, stream_id: StreamHandle, kind: RecvKind) bool {
        std.debug.assert(kind != .data);
        return self.enqueueEvent(list, stream_id, &.{}, true, kind);
    }

    /// 同流的未消费分片已无法拼出完整字节流，先归还，再发一条明确的失败通知。
    pub fn rejectStream(self: *SlotArena, list: *SlotList, handle: StreamHandle) bool {
        self.dropStream(list, handle);
        return self.enqueueControl(list, handle, .unavailable);
    }

    fn enqueueReserved(self: *SlotArena, list: *SlotList, handle: StreamHandle, kind: RecvKind) bool {
        const index = self.control_head orelse return false;
        if (list.reserved >= control_reserve_per_conn) return false;
        self.control_head = self.slots[index].next;
        self.control_used += 1;
        self.slots[index] = .{ .stream_id = handle, .kind = kind, .is_fin = true };
        list.reserved += 1;
        self.append(list, index);
        return true;
    }

    fn append(self: *SlotArena, list: *SlotList, index: u32) void {
        if (list.tail) |tail| {
            self.slots[tail].next = index;
        } else {
            list.head = index;
        }
        list.tail = index;
        list.count += 1;
    }

    fn uncount(self: *const SlotArena, list: *SlotList, index: u32) void {
        if (index >= self.capacity()) list.reserved -= 1;
        list.count -= 1;
    }

    /// QUIC can release many fragments when a gap closes. Only the pending
    /// tail is writable. Never cross another stream, a FIN or a control event.
    fn tailRoom(self: *const SlotArena, list: *const SlotList, id: StreamHandle) usize {
        const tail = &self.slots[list.tail orelse return 0];
        if (tail.kind != .data or tail.is_fin or tail.stream_id != id) return 0;
        return slot_bytes - tail.len;
    }

    fn enqueueEvent(
        self: *SlotArena,
        list: *SlotList,
        stream_id: StreamHandle,
        data: []const u8,
        is_fin: bool,
        kind: RecvKind,
    ) bool {
        // 空 FIN 和控制事件只需元数据。STOP 可能比响应正文先到，
        // 优先用预留槽，避免占掉已向对端公布的接收窗口。
        if (is_fin and data.len == 0 and self.enqueueReserved(list, stream_id, kind)) return true;
        const prefix = if (data.len == 0) 0 else @min(data.len, self.tailRoom(list, stream_id));
        const chunks = if (data.len == 0) 1 else (data.len - prefix + slot_bytes - 1) / slot_bytes;
        if (chunks != 0) {
            if (chunks > self.free_count) return false;
            if (list.count - list.reserved + chunks > self.max_per_conn) return false;
            if (!self.quota.allows(list.realm)) return false;
        }

        // Preflight the entire fragment before changing even a byte of the tail.
        if (prefix != 0) {
            const index = list.tail.?;
            const tail = &self.slots[index];
            @memcpy(self.slotBytes(index)[tail.len..][0..prefix], data[0..prefix]);
            tail.len += @intCast(prefix);
            tail.is_fin = is_fin and chunks == 0;
        }

        var offset = prefix;
        var remaining = chunks;
        while (remaining > 0) : (remaining -= 1) {
            const end = @min(offset + slot_bytes, data.len);
            const index = self.take(list.realm);
            const chunk = data[offset..end];
            @memcpy(self.slotBytes(index)[0..chunk.len], chunk);
            self.slots[index].stream_id = stream_id;
            self.slots[index].len = @intCast(chunk.len);
            // fin 只能落在最后一段，否则上层会提前认为这条流结束了。
            self.slots[index].is_fin = is_fin and remaining == 1;
            self.slots[index].kind = kind;

            self.append(list, index);
            offset = end;
        }
        return true;
    }

    /// 取出某条连接队头的槽位下标；队列为空返回 null。
    fn popIndex(self: *SlotArena, list: *SlotList) ?u32 {
        const index = list.head orelse return null;
        list.head = self.slots[index].next;
        if (list.head == null) list.tail = null;
        self.slots[index].next = null;
        self.uncount(list, index);
        return index;
    }

    /// 归还槽位并记账。
    ///
    /// realm 从槽位上读，而不是从调用方拿：归还发生在数据被消费之后，那时调用栈上
    /// 已经没有队列了（见 `Slot.realm`）。
    pub fn release(self: *SlotArena, index: u32) void {
        if (index >= self.capacity()) {
            self.slots[index] = .{ .next = self.control_head };
            self.control_head = index;
            self.control_used -= 1;
            return;
        }
        const realm = self.slots[index].realm;
        self.slots[index] = .{ .next = self.free_head };
        self.free_head = index;
        self.free_count += 1;
        self.quota.release(realm);
    }

    /// 把某条连接队列里剩下的槽位全部归还（连接销毁时用）。
    pub fn drop(self: *SlotArena, list: *SlotList) void {
        while (self.popIndex(list)) |index| self.release(index);
    }

    /// 只回收已排队且句柄完全匹配的分片。已出队的借用仍归调用方持有。
    pub fn dropStream(self: *SlotArena, list: *SlotList, handle: StreamHandle) void {
        var link = &list.head;
        var tail: ?u32 = null;
        while (link.*) |index| {
            const slot = &self.slots[index];
            if (slot.stream_id == handle) {
                link.* = slot.next;
                self.uncount(list, index);
                self.release(index);
            } else {
                tail = index;
                link = &slot.next;
            }
        }
        list.tail = tail;
    }

    pub fn capacity(self: *const SlotArena) usize {
        return self.slots.len - control_reserve;
    }
    pub fn used(self: *const SlotArena) usize {
        return self.capacity() - self.free_count;
    }

    /// 从共享池取出的一个待处理分片。
    pub const Ready = struct {
        index: u32,
        stream_id: StreamHandle,
        data: []const u8,
        is_fin: bool,
        kind: RecvKind,
    };

    /// Read-only lookup of a full handle, including its connection and generation.
    /// Used only after a failed existing-stream write; leave FIFO ownership/order intact.
    pub fn hasQueuedStop(self: *const SlotArena, list: *const SlotList, handle: StreamHandle) bool {
        var next = list.head;
        while (next) |index| {
            const slot = &self.slots[index];
            if (slot.kind == .stop_sending and slot.stream_id == handle) return true;
            next = slot.next;
        }
        return false;
    }

    /// 取出队头槽位；返回的 data 是池内缓冲的借用，处理完必须 `release`。
    pub fn pop(self: *SlotArena, list: *SlotList) ?Ready {
        const index = self.popIndex(list) orelse return null;
        const slot = self.slots[index];
        return .{
            .index = index,
            .stream_id = slot.stream_id,
            .is_fin = slot.is_fin,
            .kind = slot.kind,
            .data = if (slot.len == 0) &.{} else self.slotBytes(index)[0..slot.len],
        };
    }
};

fn testArena(slots: usize, per_conn: usize) !SlotArena {
    return SlotArena.init(std.testing.allocator, slots, per_conn);
}

test "a full data pool preserves separate FIN, RESET and exact STOP lookup in FIFO order" {
    var pool = try testArena(1, 1);
    defer pool.deinit(std.testing.allocator);
    var list: SlotList = .{};
    var other: SlotList = .{};
    defer pool.drop(&list);
    defer pool.drop(&other);

    // Same layout as DirectTransport: connection:16 | generation:16 | stream:64.
    const handle: StreamHandle = (@as(StreamHandle, 7) << 80) | (@as(StreamHandle, 3) << 64) | 0x1_0000_0004;
    try std.testing.expect(!pool.hasQueuedStop(&list, handle));
    try std.testing.expect(pool.enqueue(&list, handle, "response", false));
    try std.testing.expect(!pool.enqueue(&list, handle + 4, "overflow", true));
    try std.testing.expect(pool.enqueue(&list, handle, &.{}, true));
    try std.testing.expectEqual(1, pool.control_used);
    try std.testing.expect(pool.enqueueControl(&list, handle, .stream_reset));
    try std.testing.expect(!pool.hasQueuedStop(&list, handle));
    try std.testing.expect(pool.enqueueControl(&other, handle, .stop_sending));
    try std.testing.expect(!pool.hasQueuedStop(&list, handle));
    try std.testing.expect(pool.enqueueControl(&list, handle, .stop_sending));

    const before = pool.used();
    try std.testing.expect(pool.hasQueuedStop(&list, handle));
    try std.testing.expect(pool.hasQueuedStop(&list, handle));
    try std.testing.expect(!pool.hasQueuedStop(&list, handle + 4));
    try std.testing.expect(!pool.hasQueuedStop(&list, handle - 0x1_0000_0000));
    try std.testing.expect(!pool.hasQueuedStop(&list, handle + (@as(StreamHandle, 1) << 64)));
    try std.testing.expect(!pool.hasQueuedStop(&list, handle + (@as(StreamHandle, 1) << 80)));
    try std.testing.expectEqual(before, pool.used());
    try std.testing.expectEqual(@as(usize, 4), list.count);

    const data = pool.pop(&list).?;
    try std.testing.expectEqualStrings("response", data.data);
    pool.release(data.index);
    const fin = pool.pop(&list).?;
    try std.testing.expectEqual(RecvKind.data, fin.kind);
    try std.testing.expect(fin.is_fin and fin.data.len == 0);
    pool.release(fin.index);
    const reset = pool.pop(&list).?;
    try std.testing.expectEqual(RecvKind.stream_reset, reset.kind);
    pool.release(reset.index);
    const stop = pool.pop(&list).?;
    try std.testing.expectEqual(RecvKind.stop_sending, stop.kind);
    try std.testing.expectEqual(handle, stop.stream_id);
    // A popped but not yet released slot is no longer a pending STOP.
    try std.testing.expect(!pool.hasQueuedStop(&list, handle));
    pool.release(stop.index);
    try std.testing.expect(pool.enqueue(&list, handle, "reused slot", false));
    try std.testing.expect(!pool.hasQueuedStop(&list, handle));
}

test "the shared arena keeps each connection's byte order" {
    var arena = try testArena(16, 16);
    defer arena.deinit(std.testing.allocator);

    var a: SlotList = .{};
    var b: SlotList = .{};

    // 两条连接交错入队；各自的 FIFO 必须互不干扰。
    try std.testing.expect(arena.enqueue(&a, 0, "a1", false));
    try std.testing.expect(arena.enqueue(&b, 4, "b1", false));
    try std.testing.expect(arena.enqueue(&a, 0, "a2", true));

    const joined = arena.pop(&a).?;
    defer arena.release(joined.index);
    try std.testing.expectEqualStrings("a1a2", joined.data);
    try std.testing.expect(joined.is_fin);
    try std.testing.expect(arena.popIndex(&a) == null);

    const b1 = arena.pop(&b).?;
    defer arena.release(b1.index);
    try std.testing.expectEqualStrings("b1", b1.data);
}

test "an early STOP leaves the only data slot available for the response" {
    var arena = try testArena(1, 1);
    defer arena.deinit(std.testing.allocator);

    var list: SlotList = .{};
    try std.testing.expect(arena.enqueueControl(&list, 4, .stop_sending));
    try std.testing.expect(arena.enqueue(&list, 4, "partial", false));
    try std.testing.expect(arena.enqueueControl(&list, 4, .stream_reset));

    const stop = arena.pop(&list).?;
    try std.testing.expectEqual(RecvKind.stop_sending, stop.kind);
    arena.release(stop.index);

    const data_index = arena.popIndex(&list).?;
    defer arena.release(data_index);
    try std.testing.expectEqual(RecvKind.data, arena.slots[data_index].kind);
    try std.testing.expect(!arena.slots[data_index].is_fin);

    const reset_index = arena.popIndex(&list).?;
    defer arena.release(reset_index);
    try std.testing.expectEqual(RecvKind.stream_reset, arena.slots[reset_index].kind);
    try std.testing.expect(arena.slots[reset_index].is_fin);
    try std.testing.expectEqual(@as(u32, 0), arena.slots[reset_index].len);
}

test "a fragment larger than one slot is split, and fin lands only on the last piece" {
    var arena = try testArena(8, 8);
    defer arena.deinit(std.testing.allocator);

    const payload = try std.testing.allocator.alloc(u8, slot_bytes + 7);
    defer std.testing.allocator.free(payload);
    @memset(payload, 'x');

    var list: SlotList = .{};
    try std.testing.expect(arena.enqueue(&list, 0, payload, true));
    try std.testing.expectEqual(@as(usize, 2), list.count);

    const first = arena.popIndex(&list).?;
    try std.testing.expectEqual(@as(u32, slot_bytes), arena.slots[first].len);
    // 关键：fin 不能落在第一段，否则上层会提前认为这条流结束了。
    try std.testing.expect(!arena.slots[first].is_fin);

    const second = arena.popIndex(&list).?;
    try std.testing.expectEqual(@as(u32, 7), arena.slots[second].len);
    try std.testing.expect(arena.slots[second].is_fin);
}

test "a fragmented burst fits its byte budget without losing stream order or FIN" {
    const t = std.testing;
    var arena = try testArena(1024, 256);
    defer arena.deinit(t.allocator);
    var list: SlotList = .{ .realm = 12 };
    // One gap closing can release many queued QUIC fragments per stream.
    // 336 fragments occupy 224 slots once consecutive bytes share a tail.
    const streams = 28;
    const fragments = 12;
    const size = 1294;
    var payload: [fragments * size]u8 = undefined;
    for (0..streams) |i| {
        for (&payload, 0..) |*b, j| b.* = @truncate(i + j);
        for (0..fragments) |part| {
            try t.expect(arena.enqueue(&list, i * 4, payload[part * size ..][0..size], part + 1 == fragments));
        }
    }
    try t.expectEqual(224, list.count);
    try t.expectEqual(224, arena.quota.count(list.realm));
    for (0..streams) |i| {
        for (&payload, 0..) |*b, j| b.* = @truncate(i + j);
        var offset: usize = 0;
        while (offset < payload.len) {
            const event = arena.pop(&list) orelse return error.MissingData;
            defer arena.release(event.index);
            try t.expectEqual(i * 4, event.stream_id);
            const end = @min(offset + slot_bytes, payload.len);
            try t.expectEqualSlices(u8, payload[offset..end], event.data);
            try t.expectEqual(end == payload.len, event.is_fin);
            offset = end;
        }
    }
    try t.expectEqual(0, arena.used());
    try t.expectEqual(0, arena.quota.total);
}

test "a rejected append never changes a partial tail, a borrowed slot or a prior FIN" {
    const t = std.testing;
    var arena = try testArena(2, 2);
    defer arena.deinit(t.allocator);
    var list: SlotList = .{};
    const handle: StreamHandle = (@as(StreamHandle, 11) << 64) | 4;
    try t.expect(arena.enqueue(&list, handle, "borrowed", false));
    const borrowed = arena.pop(&list).?;
    try t.expect(arena.enqueue(&list, handle, "head", false));
    const large = [_]u8{'x'} ** (slot_bytes - 3);
    try t.expect(!arena.enqueue(&list, handle, &large, true));
    try t.expect(!arena.enqueue(&list, 4, "other generation", true));
    try t.expect(arena.enqueue(&list, handle, "tail", true));
    try t.expect(!arena.enqueue(&list, handle, "after FIN", false));
    try t.expectEqualStrings("borrowed", borrowed.data);
    arena.release(borrowed.index);
    const event = arena.pop(&list).?;
    try t.expectEqualStrings("headtail", event.data);
    try t.expect(event.is_fin);
    arena.release(event.index);
    try t.expectEqual(0, arena.used());
    try t.expectEqual(0, arena.quota.total);
}

test "one stalled connection cannot eat the shared pool" {
    // 这是"共享定容池"必须配公平上限的理由：没有它，一个不取响应的后端会把
    // 所有其他后端的响应一起拖死。
    var arena = try testArena(64, 2);
    defer arena.deinit(std.testing.allocator);

    var greedy: SlotList = .{};
    const full = [_]u8{1} ** slot_bytes;
    try std.testing.expect(arena.enqueue(&greedy, 0, &full, false));
    try std.testing.expect(arena.enqueue(&greedy, 0, &full, false));
    // 到达本连接上限：拒绝，即使共享池还有 62 个空槽。
    try std.testing.expect(!arena.enqueue(&greedy, 0, "3", false));

    // 别的连接不受影响。
    var other: SlotList = .{};
    try std.testing.expect(arena.enqueue(&other, 0, "ok", false));
}

test "a partially fitting fragment is rejected whole, never truncated" {
    // 截断可靠流上的字节是静默数据损坏——后续帧的长度与内容会全部错位。
    var arena = try testArena(2, 8);
    defer arena.deinit(std.testing.allocator);

    const payload = try std.testing.allocator.alloc(u8, slot_bytes * 3);
    defer std.testing.allocator.free(payload);
    @memset(payload, 'y');

    var list: SlotList = .{};
    try std.testing.expect(!arena.enqueue(&list, 0, payload, false));
    // 一个槽位都不该被占用。
    try std.testing.expectEqual(@as(usize, 0), list.count);
    try std.testing.expectEqual(@as(usize, 2), arena.free_count);
}

test "rejecting one stream drops only its unconsumed data and leaves room for siblings" {
    const t = std.testing;
    var arena = try testArena(3, 3);
    defer arena.deinit(t.allocator);
    var list: SlotList = .{ .realm = 27 };
    const stream = (@as(StreamHandle, 1) << 80) | 5;
    try t.expect(arena.enqueue(&list, stream, "borrowed", false));
    const borrowed = arena.pop(&list).?;
    try t.expect(arena.enqueue(&list, stream, "partial", false));
    try t.expect(arena.enqueue(&list, 5, "other", false));
    try t.expect(!arena.enqueue(&list, stream, "tail", true));
    try t.expect(arena.rejectStream(&list, stream));
    try t.expectEqual(2, arena.quota.count(list.realm));
    try t.expectEqual(1, arena.control_used);
    try t.expect(arena.enqueue(&list, 5, "complete", true));

    const first = arena.pop(&list).?;
    try t.expectEqualStrings("other", first.data);
    arena.release(first.index);
    const rejected = arena.pop(&list).?;
    try t.expectEqual(RecvKind.unavailable, rejected.kind);
    try t.expectEqual(stream, rejected.stream_id);
    try t.expect(rejected.is_fin and rejected.data.len == 0);
    try t.expectEqual(1, arena.control_used);
    arena.release(rejected.index);
    const last = arena.pop(&list).?;
    try t.expectEqualStrings("complete", last.data);
    try t.expect(last.is_fin);
    arena.release(last.index);
    try t.expectEqualStrings("borrowed", borrowed.data);
    arena.release(borrowed.index);
    try t.expect(arena.pop(&list) == null);
    try t.expectEqual(0, arena.control_used);
    try t.expectEqual(0, arena.quota.total);
}

test "terminal reserve is bounded per replica and per Worker and survives queue teardown" {
    const t = std.testing;
    var arena = try testArena(1, 1);
    defer arena.deinit(t.allocator);
    var owner: SlotList = .{};
    try t.expect(arena.enqueue(&owner, 0, "held", true));
    var lists: [control_reserve / control_reserve_per_conn]SlotList = @splat(.{});
    for (&lists) |*list| {
        for (0..control_reserve_per_conn) |i| {
            try t.expect(arena.enqueueControl(list, i * 4, .stop_sending));
        }
        try t.expect(!arena.enqueueControl(list, 5, .stream_reset));
    }
    try t.expect(!arena.rejectStream(&owner, 4));
    try t.expectEqual(control_reserve, arena.control_used);
    arena.dropStream(&lists[0], 0);
    try t.expect(arena.rejectStream(&owner, 4));
    try t.expect(!arena.hasQueuedStop(&lists[0], 0));
    // All metadata is busy, but replacing a queued prefix can reuse its data slot.
    try t.expect(arena.rejectStream(&owner, 0));
    try t.expectEqual(1, arena.used());
    arena.drop(&owner);
    for (&lists) |*list| arena.drop(list);
    try t.expectEqual(0, arena.control_used);
    try t.expectEqual(0, arena.quota.total);
    try t.expect(arena.rejectStream(&owner, 4));
    arena.drop(&owner);
    try t.expectEqual(0, owner.reserved);
}

test "released slots come back to the shared pool" {
    var arena = try testArena(4, 4);
    defer arena.deinit(std.testing.allocator);

    var list: SlotList = .{};
    var i: usize = 0;
    while (i < 4) : (i += 1) try std.testing.expect(arena.enqueue(&list, i * 4, "x", false));
    try std.testing.expectEqual(@as(usize, 0), arena.free_count);
    try std.testing.expect(!arena.enqueue(&list, 0, "y", false));

    // dropQueued 的语义：连接销毁时把它队列里剩下的全部还回来。
    arena.drop(&list);
    try std.testing.expectEqual(@as(usize, 4), arena.free_count);
    try std.testing.expectEqual(@as(usize, 0), list.count);
    try std.testing.expect(arena.enqueue(&list, 0, "y", false));
}

test "one realm cannot eat the shared pool by opening more connections" {
    // `max_per_conn` 只按连接算，一个租户多开几条后端连接就能绕过它。这条钉住的是
    // realm 份额：它是"共享定容池 + 多租户"唯一有效的那道闸（§12.4）。
    var arena = try testArena(100, 10);
    defer arena.deinit(std.testing.allocator);

    const high: RealmId = std.math.maxInt(RealmId);
    // 高编号 realm 开 8 条连接，每条都待在 max_per_conn 以内，合计 80 格。
    var greedy: [8]SlotList = @splat(.{ .realm = high });
    for (&greedy) |*list| {
        var i: usize = 0;
        while (i < 10) : (i += 1) try std.testing.expect(arena.enqueue(list, i * 4, "x", false));
    }
    try std.testing.expectEqual(@as(u32, 80), arena.quota.count(high));

    // realm 2 第一次进来：活跃 realm 还是 1，份额 = 全池，放行。
    var newcomer: SlotList = .{ .realm = 2 };
    try std.testing.expect(arena.enqueue(&newcomer, 0, "y", false));

    // 使用一条空队列，让拒绝只能来自 realm 配额，不能被单连接的 10 格上限掩盖。
    var extra: SlotList = .{ .realm = high };
    try std.testing.expect(!arena.enqueue(&extra, 0, "z", false));
    try std.testing.expectEqual(@as(usize, 19), arena.free_count);
    // 而 realm 2 照常放行——只拒超额的那个。
    try std.testing.expect(arena.enqueue(&newcomer, 4, "y2", false));

    for (&greedy) |*list| arena.drop(list);
    while (arena.popIndex(&newcomer)) |index| arena.release(index);
    try std.testing.expectEqual(@as(usize, 100), arena.free_count);
    try std.testing.expectEqual(@as(usize, 0), arena.quota.total);
    try std.testing.expectEqual(@as(usize, 0), arena.quota.active_realms);
    try std.testing.expectEqual(@as(u32, 0), arena.quota.count(high));
}

test "realm slot counters return to zero after a full churn cycle" {
    // 漏掉一条归还路径的症状是这个 realm 的接收份额被慢慢蚕食，几天后才显现。
    // 归还只有两条路径：逐格 release（正常消费完）与 drop（连接销毁）。
    var arena = try testArena(32, 32);
    defer arena.deinit(std.testing.allocator);

    var round: usize = 0;
    while (round < 5) : (round += 1) {
        var a: SlotList = .{ .realm = 1 };
        var b: SlotList = .{ .realm = 2 };
        var i: usize = 0;
        while (i < 4) : (i += 1) {
            try std.testing.expect(arena.enqueue(&a, i * 4, "a", false));
            try std.testing.expect(arena.enqueue(&b, i * 4, "b", false));
        }

        // 路径一：正常消费完逐格归还。
        while (arena.popIndex(&a)) |index| arena.release(index);
        // 路径二：连接销毁时整队归还。
        arena.drop(&b);

        try std.testing.expectEqual(@as(usize, 32), arena.free_count);
    }

    try std.testing.expectEqual(@as(usize, 0), arena.quota.total);
    try std.testing.expectEqual(@as(usize, 0), arena.quota.active_realms);
}
