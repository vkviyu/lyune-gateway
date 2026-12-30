//! 每个 Worker 有两条独立的有界 MPSC 队列。原始 UDP 包交给 CID owner，
//! 应用帧交给目标 Worker 的本地索引。两条队列共享 FIFO 和唤醒规则，
//! 只有已解密的应用帧携带 realm 和流式推送会话号。

const std = @import("std");
const xev = @import("xev");
const foundation = @import("../foundation/mod.zig");
const net = foundation.net;

pub const max_packet_size = 2048;
const max_message_size = foundation.config.max_application_frame_size;

pub const TunnelKind = enum(u8) { request = 1, response = 2 };

pub const TunnelMetadata = struct {
    kind: TunnelKind,
    source_node_id: u16,
    source_worker_id: u8,
};

/// Reuseport handoffs stay on the receiving listener. The inter-node UDP
/// tunnel carries public client traffic only.
pub const ListenerKind = enum { client, peer };

pub const ForwardPacket = struct {
    listener: ListenerKind = .client,
    payload: []const u8,
    addr_from: net.Address,
    received_time: u64 = 0,
    tunnel: ?TunnelMetadata = null,
};

pub const AppMessage = struct {
    payload: []const u8,
    /// 按接入连接确定，目标 Worker 不能从后端提供的帧里推断 realm。
    realm: foundation.realm.RealmId,
    /// 0 表示一次性投递，空 payload 加非零会话号表示中止流式投递。
    session: u64 = 0,
};

pub const LocalPacketRouter = WorkerRouter(ForwardPacket, max_packet_size, error.PacketTooLarge);
pub const MessageRouter = WorkerRouter(AppMessage, max_message_size, error.MessageTooLarge);

fn WorkerRouter(comptime Item: type, comptime limit: usize, comptime too_large: error{ PacketTooLarge, MessageTooLarge }) type {
    return struct {
        const Self = @This();
        const tracks_realm = Item == AppMessage;
        const Slot = struct {
            item: Item,
            data: [limit]u8,
        };

        const Stats = struct {
            enqueued: u64 = 0,
            dropped: u64 = 0,
        };

        const Queue = struct {
            mutex: std.Io.Mutex = .init,
            // 计数与目标队列共用一把锁，不在所有生产者之间争用全局原子计数。
            totals: Stats = .{},
            slots: []Slot,
            /// head 指向消费者最近取走的槽位。生产者只能使用其后的 capacity 个槽位。
            head: usize = 0,
            len: usize = 0,
            wakeup: ?*xev.Async = null,
            quota: if (tracks_realm) foundation.quota.Quota else void,

            fn init(allocator: std.mem.Allocator, capacity: usize) !Queue {
                const slots = try allocator.alloc(Slot, try std.math.add(usize, capacity, 1));
                errdefer allocator.free(slots);
                return .{
                    .slots = slots,
                    .quota = if (tracks_realm) try foundation.quota.Quota.init(
                        allocator,
                        capacity,
                        foundation.quota.default_watermark_percent,
                    ) else {},
                };
            }

            fn deinit(self: *Queue, allocator: std.mem.Allocator) void {
                if (tracks_realm) self.quota.deinit(allocator);
                allocator.free(self.slots);
            }

            /// 在锁内做非阻塞通知，确保注销返回时没有生产者仍在使用此 Worker 的唤醒源。
            fn notify(self: *Queue) void {
                const wakeup = self.wakeup orelse return;
                wakeup.notify() catch |err| foundation.err.reportError(.transport, "Failed to wake handoff worker", err);
            }
        };

        io: std.Io,
        allocator: std.mem.Allocator,
        queues: []Queue,

        pub fn init(io: std.Io, allocator: std.mem.Allocator, worker_count: usize, capacity: usize) !Self {
            if (worker_count == 0 or worker_count > 256) return error.InvalidWorkerCount;
            if (capacity == 0) return error.InvalidCapacity;
            const queues = try allocator.alloc(Queue, worker_count);
            errdefer allocator.free(queues);
            var initialized: usize = 0;
            errdefer for (queues[0..initialized]) |*q| q.deinit(allocator);
            for (queues) |*q| {
                q.* = try Queue.init(allocator, capacity);
                initialized += 1;
            }
            return .{ .io = io, .allocator = allocator, .queues = queues };
        }

        pub fn deinit(self: *Self) void {
            for (self.queues) |*q| q.deinit(self.allocator);
            self.allocator.free(self.queues);
            self.* = undefined;
        }

        pub fn setNotifier(self: *Self, worker_id: u8, wakeup: ?*xev.Async) !void {
            if (worker_id >= self.queues.len) return error.InvalidWorkerId;
            const q = &self.queues[worker_id];
            q.mutex.lockUncancelable(self.io);
            defer q.mutex.unlock(self.io);
            q.wakeup = wakeup;
            if (q.len != 0) q.notify();
        }

        /// 生产者只借出 payload 到 send 返回。入队时按实际长度复制到预分配槽位。
        pub fn send(self: *Self, worker_id: u8, item: Item) !void {
            if (worker_id >= self.queues.len) return error.InvalidWorkerId;
            const q = &self.queues[worker_id];
            q.mutex.lockUncancelable(self.io);
            defer q.mutex.unlock(self.io);
            errdefer q.totals.dropped +%= 1;
            if (item.payload.len > limit) return too_large;
            if (q.len == q.slots.len - 1) return error.QueueFull;
            if (tracks_realm and !q.quota.allows(item.realm)) return error.RealmOverShare;

            const tail = (q.head + 1 + q.len) % q.slots.len;
            const slot = &q.slots[tail];
            const payload = slot.data[0..item.payload.len];
            @memcpy(payload, item.payload);
            slot.item = item;
            slot.item.payload = payload;
            if (tracks_realm) q.quota.acquire(item.realm);
            q.len += 1;
            q.totals.enqueued +%= 1;
            if (q.len == 1) q.notify();
        }

        /// 每个 Worker 只有一个消费者。返回的 payload 有效到该 Worker 再次 pop
        /// 或路由器销毁。额外留出的一个槽位让消费者可以在锁外直接读取数据。
        pub fn pop(self: *Self, worker_id: u8) ?Item {
            if (worker_id >= self.queues.len) return null;
            const q = &self.queues[worker_id];
            q.mutex.lockUncancelable(self.io);
            defer q.mutex.unlock(self.io);
            if (q.len == 0) return null;
            q.head = (q.head + 1) % q.slots.len;
            q.len -= 1;
            const item = q.slots[q.head].item;
            if (tracks_realm) q.quota.release(item.realm);
            return item;
        }

        /// 只在低频指标采样时读取本 Worker 的入站队列。
        pub fn stats(self: *const Self, worker_id: u8) Stats {
            const q = &self.queues[worker_id];
            q.mutex.lockUncancelable(self.io);
            defer q.mutex.unlock(self.io);
            return q.totals;
        }
    };
}

test "app messages carry their realm and session, and refuse oversized frames" {
    var router = try MessageRouter.init(std.testing.io, std.testing.allocator, 2, 2);
    defer router.deinit();

    try router.send(1, .{ .payload = "frame-bytes", .realm = 7, .session = 0x0300_0000_0000_0009 });
    const popped = router.pop(1).?;
    try std.testing.expectEqualStrings("frame-bytes", popped.payload);
    // realm 与会话号都随消息传递，目标 Worker 不从帧里读它们。
    try std.testing.expectEqual(@as(u16, 7), popped.realm);
    try std.testing.expectEqual(@as(u64, 0x0300_0000_0000_0009), popped.session);
    try std.testing.expect(router.pop(1) == null);
    // 别的 Worker 的队列不受影响。
    try std.testing.expect(router.pop(0) == null);

    const oversized = try std.testing.allocator.alloc(u8, max_message_size + 1);
    defer std.testing.allocator.free(oversized);
    @memset(oversized, 0x1a);
    try router.send(1, .{ .payload = oversized[0..max_message_size], .realm = 7 });
    try std.testing.expectEqualSlices(u8, oversized[0..max_message_size], router.pop(1).?.payload);
    try std.testing.expectError(error.MessageTooLarge, router.send(0, .{ .payload = oversized, .realm = 1, .session = 0 }));

    // 队列满与超长都要计入 dropped：应用消息丢失必须可观测。
    try router.send(0, .{ .payload = "a", .realm = 1, .session = 0 });
    try router.send(0, .{ .payload = "b", .realm = 1, .session = 0 });
    try std.testing.expectError(error.QueueFull, router.send(0, .{ .payload = "c", .realm = 1, .session = 0 }));
    try std.testing.expectEqual(2, router.stats(0).dropped);
    try std.testing.expectEqual(2, router.stats(0).enqueued);
    try std.testing.expectEqual(0, router.stats(1).dropped);
    try std.testing.expectEqual(2, router.stats(1).enqueued);
}

test "a realm over its share is refused while the queue still has room" {
    // 交接队列也是定容共享池：一个 realm 的推送风暴能把队列占满，让其他 realm 的
    // 推送一起丢（§12.4）。这里钉住"只拒超额的那个，而且队列还有空位时就开始拒"。
    var router = try MessageRouter.init(std.testing.io, std.testing.allocator, 1, 10);
    defer router.deinit();

    const high: foundation.realm.RealmId = std.math.maxInt(foundation.realm.RealmId);
    // 高编号 realm 先积到水位线，此刻只有它活跃，份额 = 全队列。
    var i: usize = 0;
    while (i < 7) : (i += 1) try router.send(0, .{ .payload = "storm", .realm = high, .session = 0 });
    try std.testing.expectEqual(@as(u32, 7), router.queues[0].quota.count(high));

    // realm 2 进来，活跃变 2，份额腰斩到 5。
    try router.send(0, .{ .payload = "quiet", .realm = 2, .session = 0 });
    // 高编号 realm 已占 7 > 5 → 被拒，尽管队列还有 2 个空位。
    try std.testing.expectError(error.RealmOverShare, router.send(0, .{ .payload = "storm", .realm = high, .session = 0 }));
    // realm 2 只占 1，照常放行。
    try router.send(0, .{ .payload = "quiet", .realm = 2, .session = 0 });

    try std.testing.expectEqual(1, router.stats(0).dropped);

    // 积压计数与队列长度同步：全部取走之后必须归零，否则这个 realm 的份额会被
    // 永久蚕食，症状是"这家接入方的推送过一阵就开始丢"。
    while (router.pop(0)) |_| {}
    try std.testing.expectEqual(@as(usize, 0), router.queues[0].quota.total);
    try std.testing.expectEqual(@as(usize, 0), router.queues[0].quota.active_realms);
    try std.testing.expectEqual(@as(u32, 0), router.queues[0].quota.count(high));
}

test "bounded packet queue preserves FIFO and rejects overflow" {
    var router = try LocalPacketRouter.init(std.testing.io, std.testing.allocator, 1, 2);
    defer router.deinit();
    const address = net.initIp4(.{ 127, 0, 0, 1 }, 8443);
    try router.send(0, .{ .payload = "one", .addr_from = address, .received_time = 1 });
    try router.send(0, .{ .payload = "two", .addr_from = address, .received_time = 2 });
    try std.testing.expectError(error.QueueFull, router.send(0, .{ .payload = "three", .addr_from = address }));
    try std.testing.expectEqualStrings("one", router.pop(0).?.payload);
    try std.testing.expectEqualStrings("two", router.pop(0).?.payload);
    try std.testing.expect(router.pop(0) == null);
}

test "a borrowed payload survives a producer wrapping a full queue" {
    var router = try MessageRouter.init(std.testing.io, std.testing.allocator, 1, 1);
    defer router.deinit();
    var bytes = [_]u8{ 1, 2, 3 };
    for (0..16) |i| {
        bytes[0] = @intCast(i);
        try router.send(0, .{ .realm = 42, .payload = &bytes });
        bytes[0] = 99;
        const first = router.pop(0).?;
        try router.send(0, .{ .realm = 42, .payload = &bytes });
        try std.testing.expectEqual(@as(u8, @intCast(i)), first.payload[0]);
        try std.testing.expectEqualSlices(u8, &bytes, router.pop(0).?.payload);
    }
}

test "local packet router tracks forwarding and drops" {
    var router = try LocalPacketRouter.init(std.testing.io, std.testing.allocator, 2, 1);
    defer router.deinit();
    const address = net.initIp4(.{ 127, 0, 0, 1 }, 8443);

    try router.send(1, .{ .payload = "packet", .addr_from = address, .received_time = 10 });
    try std.testing.expectError(error.QueueFull, router.send(1, .{ .payload = "overflow", .addr_from = address, .received_time = 11 }));
    try std.testing.expectEqualStrings("packet", router.pop(1).?.payload);
    const current = router.stats(1);
    try std.testing.expectEqual(@as(u64, 1), current.enqueued);
    try std.testing.expectEqual(@as(u64, 1), current.dropped);
}

test "registering a worker wakes it for messages queued before startup" {
    const t = std.testing;
    const Observer = struct {
        fn wake(seen: ?*bool, _: *xev.Loop, _: *xev.Completion, result: xev.Async.WaitError!void) xev.CallbackAction {
            result catch return .disarm;
            seen.?.* = true;
            return .disarm;
        }
    };

    var router = try MessageRouter.init(t.io, t.allocator, 1, 1);
    defer router.deinit();
    var source = try xev.Async.init();
    defer source.deinit();
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();

    try router.send(0, .{ .payload = "before registration", .realm = 8 });
    try router.setNotifier(0, &source);
    defer router.setNotifier(0, null) catch unreachable;
    var seen = false;
    var completion: xev.Completion = .{};
    source.wait(&loop, &completion, bool, &seen, Observer.wake);
    for (0..100) |_| {
        try loop.run(.no_wait);
        if (seen) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expect(seen);
    try t.expectEqualStrings("before registration", router.pop(0).?.payload);
}

test "partial handoff initialization releases earlier queues and realm quotas" {
    const Init = struct {
        fn exercise(allocator: std.mem.Allocator) !void {
            var router = try MessageRouter.init(std.testing.io, allocator, 2, 1);
            defer router.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Init.exercise, .{});
}
