//! Transport I/O 抽象层
//!
//! 提供基于 libxev 的高性能事件循环和 UDP 收发能力。
//! 这是最底层的网络抽象，不知道任何协议细节。

const std = @import("std");
const builtin = @import("builtin");

const xev = @import("xev");
const socket = @import("socket.zig");

const foundation = @import("../foundation/mod.zig");
const err_handler = foundation.err;
const net = foundation.net;

/// 最大数据包大小
pub const MAX_PACKET_SIZE = 1500;
const burst_limit = 32;

const send_queue = @import("send_queue.zig");
pub const Packet = send_queue.Packet;
pub const SendQueueStats = send_queue.Queue.Stats;

pub const RecvCallback = *const fn (
    ctx: *anyopaque,
    data: []const u8,
    from_addr: net.Address,
) void;

pub const IoLoop = struct {
    const Self = @This();

    loop: *xev.Loop,
    udp: xev.UDP,
    timer: xev.Timer,

    running: bool = false,
    local_addr: net.Address,
    allocator: std.mem.Allocator,

    recv_callback: ?RecvCallback = null,
    callback_ctx: ?*anyopaque = null,
    drive_callback: ?*const fn (ctx: *anyopaque) void = null,

    timer_interval_ms: u64 = 1,
    timer_deadline_ms: ?i64 = null,
    in_timer: bool = false,

    recv_state: xev.UDP.State = undefined,
    send_state: xev.UDP.State = undefined,

    // Completions
    recv_completion: xev.Completion = undefined,
    send_completion: xev.Completion = undefined,
    timer_completion: xev.Completion = undefined,
    cancel_completion: xev.Completion = undefined,

    recv_buf: [MAX_PACKET_SIZE]u8 = undefined,

    pending: send_queue.Queue = .{},

    pub const Error = error{
        SocketCreateFailed,
        BindFailed,
        TimerInitFailed,
        LoopRunFailed,
        OutOfMemory,
    };

    pub fn init(allocator: std.mem.Allocator, addr: [4]u8, port: u16, loop: *xev.Loop, socket_fd: ?std.posix.socket_t) Error!Self {
        const local_addr = net.initIp4(addr, port);

        // 只有启动时预绑定的监听组可以复用端口。libxev 的 UDP.bind
        // 默认开启 REUSEPORT，两个独立的 QUIC 客户端可能分到同一个临时端口。
        const fd = socket_fd orelse socket.bind(local_addr, .udp) catch |err|
            return if (err == error.BindFailed) Error.BindFailed else Error.SocketCreateFailed;
        const udp = xev.UDP.initFd(fd);
        errdefer closeUdp(udp);

        const timer = xev.Timer.init() catch return Error.TimerInitFailed;
        return .{
            .loop = loop,
            .udp = udp,
            .timer = timer,
            // Timer.reset 要求 timer/cancel completion 首次使用前不是 undefined。
            .timer_completion = .{},
            .cancel_completion = .{},
            // 必须回查内核实际绑定的地址：port 传 0 时由内核分配，
            // 接管外部 socket_fd 时配置参数也未必与 fd 实际绑定的地址一致。
            // 该地址会作为本地地址传给 picoquic 参与路径管理，不能是配置里的占位值。
            .local_addr = socket.localAddress(udp.fd) catch local_addr,
            .allocator = allocator,
        };
    }

    /// 单 Worker 自建监听器和多 Worker 预绑定的监听器都承载多条连接。
    /// 为突发收包留出余量，实际大小由内核按 rmem_max 截断。
    pub fn tuneListener(self: *const Self) void {
        if (builtin.os.tag != .linux) return;
        const capacity: c_int = 4 * 1024 * 1024;
        var current: c_int = 0;
        var len: std.posix.socklen_t = @sizeOf(c_int);
        const fd = self.udp.fd;
        if (std.c.getsockopt(fd, std.posix.SOL.SOCKET, std.posix.SO.RCVBUF, &current, &len) != 0 or current >= capacity) return;
        std.posix.setsockopt(fd, std.posix.SOL.SOCKET, std.posix.SO.RCVBUF, std.mem.asBytes(&capacity)) catch |err|
            std.log.warn("QUIC listener using default UDP receive buffer: {s}", .{@errorName(err)});
    }

    fn closeUdp(udp: xev.UDP) void {
        if (builtin.os.tag == .windows) {
            std.os.windows.CloseHandle(udp.fd);
        } else {
            _ = std.c.close(udp.fd);
        }
    }

    pub fn deinit(self: *Self) void {
        // 关闭 fd 与销毁 timer 会让在飞的 recv/send/timer completion 立刻完成
        // 并触发回调。这些回调会访问正在析构的 Driver，因此先摘除回调，
        // 让它们退化为 no-op。
        self.recv_callback = null;
        self.drive_callback = null;
        self.callback_ctx = null;

        self.pending.deinit(self.allocator);
        self.timer.deinit();
        closeUdp(self.udp);
    }

    pub fn getLocalAddr(self: *Self) net.Address {
        return self.local_addr;
    }

    /// Deliver each received datagram separately. Drive the protocol once at
    /// the end of a bounded receive burst or when its timer fires.
    pub fn setCallbacks(self: *Self, ctx: *anyopaque, recv: RecvCallback, drive: *const fn (*anyopaque) void, interval_ms: u64) void {
        self.callback_ctx = ctx;
        self.recv_callback = recv;
        self.drive_callback = drive;
        self.timer_interval_ms = interval_ms;
    }

    pub fn updateTimer(self: *Self, interval_ms: u64) void {
        self.timer_interval_ms = interval_ms;
        // Only the callback tail can rearm a fired timer. In particular a
        // nested flush may ask for a different wakeup during that callback.
        if (!self.running or self.in_timer) return;
        self.armTimer();
    }

    fn armTimer(self: *Self) void {
        const delay = self.timer_interval_ms;
        const deadline = self.loop.now() +| (std.math.cast(i64, delay) orelse std.math.maxInt(i64));
        if (self.timer_deadline_ms) |armed| {
            // Keep an earlier wakeup. Moving it back on every packet starves
            // paced connections and needlessly queues cancellation requests.
            if (armed <= deadline) return;
            self.timer.reset(self.loop, &self.timer_completion, &self.cancel_completion, delay, Self, self, timerCallback);
        } else {
            self.timer.run(self.loop, &self.timer_completion, delay, Self, self, timerCallback);
        }
        self.timer_deadline_ms = deadline;
    }

    pub fn send(self: *Self, data: []const u8, dest: net.Address) !void {
        const pkt = Packet{ .data = data, .dest = dest };
        try self.sendBatch(&.{pkt});
    }

    pub fn hasPendingSends(self: *const Self) bool {
        return self.pending.front() != null;
    }

    pub fn sendBatch(self: *Self, packets: []const Packet) !void {
        if (packets.len == 0) return;
        if (self.hasPendingSends()) return self.pending.append(self.allocator, packets);

        const sent = if (builtin.os.tag == .linux)
            self.trySendBatchLinux(packets)
        else
            self.trySendBatchFallback(packets);
        if (sent < packets.len) {
            try self.pending.append(self.allocator, packets[sent..]);
            self.writeFront();
        }
    }

    fn trySendBatchLinux(self: *Self, packets: []const Packet) usize {
        const linux = std.os.linux;
        const BATCH_LIMIT = 32;
        var total_sent: usize = 0;
        while (total_sent < packets.len) {
            const batch_size = @min(packets.len - total_sent, BATCH_LIMIT);
            const batch = packets[total_sent .. total_sent + batch_size];
            var msgs: [BATCH_LIMIT]linux.mmsghdr = undefined;
            var iovecs: [BATCH_LIMIT]std.posix.iovec = undefined;
            var sockaddrs: [BATCH_LIMIT]std.posix.sockaddr.storage = undefined;
            for (batch, 0..) |pkt, i| {
                sockaddrs[i] = net.toSockAddrStorage(pkt.dest);
                const addr_len = net.sockAddrLen(pkt.dest);
                iovecs[i] = .{ .base = @constCast(pkt.data.ptr), .len = pkt.data.len };
                msgs[i] = .{ .hdr = .{ .name = @ptrCast(&sockaddrs[i]), .namelen = addr_len, .iov = @ptrCast(&iovecs[i]), .iovlen = 1, .control = null, .controllen = 0, .flags = 0 }, .len = 0 };
            }
            const rc = linux.sendmmsg(self.udp.fd, &msgs, @intCast(batch_size), linux.MSG.DONTWAIT);
            if (linux.errno(rc) != .SUCCESS) break;
            const n = @as(usize, @intCast(rc));
            total_sent += n;
            if (n < batch_size) return total_sent;
        }
        return total_sent;
    }

    fn trySendBatchFallback(self: *Self, packets: []const Packet) usize {
        var total_sent: usize = 0;
        for (packets) |pkt| {
            var dest_storage = net.toSockAddrStorage(pkt.dest);
            const rc = std.c.sendto(
                self.udp.fd,
                pkt.data.ptr,
                pkt.data.len,
                std.c.MSG.DONTWAIT,
                @ptrCast(&dest_storage),
                net.sockAddrLen(pkt.dest),
            );
            if (rc < 0) break;
            total_sent += 1;
        }
        return total_sent;
    }

    // A nonempty queue always has exactly one outstanding write.
    fn writeFront(self: *Self) void {
        const pkt = self.pending.front().?;
        self.udp.write(self.loop, &self.send_completion, &self.send_state, pkt.dest, .{ .slice = pkt.data }, Self, self, sendQueueCallback);
    }

    fn sendQueueCallback(ud: ?*Self, loop: *xev.Loop, c: *xev.Completion, s: *xev.UDP.State, udp: xev.UDP, buf: xev.WriteBuffer, r: xev.WriteError!usize) xev.CallbackAction {
        _ = loop;
        _ = c;
        _ = s;
        _ = udp;
        _ = buf;
        const self = ud.?;
        self.pending.complete(self.allocator);
        _ = r catch |err| {
            err_handler.reportError(.transport, "Async UDP send failed", err);
        };
        if (!self.running) return .disarm;
        if (self.hasPendingSends()) {
            self.writeFront();
        } else if (self.drive_callback) |drive| {
            // Resume preparing packets as soon as the socket is writable.
            if (self.callback_ctx) |ctx| drive(ctx);
        }
        return .disarm;
    }

    pub fn start(self: *Self) void {
        if (self.running) return;
        self.running = true;

        self.startRecv();
        self.armTimer();

        std.log.info("[transport] IoLoop started on port {}", .{self.local_addr.getPort()});
    }

    pub fn stop(self: *Self) void {
        if (!self.running) return;
        self.running = false;
    }

    fn startRecv(self: *Self) void {
        self.udp.read(
            self.loop,
            &self.recv_completion,
            &self.recv_state,
            .{ .slice = &self.recv_buf },
            Self,
            self,
            recvCallback,
        );
    }

    fn recvCallback(
        ud: ?*Self,
        loop: *xev.Loop,
        c: *xev.Completion,
        s: *xev.UDP.State,
        addr: net.Address,
        udp: xev.UDP,
        buf: xev.ReadBuffer,
        r: xev.ReadError!usize,
    ) xev.CallbackAction {
        _ = s;
        _ = udp;
        _ = buf;
        const self = ud.?;
        if (!self.running) return .disarm;

        const len = r catch |e| {
            if (e != error.WouldBlock and e != error.OperationCanceled and e != error.EOF) {
                err_handler.reportError(.transport, "UDP recv error", e);
            }
            return foundation.readiness.repeat(loop, c, self.running);
        };

        const ctx = self.callback_ctx orelse return .disarm;
        const receive = self.recv_callback orelse return .disarm;
        if (len > 0) receive(ctx, self.recv_buf[0..len], addr);
        self.receiveAvailable(ctx, receive);
        if (self.running) {
            if (self.drive_callback) |drive| drive(ctx);
        }
        return foundation.readiness.repeat(loop, c, self.running);
    }

    /// xev's read has completed and will only rearm on return. Consume packets
    /// already in the socket without waiting for more, so a game tick can be
    /// packed into fewer QUIC packets without delaying a lone request.
    fn receiveAvailable(self: *Self, ctx: *anyopaque, receive: RecvCallback) void {
        for (1..burst_limit) |_| {
            if (!self.running) return;
            var storage: std.posix.sockaddr.storage = undefined;
            var addr_len: std.posix.socklen_t = @sizeOf(@TypeOf(storage));
            const n = std.c.recvfrom(self.udp.fd, &self.recv_buf, self.recv_buf.len, std.c.MSG.DONTWAIT, @ptrCast(&storage), &addr_len);
            if (n < 0) {
                switch (std.c.errno(n)) {
                    .INTR => continue,
                    .AGAIN => return,
                    else => {
                        err_handler.reportError(.transport, "UDP receive burst failed", error.ReceiveFailed);
                        return;
                    },
                }
            }
            if (n == 0) continue;
            const from = net.fromSockAddrStorage(&storage) catch continue;
            receive(ctx, self.recv_buf[0..@intCast(n)], from);
        }
    }

    fn timerCallback(
        ud: ?*Self,
        loop: *xev.Loop,
        completion: *xev.Completion,
        result: xev.Timer.RunError!void,
    ) xev.CallbackAction {
        _ = loop;
        _ = completion;

        const self = ud orelse return .disarm;
        self.timer_deadline_ms = null;
        if (!self.running) return .disarm;
        result catch return .disarm;

        self.in_timer = true;
        if (self.drive_callback) |cb| {
            if (self.callback_ctx) |ctx| cb(ctx);
        }
        self.in_timer = false;
        if (self.running) self.armTimer();
        return .disarm;
    }
};

test "a UDP burst drives bounded batches without pushing back the current deadline" {
    const Probe = struct {
        received: usize = 0,
        drives: usize = 0,
        previous: usize = 0,
        ordered: bool = true,
        largest: usize = 0,

        fn receive(ud: *anyopaque, data: []const u8, _: net.Address) void {
            const state: *@This() = @ptrCast(@alignCast(ud));
            if (data.len != 1 or data[0] != state.received) state.ordered = false;
            state.received += 1;
        }

        fn drive(ud: *anyopaque) void {
            const state: *@This() = @ptrCast(@alignCast(ud));
            state.drives += 1;
            state.largest = @max(state.largest, state.received - state.previous);
            state.previous = state.received;
        }
    };

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var io_loop = try IoLoop.init(std.testing.allocator, .{ 127, 0, 0, 1 }, 0, &loop, null);
    defer io_loop.deinit();
    var probe = Probe{};
    io_loop.setCallbacks(&probe, Probe.receive, Probe.drive, 10_000);
    io_loop.updateTimer(8_000);
    try std.testing.expect(io_loop.timer_deadline_ms == null);
    io_loop.start();
    const deadline = io_loop.timer_deadline_ms.?;
    io_loop.updateTimer(10_000);
    try std.testing.expectEqual(deadline, io_loop.timer_deadline_ms.?);

    // All datagrams are already waiting when the read is submitted. The
    // second batch must remain observable even without a new sender.
    const count = burst_limit + 1;
    for (0..count) |i| try io_loop.send(&.{@intCast(i)}, io_loop.getLocalAddr());
    for (0..512) |_| {
        try loop.run(.no_wait);
        if (probe.received == count) break;
    }
    try std.testing.expectEqual(count, probe.received);
    try std.testing.expect(probe.ordered);
    try std.testing.expect(probe.drives >= 2);
    try std.testing.expect(probe.largest > 1 and probe.largest <= burst_limit);
    io_loop.updateTimer(100);
    try std.testing.expect(io_loop.timer_deadline_ms.? < deadline);
}

test "async UDP writes own the tail, preserve order and resume the pump once" {
    const t = std.testing;
    const Probe = struct {
        drives: usize = 0,
        fn receive(_: *anyopaque, _: []const u8, _: net.Address) void {}
        fn drive(ud: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ud));
            self.drives += 1;
        }
    };
    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var sender = try IoLoop.init(t.allocator, .{ 127, 0, 0, 1 }, 0, &loop, null);
    defer sender.deinit();
    // An outgoing QUIC socket owns its port, even when the kernel chose it.
    try t.expectError(error.BindFailed, socket.bind(sender.getLocalAddr(), .shared_udp));
    var sink = try IoLoop.init(t.allocator, .{ 127, 0, 0, 1 }, 0, &loop, null);
    defer sink.deinit();
    var probe: Probe = .{};
    sender.setCallbacks(&probe, Probe.receive, Probe.drive, 10_000);
    sender.start();

    // Enter the same state as a short kernel send without trying to fill a
    // platform-dependent socket buffer. Later packets must not bypass it.
    const dest = sink.getLocalAddr();
    try sender.pending.append(t.allocator, &.{.{ .data = "a", .dest = dest }});
    sender.writeFront();
    var tail = [_]u8{ 'b', 'c' };
    try sender.sendBatch(&.{
        .{ .data = tail[0..1], .dest = dest },
        .{ .data = tail[1..], .dest = dest },
    });
    @memset(&tail, 'x');
    try t.expectEqual(3, sender.pending.stats().pending);
    for (0..200) |_| {
        try loop.run(.no_wait);
        if (!sender.hasPendingSends()) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    }
    try t.expect(!sender.hasPendingSends());
    try t.expectEqual(1, probe.drives);
    for ("abc") |expected| {
        var data: [8]u8 = undefined;
        const n = std.c.recvfrom(sink.udp.fd, &data, data.len, std.c.MSG.DONTWAIT, null, null);
        try t.expectEqual(1, n);
        try t.expectEqual(expected, data[0]);
    }
}
