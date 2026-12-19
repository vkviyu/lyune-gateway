//! 一条路由可以同时拨号多个副本。首个成功即可发送，只有全部失败才能判定本轮不可用。
//! 只保存 resolve 的一次性通知，不缓存客户端请求或重放数据。
const std = @import("std");
const transport = @import("transport.zig");
const TransportError = transport.TransportError;

pub const Readiness = struct {
    const Waiter = struct { callback: transport.ResolveCallback, ctx: ?*anyopaque };

    allocator: std.mem.Allocator,
    connecting: usize = 0,
    last_error: TransportError = TransportError.ConnectionFailed,
    waiters: std.ArrayList(Waiter) = .empty,

    pub fn deinit(self: *Readiness) void {
        self.waiters.deinit(self.allocator);
    }

    /// 已就绪的路由由调用方同步返回。这里处理仍在拨号或全部处于退避的路由。
    pub fn wait(self: *Readiness, callback: transport.ResolveCallback, ctx: ?*anyopaque) void {
        if (self.connecting == 0) return callback(ctx, self.last_error);
        self.waiters.append(self.allocator, .{ .callback = callback, .ctx = ctx }) catch callback(ctx, TransportError.OutOfMemory);
    }

    pub fn started(self: *Readiness) void {
        self.connecting += 1;
    }

    pub fn finished(self: *Readiness, err: ?TransportError) void {
        std.debug.assert(self.connecting > 0);
        self.connecting -= 1;
        if (err) |failure| {
            self.last_error = failure;
            if (self.connecting != 0) return;
        }
        // 回调可重新 resolve。先转移本批通知的所有权，避免清空下一批等待者。
        var batch = self.waiters;
        self.waiters = .empty;
        defer batch.deinit(self.allocator);
        for (batch.items) |waiter| waiter.callback(waiter.ctx, err);
    }
};

test "resolve waits for the first success or last failure of the route" {
    const Probe = struct {
        count: usize = 0,
        err: ?TransportError = null,
        fn done(ctx: ?*anyopaque, err: ?TransportError) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.count += 1;
            self.err = err;
        }
    };
    var probe = Probe{};
    var readiness = Readiness{ .allocator = std.testing.allocator };
    defer readiness.deinit();
    readiness.started();
    readiness.started();
    readiness.started();
    readiness.wait(Probe.done, &probe);
    readiness.finished(TransportError.Timeout);
    try std.testing.expectEqual(0, probe.count);
    readiness.finished(null);
    try std.testing.expectEqual(1, probe.count);
    try std.testing.expectEqual(null, probe.err);
    readiness.finished(TransportError.ConnectionFailed);
    try std.testing.expectEqual(1, probe.count);

    readiness.started();
    readiness.started();
    readiness.wait(Probe.done, &probe);
    readiness.finished(TransportError.ConnectionFailed);
    try std.testing.expectEqual(1, probe.count);
    readiness.finished(TransportError.Timeout);
    try std.testing.expectEqual(2, probe.count);
    try std.testing.expectEqual(TransportError.Timeout, probe.err.?);
    // 全部副本处于退避时不会挂起无主回调。
    readiness.wait(Probe.done, &probe);
    try std.testing.expectEqual(3, probe.count);
}
