//! 一条路由可以同时拨号多个副本。首个成功即可发送，只有全部失败才能判定本轮不可用。
//! 只保存 resolve 的一次性通知，不缓存客户端请求或重放数据。
const std = @import("std");
const transport = @import("transport.zig");
const TransportError = transport.TransportError;

pub const Readiness = struct {
    connecting: usize = 0,
    last_error: TransportError = TransportError.ConnectionFailed,
    notification: transport.ResolveSlot = .{},

    /// 已就绪的路由由调用方同步返回。这里处理仍在拨号或全部处于退避的路由。
    pub fn wait(self: *Readiness, callback: transport.ResolveCallback) void {
        if (self.connecting == 0) return callback.complete(self.last_error);
        self.notification.wait(callback);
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
        self.notification.complete(err);
    }
};

test "resolve waits for the first success or last failure of the route" {
    const Probe = @import("testing.zig").ResolveProbe;
    var probe = Probe{};
    var readiness = Readiness{};
    readiness.started();
    readiness.started();
    readiness.started();
    readiness.wait(probe.callback());
    var duplicate = Probe{};
    readiness.wait(duplicate.callback());
    try std.testing.expectEqual(1, duplicate.count);
    try std.testing.expectEqual(TransportError.ResolvePending, duplicate.err.?);
    readiness.finished(TransportError.Timeout);
    try std.testing.expectEqual(0, probe.count);
    readiness.finished(null);
    try std.testing.expectEqual(1, probe.count);
    try std.testing.expectEqual(null, probe.err);
    readiness.finished(TransportError.ConnectionFailed);
    try std.testing.expectEqual(1, probe.count);

    readiness.started();
    readiness.started();
    readiness.wait(probe.callback());
    readiness.finished(TransportError.ConnectionFailed);
    try std.testing.expectEqual(1, probe.count);
    readiness.finished(TransportError.Timeout);
    try std.testing.expectEqual(2, probe.count);
    try std.testing.expectEqual(TransportError.Timeout, probe.err.?);
    // 全部副本处于退避时不会挂起无主回调。
    readiness.wait(probe.callback());
    try std.testing.expectEqual(3, probe.count);
    try std.testing.expectEqual(1, duplicate.count);
}
