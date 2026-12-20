//! Keep a single outstanding registration for a repeating readiness watcher.
const std = @import("std");
const xev = @import("xev");

pub fn repeat(loop: *xev.Loop, completion: *xev.Completion, enabled: bool) xev.CallbackAction {
    if (!enabled) return .disarm;
    if (comptime xev.backend != .kqueue) return .rearm;

    // In libxev 9ce8e8e, kevent can return a ready fd while submitting
    // changes. That completion takes a different path from an ordinary
    // event: implicit .rearm can leave it dead in userspace but live in
    // kqueue, then enqueue it again while active. Explicitly submit the
    // next operation and retire the old watch, as for one-shot reads.
    loop.add(completion);
    return .disarm;
}

test "a notification ready at submission remains armed exactly once" {
    if (comptime xev.backend != .kqueue) return error.SkipZigTest;
    const Counter = struct {
        count: u32 = 0,

        fn notify(ud: ?*@This(), loop: *xev.Loop, completion: *xev.Completion, result: xev.Async.WaitError!void) xev.CallbackAction {
            result catch return .disarm;
            const self = ud.?;
            self.count += 1;
            return repeat(loop, completion, self.count < 8);
        }
    };

    var loop = try xev.Loop.init(.{});
    defer loop.deinit();
    var source = try xev.Async.init();
    defer source.deinit();
    var counter = Counter{};
    var completion: xev.Completion = .{};
    source.wait(&loop, &completion, Counter, &counter, Counter.notify);
    for (1..9) |i| {
        // Notify *before* entering the loop so kqueue observes readiness
        // in the EV_ADD call, without a race with another thread.
        try source.notify();
        try loop.run(.no_wait);
        try std.testing.expectEqual(i, counter.count);
        try std.testing.expectEqual(i < 8, completion.state() == .active);
    }
}
