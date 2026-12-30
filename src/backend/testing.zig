//! 后端测试用的同步解析器、就绪通知记录器和小型接收池。
const std = @import("std");
const xev = @import("xev");
const foundation = @import("../foundation/mod.zig");

const pool_mod = @import("pool.zig");
const BackendPool = pool_mod.BackendPool;

const Resolver = foundation.resolver.Resolver;
const api = @import("transport.zig");

pub const ResolveProbe = struct {
    count: usize = 0,
    err: ?api.TransportError = null,

    pub fn callback(self: *ResolveProbe) api.ResolveCallback {
        return .{ .context = self, .callback = done };
    }

    fn done(ctx: ?*anyopaque, err: ?api.TransportError) void {
        const self: *ResolveProbe = @ptrCast(@alignCast(ctx.?));
        self.count += 1;
        self.err = err;
    }
};

pub const StaticResolver = struct {
    address: foundation.net.Address,

    pub fn resolve(
        self: *StaticResolver,
        host: []const u8,
        port: u16,
        callback: foundation.resolver.ResolveCallback,
        ctx: ?*anyopaque,
    ) foundation.resolver.ResolveError!foundation.resolver.ResolveHandle {
        _ = host;
        const addr = switch (self.address) {
            .ip4 => |ip4| foundation.net.initIp4(ip4.bytes, port),
            .ip6 => |ip6| foundation.net.initIp6(ip6.bytes, port),
        };
        callback(ctx, .{ .address = addr });
        return .{ .id = 0 };
    }

    pub fn cancel(self: *StaticResolver, handle: foundation.resolver.ResolveHandle) void {
        _ = self;
        _ = handle;
    }

    pub fn deinit(self: *StaticResolver) void {
        _ = self;
    }

    pub fn asResolver(self: *StaticResolver) Resolver {
        return foundation.resolver.Resolver.init(StaticResolver, self);
    }
};

/// 测试用的共享池：容量给小值，用例只关心连接与队列的账目。
pub fn testPool(loop: *xev.Loop) !BackendPool {
    return BackendPool.init(std.testing.allocator, loop, .{ .recv_slots = 8, .max_slots_per_conn = 8 });
}
