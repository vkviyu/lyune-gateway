//! Resolver implementations provide a cancellable lookup on their owner thread.
const net = @import("../net.zig");

pub const ResolveError = error{
    InvalidHost,
    NoAddress,
    ResolverFailed,
    Timeout,
    Canceled,
    OutOfMemory,
};

pub const ResolveResult = union(enum) {
    address: net.Address,
    err: ResolveError,
};

pub const ResolveCallback = *const fn (ctx: ?*anyopaque, result: ResolveResult) void;

pub const ResolveHandle = struct {
    id: u64,
};

pub const Resolver = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        resolve: *const fn (
            ptr: *anyopaque,
            host: []const u8,
            port: u16,
            callback: ResolveCallback,
            ctx: ?*anyopaque,
        ) ResolveError!ResolveHandle,
        cancel: *const fn (ptr: *anyopaque, handle: ResolveHandle) void,
        deinit: *const fn (ptr: *anyopaque) void,
    };

    pub fn init(comptime T: type, impl: *T) Resolver {
        const gen = struct {
            fn resolve(
                ptr: *anyopaque,
                host: []const u8,
                port: u16,
                callback: ResolveCallback,
                ctx: ?*anyopaque,
            ) ResolveError!ResolveHandle {
                const self: *T = @ptrCast(@alignCast(ptr));
                return self.resolve(host, port, callback, ctx);
            }

            fn cancel(ptr: *anyopaque, handle: ResolveHandle) void {
                const self: *T = @ptrCast(@alignCast(ptr));
                self.cancel(handle);
            }

            fn deinit(ptr: *anyopaque) void {
                const self: *T = @ptrCast(@alignCast(ptr));
                self.deinit();
            }
        };

        return .{
            .ptr = impl,
            .vtable = &.{
                .resolve = gen.resolve,
                .cancel = gen.cancel,
                .deinit = gen.deinit,
            },
        };
    }

    pub fn resolve(
        self: Resolver,
        host: []const u8,
        port: u16,
        callback: ResolveCallback,
        ctx: ?*anyopaque,
    ) ResolveError!ResolveHandle {
        return self.vtable.resolve(self.ptr, host, port, callback, ctx);
    }

    pub fn cancel(self: Resolver, handle: ResolveHandle) void {
        self.vtable.cancel(self.ptr, handle);
    }

    pub fn deinit(self: Resolver) void {
        self.vtable.deinit(self.ptr);
    }
};
