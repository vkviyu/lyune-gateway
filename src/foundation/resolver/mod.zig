//! DNS 解析端口及默认 c-ares 适配器。实现仅引用接口，不回引本入口。
const contract = @import("interface.zig");

pub const ResolveError = contract.ResolveError;
pub const ResolveResult = contract.ResolveResult;
pub const ResolveCallback = contract.ResolveCallback;
pub const ResolveHandle = contract.ResolveHandle;
pub const Resolver = contract.Resolver;
pub const Cares = @import("cares.zig").CaresResolver;

test {
    @import("std").testing.refAllDecls(@This());
}
