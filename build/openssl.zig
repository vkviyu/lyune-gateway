//! One static, target-specific OpenSSL build for picoquic, WSS, NATS and the SDK.
const std = @import("std");
const OpenSSL = @This();

source: std.Build.LazyPath,
output: std.Build.LazyPath,

pub fn init(b: *std.Build, target: std.Build.ResolvedTarget) OpenSSL {
    const source = b.dependency("openssl", .{}).path(".");
    const build = b.addSystemCommand(&.{"sh"});
    build.setName("Build static OpenSSL");
    build.addFileArg(b.path("build/openssl.sh"));
    build.addArg(b.graph.zig_exe);
    build.addArg(target.result.zigTriple(b.allocator) catch @panic("out of memory"));
    build.addDirectoryArg(source);
    return .{ .source = source, .output = build.addOutputDirectoryArg("openssl") };
}

pub fn include(self: OpenSSL, b: *std.Build, module: *std.Build.Module) void {
    // The generated configuration must take precedence over system headers.
    module.addIncludePath(self.output.path(b, "include"));
    module.addIncludePath(self.source.path(b, "include"));
}

pub fn link(self: OpenSSL, b: *std.Build, module: *std.Build.Module) void {
    self.include(b, module);
    module.addObjectFile(self.output.path(b, "libssl.a"));
    module.addObjectFile(self.output.path(b, "libcrypto.a"));
}
