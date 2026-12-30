//! Native dependencies shared by the gateway executable, its tests and the
//! client library. c-ares, NATS and the server-side WSS shim stay gateway-only.
const std = @import("std");
const sources = @import("sources.zig");
const OpenSSL = @import("openssl.zig");
const macos = @import("macos.zig");
const Compile = std.Build.Step.Compile;
const Native = @This();

target: std.Build.ResolvedTarget,
optimize: std.builtin.OptimizeMode,
xev: *std.Build.Module,
tls: OpenSSL,
quic: *Compile,

pub fn init(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode) Native {
    const options = .{ .target = target, .optimize = optimize };
    const xev = b.dependency("libxev", options).module("xev");
    const tls = OpenSSL.init(b, target);
    const quic = b.addLibrary(.{
        .name = "picoquic",
        .linkage = .static,
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const module = quic.root_module;
    inline for (.{ sources.picoquic_sources, sources.picotls_sources, sources.picotls_cifra_sources, sources.cifra_sources, sources.micro_ecc_sources }) |files| {
        module.addCSourceFiles(.{ .files = &files, .flags = &sources.c_flags });
    }
    module.addCSourceFile(.{ .file = b.path("src/quic/flow.c"), .flags = &sources.c_flags });
    includeQuic(b, module);
    tls.include(b, module);
    linkPlatform(module, target);
    b.installArtifact(quic);

    return .{
        .target = target,
        .optimize = optimize,
        .xev = xev,
        .tls = tls,
        .quic = quic,
    };
}

fn includeQuic(b: *std.Build, module: *std.Build.Module) void {
    for (sources.include_dirs) |path| module.addIncludePath(b.path(path));
}

fn linkPlatform(module: *std.Build.Module, target: std.Build.ResolvedTarget) void {
    if (target.result.os.tag == .linux) {
        for ([_][]const u8{ "pthread", "m", "dl" }) |name| module.linkSystemLibrary(name, .{});
    }
}

fn root(self: Native, b: *std.Build, source: []const u8) *std.Build.Module {
    const module = b.createModule(.{
        .root_source_file = b.path(source),
        .target = self.target,
        .optimize = self.optimize,
    });
    module.addImport("xev", self.xev);
    includeQuic(b, module);
    module.addCSourceFile(.{
        .file = b.path("src/quic/tls_init.c"),
        .flags = &.{ "-std=c11", "-fvisibility=hidden" },
    });
    module.link_libc = true;
    return module;
}

pub fn installClient(self: Native, b: *std.Build, step: *std.Build.Step) void {
    const module = self.root(b, "src/client_sdk.zig");
    module.addIncludePath(b.path("src/client"));
    step.dependOn(&b.addInstallHeaderFile(b.path("src/client/lyune_client.h"), "lyune_client.h").step);
    module.pic = true;
    if (self.target.result.os.tag == .macos) {
        const core = b.addLibrary(.{ .name = "lyune_client_core", .linkage = .static, .root_module = module });
        core.bundle_compiler_rt = true;
        const dylib = macos.linkClient(b, &self.target.result, core, self.quic, self.tls);
        step.dependOn(&b.addInstallLibFile(dylib, "liblyune_client.dylib").step);
        return;
    }
    module.linkLibrary(self.quic);
    self.tls.link(b, module);
    const lib = b.addLibrary(.{ .name = "lyune_client", .linkage = .dynamic, .root_module = module });
    lib.setVersionScript(b.addWriteFiles().add("client.map", "{ global: lyune_client_*; local: *; };"));
    step.dependOn(&b.addInstallArtifact(lib, .{}).step);
}

pub fn gateway(self: Native, b: *std.Build, options: *std.Build.Module) *Compile {
    const module = self.root(b, "src/main.zig");
    module.linkLibrary(self.quic);
    self.tls.link(b, module);
    module.addImport("build_options", options);
    macos.addGatewayFrameworks(b, &self.target.result, module);
    @import("nats.zig").add(b, module, self.target.result.os.tag);
    const ares = b.dependency("c_ares", .{});
    for ([_][]const u8{ "include", "src/lib", "src/lib/include" }) |path| {
        module.addIncludePath(ares.path(path));
    }
    module.addIncludePath(b.path("src"));
    module.addCSourceFiles(.{
        .root = ares.path("src/lib"),
        .files = &sources.c_ares_sources,
        .flags = &sources.c_ares_flags,
    });
    // Linux exposes SO_ATTACH_REUSEPORT_CBPF only with GNU extensions enabled.
    module.addCSourceFile(.{ .file = b.path("src/io/reuseport.c"), .flags = &.{ "-std=c11", "-D_GNU_SOURCE" } });
    module.addCSourceFile(.{ .file = b.path("src/wss/tls_shim.c"), .flags = &.{"-std=c11"} });
    linkPlatform(module, self.target);
    return b.addExecutable(.{ .name = "lyune_gateway", .root_module = module });
}
