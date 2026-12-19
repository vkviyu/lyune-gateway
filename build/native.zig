//! Native dependencies shared by the gateway executable, its tests and the
//! client library. c-ares and the server-side WSS shim stay gateway-only.
const std = @import("std");
const sources = @import("sources.zig");
const macos = @import("macos.zig");
const Compile = std.Build.Step.Compile;
const Native = @This();

target: std.Build.ResolvedTarget,
optimize: std.builtin.OptimizeMode,
xev: *std.Build.Module,
tls: *Compile,
tls_headers: std.Build.LazyPath,
quic: *Compile,
libc: ?std.Build.LazyPath,

pub fn init(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode) Native {
    const options = .{ .target = target, .optimize = optimize };
    const xev = b.dependency("libxev", options).module("xev");
    const tls_dep = b.dependency("boringssl", options);
    const tls = tls_dep.artifact("boringssl");
    const quic = b.addLibrary(.{
        .name = "picoquic",
        .linkage = .static,
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const libc = macos.libcFile(b, target);
    if (libc) |file| {
        tls.setLibCFile(file);
        quic.setLibCFile(file);
    }
    const module = quic.root_module;
    inline for (.{ sources.picoquic_sources, sources.picotls_sources, sources.picotls_cifra_sources, sources.cifra_sources, sources.micro_ecc_sources }) |files| {
        module.addCSourceFiles(.{ .files = &files, .flags = &sources.c_flags });
    }
    includeQuic(b, module);
    module.linkLibrary(tls);
    linkPlatform(module, target);
    b.installArtifact(quic);

    return .{
        .target = target,
        .optimize = optimize,
        .xev = xev,
        .tls = tls,
        .tls_headers = tls_dep.path("include"),
        .quic = quic,
        .libc = libc,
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
    module.linkLibrary(self.quic);
    module.linkLibrary(self.tls);
    return module;
}

pub fn client(self: Native, b: *std.Build) *Compile {
    const module = self.root(b, "src/client_sdk.zig");
    module.addIncludePath(b.path("src/client"));
    module.addCSourceFile(.{
        .file = b.path("src/client/tls_init.c"),
        .flags = &.{ "-std=c11", "-fvisibility=hidden" },
    });
    const lib = b.addLibrary(.{
        .name = "lyune_client",
        .linkage = .dynamic,
        .root_module = module,
    });
    if (self.libc) |file| lib.setLibCFile(file);
    lib.installHeader(b.path("src/client/lyune_client.h"), "lyune_client.h");
    return lib;
}

pub fn gateway(self: Native, b: *std.Build, options: *std.Build.Module) *Compile {
    const module = self.root(b, "src/main.zig");
    module.addImport("build_options", options);
    const ares = b.dependency("c_ares", .{});
    for ([_][]const u8{ "include", "src/lib", "src/lib/include" }) |path| {
        module.addIncludePath(ares.path(path));
    }
    module.addIncludePath(self.tls_headers);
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
    const exe = b.addExecutable(.{ .name = "lyune_gateway", .root_module = module });
    if (self.libc) |file| exe.setLibCFile(file);
    return exe;
}
