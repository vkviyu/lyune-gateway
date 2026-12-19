//! Build targets live here. Native toolchain configuration and source lists
//! are isolated under build/ so a dependency update does not change the graph.
const std = @import("std");
const Native = @import("build/native.zig");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const integration = b.option(bool, "enable-integration-tests", "Run tests that require external services") orelse false;
    const options = b.addOptions();
    options.addOption(bool, "enable_integration_tests", integration);

    const native = Native.init(b, target, optimize);
    const exe = native.gateway(b, options.createModule());
    b.installArtifact(exe);

    const run = b.addRunArtifact(exe);
    run.step.dependOn(b.getInstallStep());
    if (b.args) |args| run.addArgs(args);
    b.step("run", "Run the gateway").dependOn(&run.step);

    const tests = b.addTest(.{ .root_module = exe.root_module });
    if (native.libc) |file| tests.setLibCFile(file);
    const run_tests = b.addRunArtifact(tests);
    // External service state is not part of Zig's cache key.
    if (integration) run_tests.has_side_effects = true;
    b.step("test", "Run tests").dependOn(&run_tests.step);

    const client = b.addInstallArtifact(native.client(b), .{});
    b.step("client-sdk", "Build the native client library and C header").dependOn(&client.step);

    const release = b.step("release", "Build a self-contained release bundle");
    release.dependOn(&b.addInstallArtifact(exe, .{
        .dest_dir = .{ .override = .{ .custom = "release/bin" } },
    }).step);
    release.dependOn(&b.addInstallFileWithDir(
        b.path("config/gateway.json"),
        .{ .custom = "release/config" },
        "gateway.json",
    ).step);
}
