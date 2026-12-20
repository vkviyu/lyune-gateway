//! Native macOS client SDK linkage. No system-wide toolchain changes.
const std = @import("std");
const builtin = @import("builtin");

/// Zig's bundled cross headers do not include SystemConfiguration, which
/// c-ares uses for macOS DNS discovery. Keep the native lookup untouched.
pub fn addGatewayFrameworks(b: *std.Build, target: *const std.Target, module: *std.Build.Module) void {
    if (target.os.tag != .macos or (builtin.os.tag == .macos and builtin.cpu.arch == target.cpu.arch)) return;
    const configured = b.sysroot orelse b.graph.environ_map.get("SDKROOT");
    const sdk = if (configured != null and std.fs.path.isAbsolute(configured.?))
        configured.?
    else
        std.zig.system.darwin.getSdk(b.allocator, b.graph.io, target) orelse return;
    // The matching availability macros and libDER must be found before
    // Zig's bundled Darwin system headers when targeting a different CPU.
    module.addIncludePath(.{ .cwd_relative = b.pathJoin(&.{ sdk, "usr/include" }) });
    module.addSystemFrameworkPath(.{ .cwd_relative = b.pathJoin(&.{ sdk, "System/Library/Frameworks" }) });
}

/// The Zig 0.16 Mach-O linker does not accept an exported-symbols list.
/// Use Apple's linker so static TLS assembly and runtime symbols stay private.
pub fn linkClient(b: *std.Build, target: *const std.Target, core: *std.Build.Step.Compile, quic: *std.Build.Step.Compile, tls: @import("openssl.zig")) std.Build.LazyPath {
    const arch = if (target.cpu.arch == .aarch64) "arm64" else "x86_64";
    const min = target.os.version_range.semver.min;
    const link = b.addSystemCommand(&.{ "cc", "-dynamiclib", "-arch", arch });
    link.setName("Link macOS client SDK");
    link.addArg(b.fmt("-mmacosx-version-min={d}.{d}.{d}", .{ min.major, min.minor, min.patch }));
    link.addArgs(&.{
        "-Wl,-dead_strip",
        "-Wl,-install_name,@rpath/liblyune_client.dylib",
        "-Wl,-exported_symbol,_lyune_client_*",
        "-Xlinker",
        "-force_load",
        "-Xlinker",
    });
    link.addFileArg(darwinArchive(b, core));
    link.addFileArg(darwinArchive(b, quic));
    link.addFileArg(tls.output.path(b, "libssl.a"));
    link.addFileArg(tls.output.path(b, "libcrypto.a"));
    link.addArg("-o");
    return link.addOutputFileArg("liblyune_client.dylib");
}

/// Apple ld requires 8-byte aligned Mach-O members. Repack Zig's archives
/// without extracting files, since picoquic includes duplicate basenames.
fn darwinArchive(b: *std.Build, lib: *std.Build.Step.Compile) std.Build.LazyPath {
    const ar = b.addSystemCommand(&.{ b.graph.zig_exe, "ar", "--format=darwin", "qcsL" });
    const output = ar.addOutputFileArg(lib.out_filename);
    ar.addFileArg(lib.getEmittedBin());
    return output;
}
