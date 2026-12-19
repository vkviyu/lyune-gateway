//! Zig 0.16 bundles libc++ headers that fail with the macOS 27 SDK on this
//! toolchain. Select installed 26.x headers for that combination only. Explicit
//! libc/sysroot settings always win, and no developer tool settings are changed.
const std = @import("std");
const builtin = @import("builtin");

pub fn libcFile(b: *std.Build, target: std.Build.ResolvedTarget) ?std.Build.LazyPath {
    if (builtin.os.tag != .macos or target.result.os.tag != .macos) return null;
    if (builtin.zig_version.major != 0 or builtin.zig_version.minor != 16) return null;
    if (b.libc_file != null or b.sysroot != null or b.graph.environ_map.get("ZIG_LIBC") != null) return null;
    const sdk = selectSdk(b, &target.result) orelse return null;
    const include = b.pathJoin(&.{ sdk, "usr/include" });
    std.Io.Dir.accessAbsolute(b.graph.io, b.pathJoin(&.{ include, "stdlib.h" }), .{}) catch return null;
    const contents = b.fmt(
        \\include_dir={s}
        \\sys_include_dir={s}
        \\crt_dir=
        \\msvc_lib_dir=
        \\kernel32_lib_dir=
        \\gcc_dir=
        \\
    , .{ include, include });
    return b.addWriteFiles().add("macos-libc.txt", contents);
}

fn selectSdk(b: *std.Build, target: *const std.Target) ?[]const u8 {
    if (b.graph.environ_map.get("SDKROOT")) |explicit| {
        return if (std.fs.path.isAbsolute(explicit)) explicit else null;
    }
    const io = b.graph.io;
    const darwin = std.zig.system.darwin;
    if (!darwin.isSdkInstalled(b.allocator, io)) return null;
    const installed = darwin.getSdk(b.allocator, io, target) orelse return null;
    const real = std.Io.Dir.realPathFileAbsoluteAlloc(io, installed, b.allocator) catch return null;
    if (!std.mem.startsWith(u8, std.fs.path.basename(real), "MacOSX27.")) return null;
    const dir = std.fs.path.dirname(real) orelse return null;
    const fallback = b.pathJoin(&.{ dir, "MacOSX26.sdk" });
    return std.Io.Dir.realPathFileAbsoluteAlloc(io, fallback, b.allocator) catch null;
}
