//! Build the upstream Unix static library sources in the gateway module.
//! This reuses its OpenSSL headers and archives. The native client stays independent.
const std = @import("std");

pub fn add(b: *std.Build, module: *std.Build.Module, os: std.Target.Os.Tag) void {
    const dep = b.dependency("nats_c", .{});
    for ([_][]const u8{ "src", "src/include", "src/unix", "src/glib" }) |path| {
        module.addIncludePath(dep.path(path));
    }
    const flags = [_][]const u8{
        "-std=gnu11",                     "-fPIC",        "-DNATS_STATIC", "-DNATS_HAS_TLS",
        "-DNATS_FORCE_HOST_VERIFICATION", "-D_REENTRANT",
    };
    // Replace only the NKey signing provider. The bundled crypto.c shifts
    // negative values, which traps in Debug and ReleaseSafe on .creds login.
    module.addCSourceFile(.{
        .file = b.path("src/backend/nats/credentials.c"),
        .flags = &flags,
    });
    module.addCSourceFiles(.{
        .root = dep.path("src"),
        .files = &sources,
        .flags = if (os == .macos) &(flags ++ .{"-DDARWIN"}) else &(flags ++ .{ "-DLINUX", "-D_GNU_SOURCE" }),
    });
}

// Keep in sync with the src, glib and unix globs in upstream src/CMakeLists.txt.
const sources = [_][]const u8{
    "asynccb.c",
    "buf.c",
    "comsock.c",
    "conn.c",
    "dispatch.c",
    "glib/glib.c",
    "glib/glib_async_cb.c",
    "glib/glib_dispatch_pool.c",
    "glib/glib_gc.c",
    "glib/glib_last_error.c",
    "glib/glib_ssl.c",
    "glib/glib_timer.c",
    "hash.c",
    "js.c",
    "jsm.c",
    "kv.c",
    "micro.c",
    "micro_client.c",
    "micro_endpoint.c",
    "micro_error.c",
    "micro_monitoring.c",
    "micro_request.c",
    "msg.c",
    "nats.c",
    "natstime.c",
    "nkeys.c",
    "nuid.c",
    "object.c",
    "opts.c",
    "parser.c",
    "pub.c",
    "srvpool.c",
    "stats.c",
    "status.c",
    "sub.c",
    "timer.c",
    "unix/cond.c",
    "unix/mutex.c",
    "unix/sock.c",
    "unix/thread.c",
    "url.c",
    "util.c",
};
