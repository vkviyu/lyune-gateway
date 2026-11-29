const std = @import("std");

const source_flags = &.{
    "-std=c++17",
    "-fvisibility=hidden",
    "-Wno-error",
};

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const source = b.dependency("source", .{});

    const generated = loadGeneratedSources(b, source.path("gen/sources.json"));
    const library = b.addLibrary(.{
        .name = "boringssl",
        .linkage = .static,
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .link_libcpp = true,
            .pic = true,
        }),
    });
    library.root_module.addIncludePath(source.path("include"));
    // Use the release's generated assembly on supported desktop targets, including
    // its P-256 implementation used when verifying ECDSA server certificates.
    const arch = target.result.cpu.arch;
    const os = target.result.os.tag;
    const use_asm = (arch == .aarch64 or arch == .x86_64) and (os == .macos or os == .linux);
    if (!use_asm) library.root_module.addCMacro("OPENSSL_NO_ASM", "1");
    for ([_][]const u8{ "bcm", "crypto", "ssl" }) |name| {
        const group = generated.value.object.get(name).?;
        addSources(library.root_module, source, group.object.get("srcs").?, source_flags, .cpp);
        if (use_asm) {
            if (group.object.get("asm")) |files| addSources(library.root_module, source, files, &.{}, .assembly_with_preprocessor);
        }
    }
    library.root_module.addCSourceFiles(.{
        .root = source.path(""),
        .files = &.{"decrepit/blowfish/blowfish.cc"},
        .flags = source_flags,
        .language = .cpp,
    });
    library.installHeadersDirectory(source.path("include"), "", .{});

    b.installArtifact(library);
}

fn loadGeneratedSources(b: *std.Build, path: std.Build.LazyPath) std.json.Parsed(std.json.Value) {
    const absolute_path = path.getPath3(b, null);
    const data = absolute_path.root_dir.handle.readFileAlloc(
        b.graph.io,
        absolute_path.sub_path,
        b.allocator,
        .limited(16 * 1024 * 1024),
    ) catch @panic("unable to read BoringSSL source manifest");
    return std.json.parseFromSlice(std.json.Value, b.allocator, data, .{}) catch
        @panic("unable to parse BoringSSL source manifest");
}

fn addSources(module: *std.Build.Module, source: *std.Build.Dependency, entries: std.json.Value, flags: []const []const u8, language: std.Build.Module.CSourceLanguage) void {
    var files = std.ArrayList([]const u8).empty;
    for (entries.array.items) |entry| {
        files.append(module.owner.allocator, entry.string) catch @panic("OOM");
    }
    module.addCSourceFiles(.{
        .root = source.path(""),
        .files = files.items,
        .flags = flags,
        .language = language,
    });
}
