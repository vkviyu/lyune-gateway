//! Native client library root (module imports are rooted at src/).
comptime {
    _ = @import("client/mod.zig").abi;
}
