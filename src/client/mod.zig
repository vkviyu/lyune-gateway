//! Native client entry points. Only the library target loads the C ABI.
pub const Client = @import("client.zig").Client;
pub const abi = @import("abi.zig");

test {
    _ = @import("tests.zig");
}
