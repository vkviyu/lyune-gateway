//! Native client entry points. Only the library target loads the C ABI.
const events = @import("events.zig");
const frame = @import("../protocol/mod.zig").frame;

pub const Message = events.Message;
pub const EventKind = events.Kind;
pub const RouteId = frame.RouteId;
pub const Destination = frame.DestKind;
pub const ControlType = frame.ControlType;
pub const ResponseMode = frame.ResponseMode;
pub const Client = @import("client.zig").Client;
pub const abi = @import("abi.zig");

test {
    _ = @import("tests.zig");
}
