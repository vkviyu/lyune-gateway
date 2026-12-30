//! Worker owns the event loop. DataPlane holds the state shared by Raw QUIC
//! and WSS. Only the composition root needs the runtime types below.
pub const GatewayWorker = @import("worker.zig").GatewayWorker;
pub const PeerListener = @import("worker.zig").PeerListener;
pub const inflight = @import("inflight.zig");

test {
    @import("std").testing.refAllDecls(@This());
    _ = @import("worker.zig");
    _ = @import("data_plane.zig");
    _ = @import("placement.zig");
    _ = @import("auth.zig");
    _ = @import("lifecycle.zig");
    _ = @import("connection.zig");
    _ = @import("peer_link.zig");
    _ = @import("push_session.zig");
    _ = @import("tests/connection.zig");
    _ = @import("tests/ingress.zig");
    _ = @import("tests/push.zig");
    _ = @import("tests/multicast.zig");
    _ = @import("tests/peer.zig");
    _ = @import("tests/datagram.zig");
    _ = @import("tests/service.zig");
    _ = @import("tests/control.zig");
}
