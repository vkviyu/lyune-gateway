//! Backend events are classified by the gateway's own tables, never by an
//! untrusted frame header. Completion and cancellation live in exchange/completion.zig.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const backend = @import("../backend/mod.zig");
const completion = @import("exchange/completion.zig");
const DataPlane = @import("data_plane.zig").DataPlane;
const inflight = @import("inflight.zig");
const auth = @import("auth.zig");
const egress = @import("egress.zig");
const Recv = backend.transport.TransportRecv;

/// Run after an I/O turn, outside the callbacks that own the receive slots.
/// Skip registry traversal when all transports are idle.
pub fn drainReady(plane: *DataPlane) void {
    if (plane.backends.idle()) return;
    var it = plane.backends.entries();
    while (it.next()) |entry| drain(plane, entry.transport, entry.scope.realm);
}

/// The event borrows a slot from its transport. Release it exactly once, even
/// when a handler rejects a push, stops a stream, or closes an exchange.
pub fn drain(plane: *DataPlane, transport: backend.BackendTransport, realm: foundation.realm.RealmId) void {
    while (transport.receive()) |result| {
        const event = switch (result) {
            .event => |recv| recv,
            .failure => |failure| {
                foundation.err.reportError(.session, "Failed to receive backend response", failure.err);
                completion.failTransport(plane, .{ .transport = transport.id(), .selector = failure.selector });
                // A scoped failure consumes one replica notification. Drain
                // its siblings before this turn's expiry scan. A closed
                // transport can keep returning a transport-wide failure.
                if (failure.selector.mask == 0) return;
                continue;
            },
        };
        defer transport.releaseRecv(event);

        const key = inflight.StreamKey{ .transport = transport.id(), .stream = event.stream_id };
        if (event.kind != .data) {
            completion.handleControl(plane, key, event);
        } else if (plane.inflight.authPtr(key)) |pending| {
            auth.collectAuthResponse(plane, key, pending, event.data, event.is_fin);
        } else if (plane.inflight.lookupRoute(key)) |route| {
            forwardResponse(plane, transport, key, route, event);
        } else if (event.peer_initiated) {
            egress.handlePush(plane, transport, realm, event);
        } else {
            std.log.warn("[ROUTE] orphan backend response: backend_stream={}", .{event.stream_id});
        }
    }
}

fn forwardResponse(plane: *DataPlane, transport: backend.BackendTransport, key: inflight.StreamKey, route: inflight.Route, event: Recv) void {
    if (route.response == .finished) return;
    if (route.responseTarget()) |target| {
        const ctx = plane.conn_manager.getByHandle(target.session) orelse {
            std.log.warn("[ROUTE] client gone before backend response: backend_stream={}", .{event.stream_id});
            return completion.failRoute(plane, key, null);
        };
        ctx.transport.write(target.stream_id, event.data, event.is_fin) catch |err| {
            foundation.err.reportError(.session, "Failed to write backend response to client", err);
            return completion.failRoute(plane, key, null);
        };
        if (event.is_fin) {
            ctx.noteResponseClosed(target.stream_id);
        } else @import("flow.zig").forwarded(&plane.inflight, key, &ctx.transport, target.stream_id, transport, .response);
    } else if (!event.is_fin) {
        // STOP on the client half still requires draining the backend response.
        _ = transport.updateCredit(key.stream, false);
    }

    // The request may still be uploading after a complete business response.
    if (event.is_fin) {
        plane.inflight.finish(key, .response, plane.nowUs());
    } else {
        plane.inflight.responseProgress(key, plane.nowUs());
    }
}
