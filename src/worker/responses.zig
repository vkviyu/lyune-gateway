//! Backend events are classified by the gateway's own tables, never by an
//! untrusted frame header. This module owns the side effects of retiring an
//! exchange. The inflight tables alone own deletion and quota accounting.

const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const backend = @import("../backend/mod.zig");
const SessionHandle = @import("../session/mod.zig").SessionHandle;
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
    while (true) {
        const event = transport.receive() catch |err| {
            foundation.err.reportError(.session, "Failed to receive backend response", err);
            const failed = inflight.FailedStreams{
                .transport = transport.id(),
                .selector = transport.failureSelector(),
            };
            egress.abortFailedPushes(plane, failed);
            _ = retireBatch(plane, .{ .failed = failed }, .connection_failed);
            return;
        } orelse return;
        defer transport.releaseRecv(event);

        const key = inflight.StreamKey{ .transport = transport.id(), .stream = event.stream_id };
        if (event.kind != .data) {
            handleControl(plane, key, event);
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
    if (route.response_done) return;
    if (route.responseTarget()) |target| {
        const ctx = plane.conn_manager.getByHandle(target.session) orelse {
            std.log.warn("[ROUTE] client gone before backend response: backend_stream={}", .{event.stream_id});
            return failRoute(plane, key, null);
        };
        ctx.transport.write(target.stream_id, event.data, event.is_fin) catch |err| {
            foundation.err.reportError(.session, "Failed to write backend response to client", err);
            return failRoute(plane, key, null);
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

fn handleControl(plane: *DataPlane, key: inflight.StreamKey, event: Recv) void {
    // Auth requests are submitted in full. STOP only closes that direction.
    if (event.kind == .stop_sending and plane.inflight.hasAuth(key)) return;
    if (plane.inflight.takeAuth(key)) |pending| {
        const reason = if (event.kind == .unavailable) "authentication backend unavailable" else "backend reset stream";
        return auth.reject(plane, .{ .key = key, .pending = pending }, reason);
    }
    if (plane.inflight.lookupRoute(key)) |route| {
        if (event.kind == .unavailable) return failRoute(plane, key, "backend unavailable");
        if (event.kind == .stream_reset) return failRoute(plane, key, null);
        if (!route.request_done) {
            retireRequest(plane, route);
            plane.inflight.finish(key, .request, plane.nowUs());
        }
        return;
    }
    if (event.peer_initiated) {
        // STOP_SENDING declines only the optional delivery report. A sender
        // can close that half while its DATA is still in flight.
        if (event.kind != .stop_sending) egress.abortBackendPush(plane, key);
    } else {
        std.log.warn("[ROUTE] control event for orphan backend stream={}", .{event.stream_id});
    }
}

/// STOP, RESET and failures retire the same input. Do not send a second STOP
/// if transport FIN arrived while the backend event was still queued.
fn retireRequest(plane: *DataPlane, route: inflight.Route) void {
    const owner = route.owner orelse return;
    const ctx = plane.conn_manager.getByHandle(owner.session) orelse return;
    // Reject incomplete no-response uploads with RESET before asking the sender
    // to stop. An already closed response is left untouched.
    if (route.response_suppressed) ctx.resetOpenResponse(owner.stream_id);
    if (!route.request_done) {
        const active = ctx.inboundExchange(owner.stream_id);
        const received_fin = if (active) |entry| entry.input == .service and entry.input.service.transport_fin else false;
        if (!received_fin) ctx.transport.stopReceive(owner.stream_id, 0);
        ctx.stopped_inputs.remember(owner.stream_id);
    }
    ctx.retireInput(owner.stream_id);
}

pub fn failRoute(plane: *DataPlane, key: inflight.StreamKey, message: ?[]const u8) void {
    const route = plane.inflight.takeRoute(key) orelse return;
    rejectRoute(plane, .{ .key = key, .route = route }, message);
}

fn rejectRoute(plane: *DataPlane, item: inflight.DetachedRoute, message: ?[]const u8) void {
    plane.cancelBackendStream(item.key);
    const route = item.route;
    defer retireRequest(plane, route);
    if (route.response_done) return;
    if (route.responseTarget()) |target| {
        if (message != null and !route.response_started) {
            plane.replyControl(target.session, target.stream_id, .gateway_error, message.?);
        } else if (plane.conn_manager.getByHandle(target.session)) |ctx| {
            ctx.resetOpenResponse(target.stream_id);
        }
    }
}

pub fn cancelSession(plane: *DataPlane, handle: SessionHandle) void {
    _ = retireBatch(plane, .{ .session = handle }, .session_closed);
}

pub fn expire(plane: *DataPlane, now: u64) bool {
    if (!plane.inflight.expirationDue(now)) return false;
    const retired = retireBatch(plane, .{ .expired_at = now }, .timeout);
    plane.inflight.refreshExpiryDeadline();
    return retired;
}

const Failure = enum { session_closed, timeout, connection_failed };

fn retireBatch(plane: *DataPlane, filter: inflight.Filter, reason: Failure) bool {
    var retired = false;
    var cursor = plane.inflight.sweep(filter);
    while (cursor.nextRoute()) |item| {
        retired = true;
        switch (reason) {
            .session_closed => plane.cancelBackendStream(item.key),
            .timeout => rejectRoute(plane, item, "backend response timeout"),
            .connection_failed => rejectRoute(plane, item, "backend connection failed"),
        }
    }

    const message: ?[]const u8 = switch (reason) {
        .session_closed => null,
        .timeout => "authentication backend timeout",
        .connection_failed => "authentication backend failed",
    };
    while (cursor.nextAuth()) |item| {
        retired = true;
        auth.reject(plane, item, message);
    }
    return retired;
}
