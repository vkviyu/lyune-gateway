//! Retire service and auth exchanges only after detaching their table entries.
//! The peer that terminated a direction determines which half still needs a signal.
const std = @import("std");
const SessionHandle = @import("../../session/mod.zig").SessionHandle;
const Recv = @import("../../backend/mod.zig").transport.TransportRecv;
const DataPlane = @import("../data_plane.zig").DataPlane;
const inflight = @import("../inflight.zig");
const egress = @import("../egress.zig");

/// Discard the backend stream and release a detached authentication attempt.
/// The client control is already complete. Ingress owns its EOF marker
/// until the transport delivers FIN or RESET.
pub fn rejectAuth(plane: *DataPlane, item: inflight.DetachedAuth, reason: ?[]const u8) void {
    var pending = item.pending;
    defer pending.buffer.deinit(plane.allocator);
    defer plane.cancelBackendStream(item.key);
    const message = reason orelse return; // Session is already closing.
    if (!pending.response_suppressed) {
        plane.replyControl(pending.client.session, pending.client.stream_id, .auth_failure, message);
    }
}

pub fn handleControl(plane: *DataPlane, key: inflight.StreamKey, event: Recv) void {
    // Auth requests are submitted in full. STOP only closes that direction.
    if (event.kind == .stop_sending and plane.inflight.hasAuth(key)) return;
    if (plane.inflight.takeAuth(key)) |pending| {
        const reason = if (event.kind == .unavailable) "authentication backend unavailable" else "backend reset stream";
        return rejectAuth(plane, .{ .key = key, .pending = pending }, reason);
    }
    if (plane.inflight.lookupRoute(key)) |route| {
        if (event.kind == .unavailable) return failRoute(plane, key, "backend unavailable");
        if (event.kind == .stream_reset) return failRoute(plane, key, null);
        if (!route.request_done) {
            stopUpload(plane, route);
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

/// Only unfinished uploads need a STOP. A complete service request, like
/// an auth request, must reject any second OPEN before its transport FIN.
fn stopUpload(plane: *DataPlane, route: inflight.Route) void {
    if (route.request_done) return;
    const owner = route.owner orelse return;
    const ctx = plane.conn_manager.getByHandle(owner.session) orelse return;
    if (route.response_suppressed) ctx.resetOpenResponse(owner.stream_id);
    const active = ctx.inboundExchange(owner.stream_id);
    const received_fin = if (active) |entry| entry.input == .service and entry.input.service.transport_fin else false;
    if (!received_fin) ctx.transport.stopReceive(owner.stream_id, 0);
    ctx.markInputStopped(owner.stream_id);
    ctx.retireInput(owner.stream_id);
}

pub fn failRoute(plane: *DataPlane, key: inflight.StreamKey, message: ?[]const u8) void {
    const route = plane.inflight.takeRoute(key) orelse return;
    rejectRoute(plane, .{ .key = key, .route = route }, message);
}

fn rejectRoute(plane: *DataPlane, item: inflight.DetachedRoute, message: ?[]const u8) void {
    plane.cancelBackendStream(item.key);
    const route = item.route;
    defer stopUpload(plane, route);
    if (route.response == .finished) return;
    if (route.responseTarget()) |target| {
        if (message != null and route.response == .pending) {
            plane.replyControl(target.session, target.stream_id, .gateway_error, message.?);
        } else if (plane.conn_manager.getByHandle(target.session)) |ctx| {
            ctx.resetOpenResponse(target.stream_id);
        }
    }
}

/// The client has already ended the upload. Sending STOP back is unnecessary.
pub fn cancelUpload(plane: *DataPlane, key: inflight.StreamKey) void {
    const route = plane.inflight.takeRoute(key) orelse return;
    std.debug.assert(!route.request_done);
    plane.cancelBackendStream(key);
}

pub fn failTransport(plane: *DataPlane, failed: inflight.FailedStreams) void {
    egress.abortFailedPushes(plane, failed);
    _ = retireBatch(plane, .{ .failed = failed });
}

pub fn cancelSession(plane: *DataPlane, handle: SessionHandle) void {
    _ = retireBatch(plane, .{ .session = handle });
}

pub fn expire(plane: *DataPlane, now: u64) bool {
    if (!plane.inflight.expirationDue(now)) return false;
    return retireBatch(plane, .{ .expired_at = now });
}

fn retireBatch(plane: *DataPlane, filter: inflight.Filter) bool {
    var retired = false;
    var cursor = plane.inflight.sweep(filter);
    while (cursor.nextRoute()) |item| {
        retired = true;
        switch (filter) {
            .session => plane.cancelBackendStream(item.key),
            .expired_at => rejectRoute(plane, item, "backend response timeout"),
            .failed => rejectRoute(plane, item, "backend connection failed"),
        }
    }

    const message: ?[]const u8 = switch (filter) {
        .session => null,
        .expired_at => "authentication backend timeout",
        .failed => "authentication backend failed",
    };
    while (cursor.nextAuth()) |item| {
        retired = true;
        rejectAuth(plane, item, message);
    }
    cursor.finish();
    return retired;
}
