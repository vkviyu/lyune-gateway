//! Carry send pressure across a forwarded exchange one direction at a time.
//! The receiving transport owns credit. The Worker only remembers which
//! exchanges need another check when the sender has no more credit to spend.
const inflight = @import("inflight.zig");
const DataPlane = @import("data_plane.zig").DataPlane;
const Transport = @import("../backend/mod.zig").BackendTransport;
const Session = @import("../session/mod.zig").TransportSession;
const Direction = enum { request, response };

pub fn forwarded(tables: *inflight.Tables, key: inflight.StreamKey, client: *const Session, stream: u64, backend: Transport, direction: Direction) void {
    var paused = tables.paused.get(key) orelse inflight.Paused{};
    const was = paused;
    switch (direction) {
        .request => paused.request = client.updateCredit(stream, backend.congested(key.stream, was.request)),
        .response => paused.response = backend.updateCredit(key.stream, client.congested(stream, was.response)),
    }
    if (paused.request == was.request and paused.response == was.response) return;
    if (paused.request or paused.response) {
        tables.paused.put(tables.allocator, key, paused) catch {
            // Never leave a source suspended without a wakeup record.
            if (direction == .request) {
                _ = client.updateCredit(stream, false);
            } else {
                _ = backend.updateCredit(key.stream, false);
            }
            return;
        };
        if ((!was.request and paused.request) or (!was.response and paused.response)) tables.pauses +|= 1;
    } else _ = tables.paused.swapRemove(key);
}

/// Never borrow a transport callback buffer or update the idle deadline here.
pub fn resumePaused(plane: *DataPlane) void {
    const tables = &plane.inflight;
    var budget = @min(tables.paused.count(), 256);
    while (budget > 0 and tables.paused.count() != 0) : (budget -= 1) {
        if (tables.resume_cursor >= tables.paused.count()) tables.resume_cursor = 0;
        const i = tables.resume_cursor;
        const key = tables.paused.keys()[i];
        const paused = &tables.paused.values()[i];
        const route = tables.lookupRoute(key).?;
        const owner = route.owner.?;
        const ctx = plane.conn_manager.getByHandle(owner.session) orelse {
            tables.paused.swapRemoveAt(i);
            continue;
        };
        const backend = plane.backends.registry.findById(key.transport) orelse {
            _ = ctx.transport.updateCredit(owner.stream_id, false);
            tables.paused.swapRemoveAt(i);
            continue;
        };
        if (paused.request) {
            paused.request = !route.request_done and ctx.transport.updateCredit(owner.stream_id, backend.congested(key.stream, true));
        }
        if (paused.response) {
            paused.response = !route.response_done and backend.updateCredit(key.stream, !route.response_suppressed and ctx.transport.congested(owner.stream_id, true));
        }
        if (!paused.request and !paused.response) {
            tables.paused.swapRemoveAt(i);
        } else tables.resume_cursor += 1;
    }
}
