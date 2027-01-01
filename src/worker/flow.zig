//! Carry send pressure across a forwarded exchange one direction at a time.
//! The receiving transport owns credit. The Worker only remembers which
//! exchanges need another check when the sender has no more credit to spend.
const inflight = @import("inflight.zig");
const DataPlane = @import("data_plane.zig").DataPlane;
const Transport = @import("../backend/mod.zig").BackendTransport;
const Session = @import("../session/mod.zig").TransportSession;
const Direction = enum { request, response };

pub fn forwarded(tables: *inflight.Tables, key: inflight.StreamKey, client: *const Session, stream: u64, backend: Transport, direction: Direction) void {
    const was = tables.pauseState(key);
    var paused = was;
    switch (direction) {
        .request => paused.request = client.updateCredit(stream, backend.congested(key.stream, was.request)),
        .response => paused.response = backend.updateCredit(key.stream, client.congested(stream, was.response)),
    }
    tables.setPaused(key, was, paused) catch {
        // Never leave a source suspended without a wakeup record.
        switch (direction) {
            .request => _ = client.updateCredit(stream, false),
            .response => _ = backend.updateCredit(key.stream, false),
        }
    };
}

/// Never borrow a transport callback buffer or update the idle deadline here.
pub fn resumePaused(plane: *DataPlane) void {
    const tables = &plane.inflight;
    const budget = @min(tables.pausedCount(), 256);
    for (0..budget) |_| {
        const entry = tables.nextPaused() orelse break;
        const paused = recheck(plane, entry.key, entry.route, entry.state);
        // A recheck can only preserve or release existing pauses.
        tables.setPaused(entry.key, entry.state, paused) catch unreachable;
    }
}

fn recheck(plane: *DataPlane, key: inflight.StreamKey, route: inflight.Route, was: inflight.Paused) inflight.Paused {
    const owner = route.owner.?;
    const ctx = plane.conn_manager.getByHandle(owner.session);
    const backend = plane.backends.findById(key.transport);
    var paused = inflight.Paused{};
    if (was.request and !route.request_done) {
        if (ctx) |client| {
            const blocked = if (backend) |target| target.congested(key.stream, true) else false;
            paused.request = client.transport.updateCredit(owner.stream_id, blocked);
        }
    }
    // A committed upload with a suppressed reply outlives its client. Release
    // the backend even when there is no client to check for pressure.
    if (was.response and route.response != .finished) {
        if (backend) |source| {
            const blocked = if (ctx) |client| !route.response_suppressed and client.transport.congested(owner.stream_id, true) else false;
            paused.response = source.updateCredit(key.stream, blocked);
        }
    }
    return paused;
}
