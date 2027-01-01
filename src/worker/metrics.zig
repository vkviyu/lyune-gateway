//! Worker snapshots for soak tests and tools/gateway-health.mjs. Keep tags
//! and field names stable. Expensive counters are read only for a sample.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const SendQueueStats = @import("../io/mod.zig").loop.SendQueueStats;
const DataPlane = @import("data_plane.zig").DataPlane;
const Sampler = @This();

const interval_us = 60 * std.time.us_per_s;
last_at_us: ?u64 = null,
last_request: u64 = 0,

fn due(self: Sampler, now: u64, request: u64) bool {
    const last = self.last_at_us orelse return true;
    return request != self.last_request or now -| last >= interval_us;
}

pub fn sample(self: *Sampler, plane: *DataPlane, now: u64, udp: SendQueueStats) void {
    const coordinator = plane.coordinator;
    const request = coordinator.metricRequest();
    if (!self.due(now, request)) return;
    if (request != self.last_request and plane.worker_id == 0) coordinator.sampleMembership();
    self.last_request = request;
    self.last_at_us = now;

    const clients = plane.conn_manager.stats();
    const pool_stats = plane.backends.poolStats();
    const packets = plane.coordinator.packetRouter().stats(plane.worker_id);
    const messages = plane.coordinator.messageRouter().stats(plane.worker_id);
    const pushes = &plane.egress.sessions;
    std.log.info(
        "[METRICS] worker={} clients={} exchanges={} frame_spills={} inflight_routes={} inflight_auth={}" ++
            " backend_connections={} recv_slots={}/{} pending_backend_failures={}" ++
            " client_udp_pending={} client_udp_peak={} client_udp_rejected={}" ++
            " datagrams_in={} datagrams_dropped={} push_sessions={} push_refused={}" ++
            " packets_enqueued={} packets_dropped={} messages_enqueued={} messages_dropped={}",
        .{
            plane.worker_id,
            plane.conn_manager.clientCount(),
            clients.exchanges,
            clients.frame_spills,
            plane.inflight.routeCount(),
            plane.inflight.authCount(),
            pool_stats.connections,
            pool_stats.recv_slots_used,
            pool_stats.recv_slots_capacity,
            pool_stats.pending_failures,
            udp.pending,
            udp.peak,
            udp.rejected,
            plane.datagrams.received,
            plane.datagrams.dropped,
            pushes.liveCount(),
            pushes.refused,
            packets.enqueued,
            packets.dropped,
            messages.enqueued,
            messages.dropped,
        },
    );
    if (plane.peer_links) |links| std.log.info(
        "[PEER_METRICS] worker={} sent={} refused={} inbound={} ready={} prewarm_attempts={}",
        .{ plane.worker_id, links.sent, links.refused, clients.peers, links.readyCount(), links.prewarm_attempts },
    );
    const routes = plane.backends.routeStats();
    const ready = coordinator.acceptsNewConnections() and !coordinator.shutdownRequested() and routes.ready == routes.published;
    std.log.info("[HEALTH] node={} worker={} workers={} request={} state={s} ready={} routes={} installed={} ready_routes={} install_failures={} paused_routes={} flow_pauses={} recv_control={} rejected_streams={} terminal_overflows={} timestamp={} sample={} pid={}", .{
        coordinator.nodeId(),         plane.worker_id,                  coordinator.workerCount(),          request,                            @tagName(coordinator.state()), ready,
        routes.published,             routes.installed,                 routes.ready,                       routes.install_failures,            plane.inflight.pausedCount(),  plane.inflight.pauses,
        pool_stats.recv_control_used, pool_stats.recv_rejected_streams, pool_stats.recv_terminal_overflows, foundation.time.timestampSeconds(), now,                           std.c.getpid(),
    });
    const relay = plane.backends.relayStats();
    if (relay.links > 0) std.log.info(
        "[NATS_METRICS] worker={} ready={}/{} streams={} waiting={} incoming={} outgoing={} rejected={} no_responders={} reconnects={}",
        .{ plane.worker_id, relay.ready, relay.links, relay.active, relay.waiting, relay.incoming, relay.outgoing, relay.rejected, relay.no_responders, relay.reconnects },
    );
}

test "metrics sample at startup, on request and after the interval" {
    const t = std.testing;
    var sampler = Sampler{};
    try t.expect(sampler.due(0, 0));
    sampler.last_at_us = 0;
    try t.expect(!sampler.due(interval_us - 1, 0));
    try t.expect(sampler.due(interval_us, 0));
    try t.expect(sampler.due(1, 3));
    sampler = .{ .last_at_us = 1, .last_request = 3 };
    try t.expect(!sampler.due(1, 3));
    try t.expect(!sampler.due(0, 3));
    try t.expect(sampler.due(1, 4));
}
