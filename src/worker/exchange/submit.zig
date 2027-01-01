//! Resolve once, preflight every fallible allocation, send, then commit
//! synchronously. No quota is charged until the transport supplies a handle.
const std = @import("std");
const backend = @import("../../backend/mod.zig");
const err_handler = @import("../../foundation/mod.zig").err;
const protocol = @import("../../protocol/mod.zig");
const inflight = @import("../inflight.zig");
const ConnectionContext = @import("../connection.zig").ConnectionContext;
const Target = @This();

realm: backend.RealmId,
transport: backend.BackendTransport,

pub fn resolve(router: *backend.Router, realm: backend.RealmId, route: backend.RouteId) !Target {
    const scope = backend.ScopedRoute.scoped(realm, route);
    const transport = router.getOrInstall(scope) catch |err| {
        std.log.warn("[ROUTE] cannot resolve backend: realm={} group=0x{x} route=0x{x} error={}", .{ realm, route.group, route.route_key, err });
        return err;
    };
    return .{ .realm = realm, .transport = transport };
}

const Request = union(enum) {
    service: struct { ctx: *ConnectionContext, stream_id: u64, mode: protocol.frame.ResponseMode, fin: bool },
    auth: struct { ctx: *ConnectionContext, stream_id: u64 },
    lifecycle,
};

const Error = inflight.ReserveError || error{Unavailable};

pub fn open(target: Target, tables: *inflight.Tables, now: u64, bytes: []const u8, request: Request) Error!inflight.StreamKey {
    const realm = target.realm;
    try tables.reserve(if (request == .auth) .auth else .route, realm);
    // Auth already owns a complete control input. Lifecycle events have none.
    if (request == .service) request.service.ctx.reserveInboundExchange() catch return error.Busy;
    const fin = request != .service or request.service.fin;
    const stream = target.transport.sendStream(null, bytes, fin) catch |err| {
        err_handler.reportError(.session, "Failed to open backend stream", err);
        return error.Unavailable;
    };
    const key = inflight.StreamKey{ .transport = target.transport.id(), .stream = stream };
    switch (request) {
        .auth => |a| tables.commitAuth(key, .{
            .client = .{ .session = a.ctx.session_handle, .stream_id = a.stream_id },
            .realm = realm,
            .buffer = .empty,
            .created_at = now,
            // A STOP can precede OPEN. Keep it until the backend decision,
            // even after transport FIN retires this stream from the input table.
            .response_suppressed = a.ctx.responseClosed(a.stream_id),
        }),
        .lifecycle => tables.commitRoute(key, .{ .owner = null, .realm = realm, .last_active_at = now }),
        .service => |s| {
            // 在首批回复到达前接管流控，避免协议栈先自动扩窗。
            _ = target.transport.updateCredit(stream, false);
            const input = s.ctx.registerInboundExchangeAssumeCapacity(s.stream_id, if (fin) .complete else .{
                .service = .{ .key = key, .response_mode = s.mode },
            });
            tables.commitRoute(key, .{
                .owner = .{ .session = s.ctx.session_handle, .stream_id = s.stream_id },
                .request_done = fin,
                .response_suppressed = s.mode == .none or input.response_closed,
                .realm = realm,
                .last_active_at = now,
            });
        },
    }
    return key;
}
