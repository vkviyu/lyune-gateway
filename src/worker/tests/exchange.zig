//! Two in-memory transports and a real data plane. Each operation records
//! its direction, stream and bytes so tests can assert exact cleanup.
const std = @import("std");
const control = @import("../../control/mod.zig");
const protocol = @import("../../protocol/mod.zig");
const backend = @import("../../backend/mod.zig");
const BackendTransport = backend.BackendTransport;
const StreamHandle = backend.transport.StreamHandle;
const client_session = @import("../../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const TransportSession = client_session.TransportSession;
const inflight = @import("../inflight.zig");
const codec = protocol.codec;
const bindings = @import("../bindings.zig");
const responses = @import("../responses.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;

const fixture = @import("fixture.zig");
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;

// Count all operations between checkpoints: an extra FIN, reset or close must fail the test.
pub const Trace = struct {
    pub const Op = enum { open, write, stop, reset, discard, close, invalidate, ephemeral };
    calls: usize = 0,
    fail_next_write: bool = false,
    blocked: bool = false,
    paused: bool = false,
    claimed: @import("../connection.zig").StreamHistory = .{},
    op: Op = undefined,
    stream: StreamHandle = undefined,
    fin: bool = false,
    bytes: [protocol.frame.MAX_FRAME_SIZE]u8 = undefined,
    len: usize = 0,

    fn record(self: *@This(), op: Op, stream: StreamHandle, bytes: []const u8, fin: bool) void {
        self.calls += 1;
        self.op = op;
        self.stream = stream;
        self.fin = fin;
        self.len = bytes.len;
        @memcpy(self.bytes[0..bytes.len], bytes);
    }

    pub fn expect(self: *@This(), op: Op, stream: StreamHandle, bytes: []const u8, fin: bool) !void {
        try std.testing.expectEqual(@as(usize, 1), self.calls);
        try std.testing.expectEqual(op, self.op);
        try std.testing.expectEqual(stream, self.stream);
        try std.testing.expectEqual(fin, self.fin);
        try std.testing.expectEqualSlices(u8, bytes, self.bytes[0..self.len]);
        self.calls = 0;
    }

    pub fn quiet(self: *const @This()) !void {
        try std.testing.expectEqual(@as(usize, 0), self.calls);
    }

    pub fn session(self: *@This()) TransportSession {
        return TransportSession.init(.raw_quic, self, &.{
            .input_ended = inputEnded,
            .claim_inbound_exchange = claim,
            .write = write,
            .congested = congested,
            .update_credit = updateCredit,
            .send_ephemeral = ephemeral,
            .reset_send = reset,
            .stop_receive = stop,
            .discard = discard,
            .close = close,
        }, null);
    }

    fn cast(ptr: *anyopaque) *Trace {
        return @ptrCast(@alignCast(ptr));
    }
    fn congested(ptr: *anyopaque, _: u64, _: bool) bool {
        return cast(ptr).blocked;
    }
    fn updateCredit(ptr: *anyopaque, _: u64, paused: bool) bool {
        cast(ptr).paused = paused;
        return paused;
    }
    fn inputEnded(ptr: *anyopaque, stream: u64) bool {
        return cast(ptr).claimed.contains(stream);
    }
    fn claim(ptr: *anyopaque, stream: u64) bool {
        cast(ptr).claimed.remember(stream);
        return true;
    }
    fn write(ptr: *anyopaque, stream: u64, bytes: []const u8, fin: bool) TransportSession.Error!void {
        const trace = cast(ptr);
        if (trace.fail_next_write) {
            trace.fail_next_write = false;
            return error.StreamWriteFailed;
        }
        trace.record(.write, stream, bytes, fin);
    }
    fn ephemeral(ptr: *anyopaque, data: []const u8) TransportSession.Error!void {
        cast(ptr).record(.ephemeral, 0, data, false);
    }
    fn reset(ptr: *anyopaque, stream: u64, _: u64) void {
        cast(ptr).record(.reset, stream, "", false);
    }
    fn stop(ptr: *anyopaque, stream: u64, _: u64) void {
        cast(ptr).record(.stop, stream, "", false);
    }
    fn discard(ptr: *anyopaque, stream: u64, _: u64) void {
        cast(ptr).record(.discard, stream, "", false);
    }
    fn close(ptr: *anyopaque, _: u64) void {
        cast(ptr).record(.close, 0, "", false);
    }
};

const err_handler = @import("../../foundation/mod.zig").err;
const ReceiveErrors = struct {
    threadlocal var count: usize = 0;
    threadlocal var last: ?anyerror = null;

    fn record(ctx: err_handler.ErrorContext) void {
        count += 1;
        last = ctx.raw_error;
    }
};

const Backend = struct {
    sent: Trace = .{},
    next_stream: StreamHandle = 0,
    pending: ?backend.transport.TransportRecv = null,
    released: usize = 0,
    failures: []const backend.transport.StreamSelector = &.{},
    stopped_write: ?StreamHandle = null,

    pub fn congested(self: *@This(), _: StreamHandle, _: bool) bool {
        return self.sent.blocked;
    }
    pub fn updateCredit(self: *@This(), _: StreamHandle, paused: bool) bool {
        self.sent.paused = paused;
        return paused;
    }
    pub fn transport(self: *@This()) BackendTransport {
        return BackendTransport.init(@This(), self);
    }
    pub fn resolveImpl(_: *@This(), _: ?backend.transport.ResolveCallback) void {}
    pub fn sendStreamImpl(self: *@This(), handle: ?StreamHandle, bytes: []const u8, fin: bool) backend.TransportError!StreamHandle {
        if (handle != null and handle == self.stopped_write) return error.RequestStopped;
        const stream = handle orelse self.next_stream;
        if (handle == null) self.next_stream += 4;
        self.sent.record(if (handle == null) .open else .write, stream, bytes, fin);
        return stream;
    }
    pub fn receiveImpl(self: *@This()) ?backend.transport.Receive {
        if (self.failures.len != 0) {
            const selector = self.failures[0];
            self.failures = self.failures[1..];
            return .{ .failure = .{ .err = error.ConnectionFailed, .selector = selector } };
        }
        defer self.pending = null;
        return .{ .event = self.pending orelse return null };
    }
    pub fn releaseRecvImpl(self: *@This(), _: backend.transport.TransportRecv) void {
        self.released += 1;
    }
    pub fn invalidateStreamImpl(self: *@This(), stream: StreamHandle) void {
        self.sent.record(.invalidate, stream, "", false);
    }
};

pub const Fixture = struct {
    coordinator: control.Coordinator = undefined,
    worker: DataPlane = undefined,
    server: Backend = .{},
    client: Trace = .{},
    handler: client_session.Handler = undefined,
    session: SessionHandle = undefined,

    // Initialize in place because the registry, worker and handler borrow fixture members.
    pub fn init(self: *@This()) !void {
        self.worker = try fixture.startWorker(&self.coordinator, 1, self.server.transport());
        errdefer fixture.stopWorker(&self.worker);
        self.handler = bindings.handler(&self.worker);
        self.session = try self.handler.accept(self.client.session(), null);
    }

    pub fn deinit(self: *@This()) void {
        fixture.stopWorker(&self.worker);
    }

    pub fn context(self: *@This()) *@import("../connection.zig").ConnectionContext {
        return self.worker.conn_manager.getByHandle(self.session).?;
    }

    pub fn open(self: *@This(), session: SessionHandle, stream: u64) !inflight.StreamKey {
        var buf: [64]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const bytes = try encoder.encodeOpen(.service, test_route, .required, .{}, "request");
        self.handler.streamData(session, stream, bytes, false);
        const ctx = self.worker.conn_manager.getByHandle(session) orelse return error.SessionMissing;
        const active = ctx.inboundExchange(stream) orelse return error.OpenNotAccepted;
        if (active.input != .service) return error.BackendStreamMissing;
        const dest = active.input.service;
        try self.server.sent.expect(.open, dest.key.stream, bytes, false);
        try std.testing.expect(self.worker.inflight.lookupRoute(dest.key) != null);
        return dest.key;
    }

    pub fn deliver(self: *@This(), key: inflight.StreamKey, kind: backend.transport.RecvKind, bytes: []const u8, fin: bool) !void {
        const released = self.server.released;
        self.server.pending = .{ .stream_id = key.stream, .kind = kind, .data = bytes, .is_fin = fin };
        responses.drain(&self.worker, self.server.transport(), test_realm);
        try std.testing.expectEqual(released + 1, self.server.released);
    }

    pub fn response(self: *@This(), key: inflight.StreamKey, client: *Trace, stream: u64, payload: []const u8, fin: bool) !void {
        var buf: [64]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const bytes = try encoder.encodeData(.{ .eof = fin }, payload);
        try self.deliver(key, .data, bytes, fin);
        try client.expect(.write, stream, bytes, fin);
    }

    /// All scoped failures queued at entry must be handled in a single turn.
    pub fn failBackends(self: *@This(), failures: []const backend.transport.StreamSelector) !void {
        ReceiveErrors.count = 0;
        ReceiveErrors.last = null;
        err_handler.setHandler(ReceiveErrors.record);
        defer err_handler.setHandler(null);
        self.server.failures = failures;
        defer self.server.failures = &.{};
        responses.drain(&self.worker, self.server.transport(), test_realm);
        try std.testing.expectEqual(failures.len, ReceiveErrors.count);
        try std.testing.expectEqual(error.ConnectionFailed, ReceiveErrors.last.?);
    }

    pub fn expectRoutes(self: *@This(), count: u32) !void {
        try std.testing.expectEqual(count, self.worker.inflight.routeCount());
        try std.testing.expectEqual(count, self.worker.inflight.route_quota.count(test_realm));
    }
};
