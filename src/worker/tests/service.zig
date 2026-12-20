const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const err_handler = foundation.err;
const protocol = @import("../../protocol/mod.zig");
const client_session = @import("../../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const inflight = @import("../inflight.zig");
const codec = protocol.codec;
const responses = @import("../responses.zig");

const fixture = @import("fixture.zig");
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;

const exchange = @import("exchange.zig");
const ServiceTrace = exchange.Trace;
const ServiceFixture = exchange.Fixture;

test "service response FIN preserves request DATA until application EOF or raw empty FIN" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();

    for ([_]bool{ false, true }, 0..) |raw_fin, i| {
        const stream: u64 = 4 * i;
        const key = try f.open(f.session, stream);
        try f.response(key, &f.client, stream, "early reply", true);
        try f.expectRoutes(1);
        var buf: [64]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const body = try encoder.encodeData(.{}, "after response FIN");
        f.handler.streamData(f.session, stream, body, false);
        try f.server.sent.expect(.write, key.stream, body, false);
        const end: []const u8 = if (raw_fin) "" else try encoder.encodeData(.{ .eof = true }, "tail");
        f.handler.streamData(f.session, stream, end, raw_fin);
        try f.server.sent.expect(.write, key.stream, end, true);
        try f.expectRoutes(0);
        if (!raw_fin) f.handler.streamData(f.session, stream, "", true);
        try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(stream) == null);
        try f.server.sent.quiet();
        try f.client.quiet();
    }
}

test "service backend STOP and response FIN in either order preserve business bytes across RESET acknowledgement" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();

    for (0..3) |i| {
        const stream: u64 = 4 * i;
        const key = try f.open(f.session, stream);
        const sibling = try f.open(f.session, 16 + stream);
        // STOP, ACK, FIN; STOP, FIN, delayed ACK; FIN, STOP, ACK.
        if (i == 2) try f.response(key, &f.client, stream, "decision", true);
        try serviceSpill(&f, f.session, stream);
        try f.deliver(key, .stop_sending, "", false);
        try f.client.expect(.stop, stream, "", false);
        try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.spills.get(stream) == null);
        if (i != 2) {
            const route = f.worker.inflight.lookupRoute(key) orelse return error.StopLostResponse;
            try std.testing.expect(route.request_done);
            try std.testing.expect(!route.response_done);
            try std.testing.expectEqual(inflight.ResponseTarget.client, std.meta.activeTag(route.target));
        }
        var buf: [64]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const late = try encoder.encodeData(.{}, "already in transit");
        f.handler.streamData(f.session, stream, late, false);
        if (i == 0) f.handler.control(f.session, stream, .reset);
        if (i != 2) {
            try f.response(key, &f.client, stream, "business data", false);
            try f.response(key, &f.client, stream, "decision", true);
        }
        if (i != 0) f.handler.control(f.session, stream, .reset);
        // Delayed backend controls cannot issue another terminal event.
        try f.deliver(key, .stop_sending, "", false);
        try f.deliver(key, .stream_reset, "", false);
        try f.client.quiet();
        try f.server.sent.quiet();
        try f.expectRoutes(1);
        try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(stream) == null);
        try serviceFinishSibling(&f, f.session, &f.client, 16 + stream, sibling);
    }
}

test "service delayed backend STOP after request EOF leaves the pending response readable" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 4);
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const end = try encoder.encodeData(.{ .eof = true }, "end");
    f.handler.streamData(f.session, 4, end, false);
    try f.server.sent.expect(.write, key.stream, end, true);
    try f.deliver(key, .stop_sending, "", false);
    f.handler.control(f.session, 4, .reset);
    try f.client.quiet();
    try f.response(key, &f.client, 4, "committed", true);
    try f.expectRoutes(0);
    try f.server.sent.quiet();
}

test "timeout after partial response resets the stream instead of appending a second OPEN" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 4);
    f.handler.streamData(f.session, 4, "", true);
    try f.server.sent.expect(.write, key.stream, "", true);
    try f.response(key, &f.client, 4, "partial", false);
    const route = f.worker.inflight.lookupRoute(key).?;
    try std.testing.expect(route.response_started);
    try std.testing.expect(responses.expire(&f.worker, route.last_active_at + inflight.request_timeout_us));
    try f.server.sent.expect(.invalidate, key.stream, "", false);
    try f.client.expect(.reset, 4, "", false);
    try f.client.quiet();
    try f.expectRoutes(0);
}

test "service timeout after response FIN stops remaining input and releases only the expired exchange" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const expired = try f.open(f.session, 4);
    const sibling = try f.open(f.session, 8);
    try f.response(expired, &f.client, 4, "finished response", true);
    try serviceSpill(&f, f.session, 4);

    const route = f.worker.inflight.lookupRoute(expired) orelse return error.ResponseFinLostRequest;
    try std.testing.expect(!route.request_done);
    try std.testing.expect(route.response_done);
    const deadline = route.last_active_at + inflight.request_timeout_us;
    // Move the sibling's activity forward without sleeping or depending on scheduling.
    try std.testing.expect(f.worker.inflight.touchRoute(sibling, deadline));
    try std.testing.expect(!responses.expire(&f.worker, deadline - 1));
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(responses.expire(&f.worker, deadline));
    try f.client.expect(.stop, 4, "", false);
    try f.server.sent.expect(.invalidate, expired.stream, "", false);
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.inflight.lookupRoute(expired) == null);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.spills.get(4) == null);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(4) == null);

    // An acknowledgement, late DATA and raw FIN cannot write after invalidation.
    f.handler.control(f.session, 4, .reset);
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const late = try encoder.encodeData(.{ .eof = true }, "late");
    f.handler.streamData(f.session, 4, late, true);
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(4) == null);
    try std.testing.expect(!responses.expire(&f.worker, deadline));
    try serviceFinishSibling(&f, f.session, &f.client, 8, sibling);
}

test "service session close after response FIN cleans owned discard routes and leaves another session alive" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    var other_client = ServiceTrace{};
    const other_session = try f.handler.accept(other_client.session(), null);
    const closing = try f.open(f.session, 4);
    const sibling = try f.open(other_session, 4);
    try f.response(closing, &f.client, 4, "finished response", true);
    try serviceSpill(&f, f.session, 4);
    // The owner must survive suppression of the response target.
    f.handler.control(f.session, 4, .stop);
    // A completed response does not need another reset.
    try f.client.quiet();
    f.handler.closed(f.session);
    try f.server.sent.expect(.invalidate, closing.stream, "", false);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session) == null);
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.inflight.lookupRoute(closing) == null);
    f.handler.control(f.session, 4, .reset);
    f.handler.streamData(f.session, 4, "", true);
    try f.deliver(closing, .stream_reset, "", false);
    try f.client.quiet();
    try f.server.sent.quiet();
    try other_client.quiet();
    try serviceFinishSibling(&f, other_session, &other_client, 4, sibling);
}

test "no-response early backend FIN waits for input and cancellation never acknowledges incomplete input" {
    for ([_]bool{ false, true }) |cancel| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        var buf: [64]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const open = try encoder.encodeOpen(.service, test_route, .none, .{}, "upload");
        f.handler.streamData(f.session, 4, open, false);
        const ctx = f.worker.conn_manager.getByHandle(f.session).?;
        const key = ctx.inboundExchange(4).?.backend.?.key;
        try f.server.sent.expect(.open, key.stream, open, false);
        try f.deliver(key, .data, "", true);
        try f.client.quiet();
        try f.expectRoutes(1);
        if (cancel) {
            const deadline = f.worker.inflight.lookupRoute(key).?.last_active_at + inflight.request_timeout_us;
            try std.testing.expect(responses.expire(&f.worker, deadline));
            // RESET response and STOP input; no success write/FIN.
            try std.testing.expectEqual(@as(usize, 2), f.client.calls);
            try std.testing.expectEqual(ServiceTrace.Op.stop, f.client.op);
            try std.testing.expect(!f.client.fin);
            try f.server.sent.expect(.invalidate, key.stream, "", false);
        } else {
            const end = try encoder.encodeData(.{ .eof = true }, "tail");
            f.handler.streamData(f.session, 4, end, true);
            try f.server.sent.expect(.write, key.stream, end, true);
            try f.client.expect(.write, 4, "", true);
        }
        try f.expectRoutes(0);
        try std.testing.expect(ctx.inboundExchange(4) == null);
    }
}

test "active response closure survives history eviction and lower stream OPEN remains legal" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 4);
    try f.response(key, &f.client, 4, "completed", true);
    const ctx = f.worker.conn_manager.getByHandle(f.session).?;
    // Simulate newer completed exchanges moving the bounded history window.
    ctx.noteResponseClosed(4096);
    ctx.retired_inputs.remember(4096);
    try std.testing.expect(!ctx.closed_responses.contains(4, false));
    try std.testing.expect(ctx.responseClosed(4));
    f.handler.control(f.session, 4, .reset);
    try f.client.quiet();
    try f.server.sent.expect(.invalidate, key.stream, "", false);
    try f.expectRoutes(0);
    // Raw QUIC streams may deliver their first OPEN out of stream-ID order.
    const later = try f.open(f.session, 8);
    try serviceFinishSibling(&f, f.session, &f.client, 8, later);
}

test "queued backend STOP racing DATA and empty client FIN preserves business response" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 4);
    f.server.stopped_write = key.stream;
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const data = try encoder.encodeData(.{}, "racing upload");
    f.handler.streamData(f.session, 4, data, false);
    f.handler.streamData(f.session, 4, "", true);
    try f.server.sent.quiet();
    try f.client.quiet();
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(4).?.transport_fin);
    try f.deliver(key, .stop_sending, "", false);
    // Client already sent transport FIN; another STOP is unnecessary.
    try f.client.quiet();
    try f.response(key, &f.client, 4, "business result", true);
    try f.expectRoutes(0);
    f.handler.control(f.session, 4, .reset);
    try f.client.quiet();
    try f.server.sent.quiet();
}

const ServiceReceiveErrors = struct {
    threadlocal var count: usize = 0;
    threadlocal var last: ?anyerror = null;

    fn record(ctx: err_handler.ErrorContext) void {
        count += 1;
        last = ctx.raw_error;
    }
};

test "service backend connection failure after response FIN stops input without rewriting the response or its sibling" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const failed = try f.open(f.session, 4);
    const sibling = try f.open(f.session, 8);
    try f.response(failed, &f.client, 4, "finished response", true);
    try serviceSpill(&f, f.session, 4);
    {
        // Capture the expected receive error; unexpected additional errors still fail.
        ServiceReceiveErrors.count = 0;
        ServiceReceiveErrors.last = null;
        err_handler.setHandler(ServiceReceiveErrors.record);
        defer err_handler.resetHandler();
        f.server.failed_stream = failed.stream;
        responses.drain(&f.worker, f.server.transport(), test_realm);
        f.server.failed_stream = null;
        try std.testing.expectEqual(@as(usize, 1), ServiceReceiveErrors.count);
        try std.testing.expectEqual(error.ConnectionFailed, ServiceReceiveErrors.last.?);
    }
    try f.client.expect(.stop, 4, "", false);
    try f.server.sent.expect(.invalidate, failed.stream, "", false);
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.inflight.lookupRoute(failed) == null);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.spills.get(4) == null);
    f.handler.control(f.session, 4, .reset);
    f.handler.streamData(f.session, 4, "", true);
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(4) == null);
    try serviceFinishSibling(&f, f.session, &f.client, 8, sibling);
}

test "service backend RESET after response FIN stops the unfinished input and preserves its sibling" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const failed = try f.open(f.session, 4);
    const sibling = try f.open(f.session, 8);
    try f.response(failed, &f.client, 4, "finished response", true);
    try serviceSpill(&f, f.session, 4);
    try f.deliver(failed, .stream_reset, "", false);
    try f.client.expect(.stop, 4, "", false);
    try f.server.sent.expect(.invalidate, failed.stream, "", false);
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.inflight.lookupRoute(failed) == null);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.spills.get(4) == null);
    f.handler.control(f.session, 4, .reset);
    try f.deliver(failed, .stream_reset, "", false);
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(4) == null);
    try serviceFinishSibling(&f, f.session, &f.client, 8, sibling);
}

test "service client RESET after response FIN cancels unfinished request without resetting completed response" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const failed = try f.open(f.session, 4);
    const sibling = try f.open(f.session, 8);
    try f.response(failed, &f.client, 4, "finished response", true);
    try serviceSpill(&f, f.session, 4);
    f.handler.control(f.session, 4, .reset);
    try f.server.sent.expect(.invalidate, failed.stream, "", false);
    try f.client.quiet();
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.inflight.lookupRoute(failed) == null);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.spills.get(4) == null);
    try std.testing.expect(f.worker.conn_manager.getByHandle(f.session).?.inboundExchange(4) == null);
    f.handler.control(f.session, 4, .reset);
    try f.deliver(failed, .stop_sending, "", false);
    try f.client.quiet();
    try f.server.sent.quiet();
    try serviceFinishSibling(&f, f.session, &f.client, 8, sibling);
}

fn serviceFinishSibling(f: *ServiceFixture, session: SessionHandle, client: *ServiceTrace, stream: u64, key: inflight.StreamKey) !void {
    const route = f.worker.inflight.lookupRoute(key) orelse return error.SiblingRouteLost;
    try std.testing.expect(!route.request_done);
    try std.testing.expect(!route.response_done);
    const ctx = f.worker.conn_manager.getByHandle(session) orelse return error.SiblingSessionLost;
    const input = ctx.inboundExchange(stream) orelse return error.SiblingInputLost;
    try std.testing.expect(!input.input_stopped);
    try std.testing.expectEqual(key, input.backend.?.key);
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const end = try encoder.encodeData(.{ .eof = true }, "sibling request");
    f.handler.streamData(session, stream, end, true);
    try f.server.sent.expect(.write, key.stream, end, true);
    try f.response(key, client, stream, "sibling response", true);
    try f.expectRoutes(0);
    try std.testing.expect(ctx.inboundExchange(stream) == null);
    try f.server.sent.quiet();
    try client.quiet();
}

// Go through framing, rather than inserting a synthetic spill directly into the context.
fn serviceSpill(f: *ServiceFixture, session: SessionHandle, stream: u64) !void {
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const bytes = try encoder.encodeData(.{}, "incomplete body");
    const fragment = bytes[0 .. bytes.len - 1];
    f.handler.streamData(session, stream, fragment, false);
    const ctx = f.worker.conn_manager.getByHandle(session) orelse return error.SessionMissing;
    const spill = ctx.spills.get(stream) orelse return error.PartialFrameNotBuffered;
    try std.testing.expectEqualSlices(u8, fragment, spill.items);
    try f.server.sent.quiet();
    try f.client.quiet();
}

test "service raw empty FIN without application EOF clears a partial frame in either response FIN order" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    for ([_]bool{ false, true }, 0..) |response_first, i| {
        const stream: u64 = 4 * i;
        const key = try f.open(f.session, stream);
        if (response_first) try f.response(key, &f.client, stream, "early response", true);
        try serviceSpill(&f, f.session, stream);
        f.handler.streamData(f.session, stream, "", true);
        try f.server.sent.expect(.write, key.stream, "", true);
        const ctx = f.worker.conn_manager.getByHandle(f.session).?;
        try std.testing.expect(ctx.spills.get(stream) == null);
        try std.testing.expect(ctx.inboundExchange(stream) == null);
        try f.client.quiet();
        if (!response_first) {
            const route = f.worker.inflight.lookupRoute(key) orelse return error.RawFinLostResponse;
            try std.testing.expect(route.request_done);
            try std.testing.expect(!route.response_done);
            try f.response(key, &f.client, stream, "late response", true);
        }
        try f.expectRoutes(0);
        f.handler.control(f.session, stream, .reset);
        try f.client.quiet();
        try f.server.sent.quiet();
    }
}

test "service partial input spill is released by STOP timeout RESET and session close after response FIN" {
    const Termination = enum { backend_stop, timeout, backend_reset, client_reset, session_close };
    for (std.enums.values(Termination)) |termination| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        var other_client = ServiceTrace{};
        const other_session = try f.handler.accept(other_client.session(), null);
        const key = try f.open(f.session, 4);
        const sibling = try f.open(other_session, 4);
        try f.response(key, &f.client, 4, "early response", true);

        var buf: [64]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const bytes = try encoder.encodeData(.{}, "unfinished frame");
        // Drive the real framing path: only part of the DATA header has arrived.
        f.handler.streamData(f.session, 4, bytes[0..3], false);
        const ctx = f.worker.conn_manager.getByHandle(f.session).?;
        try std.testing.expect(ctx.spills.get(4) != null);
        try f.server.sent.quiet();
        try f.client.quiet();

        switch (termination) {
            .backend_stop => try f.deliver(key, .stop_sending, "", false),
            .timeout => {
                const route = f.worker.inflight.lookupRoute(key) orelse return error.ResponseFinLostRequest;
                const deadline = route.last_active_at + inflight.request_timeout_us;
                try std.testing.expect(f.worker.inflight.touchRoute(sibling, deadline));
                try std.testing.expect(responses.expire(&f.worker, deadline));
            },
            .backend_reset => try f.deliver(key, .stream_reset, "", false),
            .client_reset => f.handler.control(f.session, 4, .reset),
            .session_close => f.handler.closed(f.session),
        }
        switch (termination) {
            .backend_stop, .timeout, .backend_reset => try f.client.expect(.stop, 4, "", false),
            .client_reset, .session_close => try f.client.quiet(),
        }
        if (termination == .backend_stop) {
            try f.server.sent.quiet();
        } else {
            try f.server.sent.expect(.invalidate, key.stream, "", false);
        }
        try f.expectRoutes(1);
        try std.testing.expect(f.worker.inflight.lookupRoute(key) == null);
        if (termination == .session_close) {
            try std.testing.expect(f.worker.conn_manager.getByHandle(f.session) == null);
        } else {
            try std.testing.expect(ctx.spills.get(4) == null);
            try std.testing.expect(ctx.inboundExchange(4) == null);
        }
        f.handler.control(f.session, 4, .reset);
        f.handler.streamData(f.session, 4, bytes[3..], true);
        try f.client.quiet();
        try f.server.sent.quiet();
        try other_client.quiet();
        try serviceFinishSibling(&f, other_session, &other_client, 4, sibling);
    }
}

test "revocation releases all routing grants even if the transport remains open" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const manager = &f.worker.conn_manager;
    const ctx = manager.getByHandle(f.session).?;
    ctx.authenticated = true;
    manager.bindDest(f.session, 42);
    try manager.joinGroup(f.session, 55);
    try manager.joinGroup(f.session, 66);
    ctx.bindChannel(1, 55);
    ctx.bindChannel(2, 66);
    const lifecycle = @import("../lifecycle.zig");
    lifecycle.revokeAdmission(&f.worker, ctx, .admission_expired);
    lifecycle.revokeAdmission(&f.worker, ctx, .admission_expired);
    try std.testing.expect(manager.getByHandle(f.session) != null);
    try std.testing.expectEqual(@as(usize, 0), manager.destCount(test_realm, 42));
    try std.testing.expectEqual(@as(usize, 0), manager.groupCount(test_realm, 55));
    try std.testing.expectEqual(@as(usize, 0), manager.groupCount(test_realm, 66));
    try std.testing.expectEqual(@as(usize, 0), manager.groups.quota.total);
    try std.testing.expect(ctx.channelGroup(1) == null and ctx.channelGroup(2) == null);
    try f.client.quiet();
}

test "incomplete OPENs are bounded before admission without blocking sibling streams" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const ctx = f.worker.conn_manager.getByHandle(f.session).?;
    const limit = @import("../ingress/buffers.zig").Buffers.max_partial_frames;
    const overflow = limit * 4;
    const header = [_]u8{0};
    for (0..limit) |i| f.handler.streamData(f.session, i * 4, &header, false);
    try std.testing.expectEqual(0, ctx.inboundExchangeCount());
    try f.client.quiet();

    f.handler.streamData(f.session, overflow, &header, false);
    try f.client.expect(.discard, overflow, "", false);
    try std.testing.expect(ctx.spills.get(overflow) == null);
    // Later fragments of a rejected stream cannot become a new OPEN.
    f.handler.streamData(f.session, overflow, &header, false);
    try f.client.quiet();

    // Complete frames require no spill slot. A RESET also frees a partial slot.
    _ = try f.open(f.session, overflow + 4);
    f.handler.control(f.session, 0, .reset);
    try f.client.expect(.reset, 0, "", false);
    f.handler.streamData(f.session, overflow + 8, &header, false);
    try std.testing.expect(ctx.spills.get(overflow + 8) != null);
    try f.client.quiet();
}

test "exhausting partial buffers cancels just the unfinished backend upload" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const ctx = f.worker.conn_manager.getByHandle(f.session).?;
    const limit = @import("../ingress/buffers.zig").Buffers.max_partial_frames;
    const stream = limit * 4;
    const header = [_]u8{0};
    for (0..limit) |i| f.handler.streamData(f.session, i * 4, &header, false);
    const doomed = try f.open(f.session, stream);
    const sibling = try f.open(f.session, stream + 4);
    f.handler.streamData(f.session, stream, &.{1}, false);
    try f.server.sent.expect(.invalidate, doomed.stream, "", false);
    try std.testing.expectEqual(2, f.client.calls); // STOP then RESET
    try std.testing.expectEqual(ServiceTrace.Op.reset, f.client.op);
    f.client.calls = 0;
    try std.testing.expect(ctx.inboundExchange(stream) == null);
    try std.testing.expectEqual(limit, ctx.spills.count());
    try f.expectRoutes(1);
    try serviceFinishSibling(&f, f.session, &f.client, stream + 4, sibling);
}
