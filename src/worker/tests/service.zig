const std = @import("std");
const StreamHandle = @import("../../backend/mod.zig").transport.StreamHandle;
const protocol = @import("../../protocol/mod.zig");
const client_session = @import("../../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const inflight = @import("../inflight.zig");
const codec = protocol.codec;
const completion = @import("../exchange/completion.zig");

const fixture = @import("fixture.zig");
const test_route = fixture.test_route;
const test_realm = fixture.test_realm;

const exchange = @import("exchange.zig");
const ServiceTrace = exchange.Trace;
const ServiceFixture = exchange.Fixture;

test "FIN inside an OPEN rejects that stream without opening a backend request" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, test_route, .required, .last(), "request");
    f.handler.streamData(f.session, 0, open[0..3], false);
    f.handler.streamData(f.session, 0, open[3 .. open.len - 1], true);
    try f.client.expect(.reset, 0, "", false);
    try f.server.sent.quiet();
    try f.expectRoutes(0);
    try std.testing.expectEqual(0, f.context().spills.count());

    f.handler.streamData(f.session, 4, open, true);
    try f.server.sent.expect(.open, 0, open, true);
    try f.response(.{ .transport = f.server.transport().id(), .stream = 0 }, &f.client, 4, "ok", true);
}

test "FIN inside DATA cancels the upload without acknowledging it or resetting a finished reply" {
    const Reply = enum { none, pending, finished };
    for (std.enums.values(Reply)) |reply| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        if (reply == .none) {
            var buf: [64]u8 = undefined;
            var encoder = codec.FrameEncoder.init(&buf);
            const open = try encoder.encodeOpen(.service, test_route, .none, .{}, "head");
            f.handler.streamData(f.session, 0, open, false);
            try f.server.sent.expect(.open, 0, open, false);
        } else {
            const key = try f.open(f.session, 0);
            if (reply == .finished) try f.response(key, &f.client, 0, "early", true);
        }
        try serviceSpill(&f, f.session, 0);
        f.handler.streamData(f.session, 0, "", true);
        try f.server.sent.expect(.invalidate, 0, "", false);
        if (reply != .finished) try f.client.expect(.reset, 0, "", false);
        f.handler.control(f.session, 0, .reset);
        try f.client.quiet();
        try f.server.sent.quiet();
        try f.expectRoutes(0);
        const ctx = f.context();
        try std.testing.expectEqual(0, ctx.inboundExchangeCount());
        try std.testing.expectEqual(0, ctx.spills.count());
    }
}

test "DATA and FIN keep the original transport when other realms install the same route" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 0);
    var extra: [48]fixture.StreamRecorder = @splat(.{});
    for (&extra, 1..) |*recorder, i| {
        try f.worker.backends.registry.register(.scoped(test_realm + @as(u16, @intCast(i)), test_route), recorder.transport());
    }

    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const data = try encoder.encodeData(.{}, "same service");
    f.handler.streamData(f.session, 0, data, false);
    try f.server.sent.expect(.write, key.stream, data, false);
    f.handler.streamData(f.session, 0, "", true);
    try f.server.sent.expect(.write, key.stream, "", true);
    try f.response(key, &f.client, 0, "ok", true);
    for (&extra) |*recorder| try std.testing.expectEqual(0, recorder.opened + recorder.appended);
    try f.expectRoutes(0);
}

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
        try std.testing.expect(f.context().inboundExchange(stream) == null);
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
        try std.testing.expect(f.context().spills.get(stream) == null);
        if (i != 2) {
            const route = f.worker.inflight.lookupRoute(key) orelse return error.StopLostResponse;
            try std.testing.expect(route.request_done);
            try std.testing.expect(route.response != .finished);
            try std.testing.expectEqual(stream, route.responseTarget().?.stream_id);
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
        try std.testing.expect(f.context().inboundExchange(stream) == null);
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

test "a backend RESET after application EOF cannot reopen the client stream before FIN" {
    const t = std.testing;
    for ([_]bool{ false, true }) |auth| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        const ctx = f.context();
        ctx.auth_policy.route = test_route;
        var buf: [96]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const request = if (auth)
            try encoder.encodeControlFrame(.auth_request, "login")
        else
            try encoder.encodeOpen(.service, test_route, .required, .last(), "request");
        f.handler.streamData(f.session, 4, request, false);
        const sent = &f.server.sent;
        const key = inflight.StreamKey{ .transport = f.server.transport().id(), .stream = sent.stream };
        try sent.expect(.open, key.stream, sent.bytes[0..sent.len], true);
        try f.deliver(key, .stream_reset, "", false);
        try sent.expect(.invalidate, key.stream, "", false);
        if (auth) {
            var reply: [96]u8 = undefined;
            var control = codec.FrameEncoder.init(&reply);
            try f.client.expect(.write, 4, try control.encodeControlReply(.auth_failure, "backend reset stream"), true);
        } else try f.client.expect(.reset, 4, "", false);
        try f.expectRoutes(0);
        try t.expectEqual(0, f.worker.inflight.authCount());

        f.handler.streamData(f.session, 4, request, true);
        try sent.quiet();
        try f.client.expect(.close, 0, "", false);
    }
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
    try std.testing.expect(route.response == .streaming);
    try std.testing.expect(completion.expire(&f.worker, route.last_active_at + inflight.request_timeout_us));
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
    try std.testing.expect(route.response == .finished);
    const deadline = route.last_active_at + inflight.request_timeout_us;
    // Move the sibling's activity forward without sleeping or depending on scheduling.
    try std.testing.expect(f.worker.inflight.touchRoute(sibling, deadline));
    try std.testing.expect(!completion.expire(&f.worker, deadline - 1));
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(completion.expire(&f.worker, deadline));
    try f.client.expect(.stop, 4, "", false);
    try f.server.sent.expect(.invalidate, expired.stream, "", false);
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.inflight.lookupRoute(expired) == null);
    try std.testing.expect(f.context().spills.get(4) == null);
    try std.testing.expect(f.context().inboundExchange(4) == null);

    // An acknowledgement, late DATA and raw FIN cannot write after invalidation.
    f.handler.control(f.session, 4, .reset);
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const late = try encoder.encodeData(.{ .eof = true }, "late");
    f.handler.streamData(f.session, 4, late, true);
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(f.context().inboundExchange(4) == null);
    try std.testing.expect(!completion.expire(&f.worker, deadline));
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
        const ctx = f.context();
        const key = ctx.inboundExchange(4).?.input.service.key;
        try f.server.sent.expect(.open, key.stream, open, false);
        try f.deliver(key, .data, "", true);
        try f.client.quiet();
        try f.expectRoutes(1);
        if (cancel) {
            const deadline = f.worker.inflight.lookupRoute(key).?.last_active_at + inflight.request_timeout_us;
            try std.testing.expect(completion.expire(&f.worker, deadline));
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

test "late backend failure never resets an acknowledged one-way request after history eviction" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, test_route, .none, .last(), "done");
    f.handler.streamData(f.session, 4, open, true);
    try f.server.sent.expect(.open, 0, open, true);
    try f.client.expect(.write, 4, "", true);
    const ctx = f.context();
    ctx.noteResponseClosed(4096);
    try std.testing.expect(!ctx.responseClosed(4));
    f.handler.control(f.session, 4, .stop);
    try f.client.quiet();
    try f.deliver(.{ .transport = f.server.transport().id(), .stream = 0 }, .unavailable, "", true);
    try f.server.sent.expect(.invalidate, 0, "", false);
    try f.client.quiet();
    try f.expectRoutes(0);
}

test "STOP on either side of upload FIN drains the reply without writing to the client" {
    for ([_]bool{ true, false }) |stop_first| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        const key = try f.open(f.session, 4);
        if (stop_first) f.handler.control(f.session, 4, .stop);
        f.handler.streamData(f.session, 4, "", true);
        try f.server.sent.expect(.write, key.stream, "", true);
        if (!stop_first) f.handler.control(f.session, 4, .stop);
        try f.client.expect(.reset, 4, "", false);

        const ctx = f.context();
        ctx.noteResponseClosed(4096);
        f.handler.control(f.session, 4, .stop);
        try f.deliver(key, .data, "body", false);
        try f.expectRoutes(1);
        try f.deliver(key, .data, "tail", true);
        try f.expectRoutes(0);
        f.handler.control(f.session, 4, .stop);
        try std.testing.expectEqual(0, ctx.spills.count());
        try f.client.quiet();
        try f.server.sent.quiet();
    }
}

test "STOP during a partial OPEN survives history eviction and never resets twice" {
    const End = enum { complete, reset, truncated };
    for (std.enums.values(End)) |ending| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        const ctx = f.context();
        var buf: [64]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const open = try encoder.encodeOpen(.service, test_route, .required, .last(), "request");
        f.handler.streamData(f.session, 4, open[0..2], false);
        f.handler.control(f.session, 4, .stop);
        try f.client.expect(.reset, 4, "", false);
        ctx.noteResponseClosed(4096);
        f.handler.streamData(f.session, 4, open[2..3], false);
        switch (ending) {
            .complete => {
                f.handler.streamData(f.session, 4, open[3..], true);
                try f.server.sent.expect(.open, 0, open, true);
                try f.deliver(.{ .transport = f.server.transport().id(), .stream = 0 }, .data, "ok", true);
            },
            .reset => f.handler.control(f.session, 4, .reset),
            .truncated => f.handler.streamData(f.session, 4, "", true),
        }
        try f.client.quiet();
        try f.server.sent.quiet();
        try f.expectRoutes(0);
        try std.testing.expectEqual(0, ctx.spills.count());
        try std.testing.expectEqual(0, ctx.inboundExchangeCount());
    }
}

test "active response closure survives history eviction and lower stream OPEN remains legal" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 4);
    try f.response(key, &f.client, 4, "completed", true);
    const ctx = f.context();
    // Simulate newer completed exchanges moving the bounded history window.
    ctx.noteResponseClosed(4096);
    ctx.stopped_inputs.remember(4096);
    try std.testing.expect(!ctx.closed_responses.contains(4));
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
    try std.testing.expect(f.context().inboundExchange(4).?.input.service.transport_fin);
    try f.deliver(key, .stop_sending, "", false);
    // Client already sent transport FIN; another STOP is unnecessary.
    try f.client.quiet();
    try f.response(key, &f.client, 4, "business result", true);
    try f.expectRoutes(0);
    f.handler.control(f.session, 4, .reset);
    try f.client.quiet();
    try f.server.sent.quiet();
}

test "a backend RESET racing an already received client FIN closes only the response" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 4);
    f.server.stopped_write = key.stream;
    f.handler.streamData(f.session, 4, "", true);
    try f.client.quiet();
    try f.deliver(key, .stream_reset, "", false);
    try f.server.sent.expect(.invalidate, key.stream, "", false);
    try f.client.expect(.reset, 4, "", false);
    try f.client.quiet();
    try f.expectRoutes(0);
    try std.testing.expect(f.context().inboundExchange(4) == null);
}

test "service backend connection failure after response FIN stops input without rewriting the response or its sibling" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const failed = try f.open(f.session, 4);
    const sibling = try f.open(f.session, 8);
    try f.response(failed, &f.client, 4, "finished response", true);
    try serviceSpill(&f, f.session, 4);
    try f.failBackends(&.{.{ .mask = std.math.maxInt(StreamHandle), .value = failed.stream }});
    try f.client.expect(.stop, 4, "", false);
    try f.server.sent.expect(.invalidate, failed.stream, "", false);
    try f.expectRoutes(1);
    try std.testing.expect(f.worker.inflight.lookupRoute(failed) == null);
    try std.testing.expect(f.context().spills.get(4) == null);
    f.handler.control(f.session, 4, .reset);
    f.handler.streamData(f.session, 4, "", true);
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(f.context().inboundExchange(4) == null);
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
    try std.testing.expect(f.context().spills.get(4) == null);
    f.handler.control(f.session, 4, .reset);
    try f.deliver(failed, .stream_reset, "", false);
    try f.client.quiet();
    try f.server.sent.quiet();
    try std.testing.expect(f.context().inboundExchange(4) == null);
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
    try std.testing.expect(f.context().spills.get(4) == null);
    try std.testing.expect(f.context().inboundExchange(4) == null);
    f.handler.control(f.session, 4, .reset);
    try f.deliver(failed, .stop_sending, "", false);
    try f.client.quiet();
    try f.server.sent.quiet();
    try serviceFinishSibling(&f, f.session, &f.client, 8, sibling);
}

fn serviceFinishSibling(f: *ServiceFixture, session: SessionHandle, client: *ServiceTrace, stream: u64, key: inflight.StreamKey) !void {
    const route = f.worker.inflight.lookupRoute(key) orelse return error.SiblingRouteLost;
    try std.testing.expect(!route.request_done);
    try std.testing.expect(route.response != .finished);
    const ctx = f.worker.conn_manager.getByHandle(session) orelse return error.SiblingSessionLost;
    const active = ctx.inboundExchange(stream) orelse return error.SiblingInputLost;
    try std.testing.expect(active.input == .service);
    try std.testing.expectEqual(key, active.input.service.key);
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

test "late RESET preserves a submitted response but resets an older partial OPEN" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 4);
    f.handler.streamData(f.session, 4, "", true);
    try f.server.sent.expect(.write, key.stream, "", true);
    const ctx = f.context();
    ctx.stopped_inputs.remember(4096);
    f.handler.control(f.session, 4, .reset);
    try f.client.quiet();
    try f.server.sent.quiet();

    // A lower stream may really be opening now, even with only a partial frame.
    f.handler.streamData(f.session, 0, "\x00\x01", false);
    try std.testing.expect(ctx.spills.get(0) != null);
    f.handler.control(f.session, 0, .reset);
    try f.client.expect(.reset, 0, "", false);
    try std.testing.expect(ctx.spills.get(0) == null);
    try f.response(key, &f.client, 4, "still live", true);
    try f.expectRoutes(0);
}

test "service clean FIN at a frame boundary completes input in either response FIN order" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    for ([_]bool{ false, true }, 0..) |response_first, i| {
        const stream: u64 = 4 * i;
        const key = try f.open(f.session, stream);
        if (response_first) try f.response(key, &f.client, stream, "early response", true);
        f.handler.streamData(f.session, stream, "", true);
        try f.server.sent.expect(.write, key.stream, "", true);
        const ctx = f.context();
        try std.testing.expect(ctx.spills.get(stream) == null);
        try std.testing.expect(ctx.inboundExchange(stream) == null);
        try f.client.quiet();
        if (!response_first) {
            const route = f.worker.inflight.lookupRoute(key) orelse return error.RawFinLostResponse;
            try std.testing.expect(route.request_done);
            try std.testing.expect(route.response != .finished);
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
        const ctx = f.context();
        try std.testing.expect(ctx.spills.get(4) != null);
        try f.server.sent.quiet();
        try f.client.quiet();

        switch (termination) {
            .backend_stop => try f.deliver(key, .stop_sending, "", false),
            .timeout => {
                const route = f.worker.inflight.lookupRoute(key) orelse return error.ResponseFinLostRequest;
                const deadline = route.last_active_at + inflight.request_timeout_us;
                try std.testing.expect(f.worker.inflight.touchRoute(sibling, deadline));
                try std.testing.expect(completion.expire(&f.worker, deadline));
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
    try std.testing.expectEqual(@as(usize, 0), manager.destConnections(test_realm, 42).count());
    try std.testing.expectEqual(@as(usize, 0), manager.groupConnections(test_realm, 55).count());
    try std.testing.expectEqual(@as(usize, 0), manager.groupConnections(test_realm, 66).count());
    try std.testing.expectEqual(@as(usize, 0), manager.groups.quota.total);
    try std.testing.expect(ctx.channelGroup(1) == null and ctx.channelGroup(2) == null);
    try f.client.quiet();
}

test "a STOP before any input shares the partial OPEN budget until RESET or FIN" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const ctx = f.context();
    const limit = @import("../frame_buffers.zig").ClientBuffers.max_partial_frames;
    for (0..limit) |i| {
        f.handler.control(f.session, i * 4, .stop);
        try f.client.expect(.reset, i * 4, "", false);
    }
    try std.testing.expectEqual(limit, ctx.spills.count());
    f.handler.control(f.session, limit * 4, .stop);
    try f.client.expect(.discard, limit * 4, "", false);
    try std.testing.expectEqual(limit, ctx.spills.count());
    const sibling = try f.open(f.session, 4100);
    try serviceFinishSibling(&f, f.session, &f.client, 4100, sibling);
    ctx.noteResponseClosed(4096);
    for (0..limit) |i| {
        if (i % 2 == 0) {
            f.handler.control(f.session, i * 4, .reset);
        } else {
            f.handler.streamData(f.session, i * 4, "", true);
        }
    }
    try std.testing.expectEqual(0, ctx.spills.count());
    try f.client.quiet();
    try f.server.sent.quiet();
}

test "incomplete OPENs are bounded before admission without blocking sibling streams" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const ctx = f.context();
    const limit = @import("../frame_buffers.zig").ClientBuffers.max_partial_frames;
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
    const ctx = f.context();
    const limit = @import("../frame_buffers.zig").ClientBuffers.max_partial_frames;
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

test "an invalid logical stream never reaches the backend" {
    const limit = client_session.StreamType.limit;
    var buf: [64]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const open = try encoder.encodeOpen(.service, test_route, .required, .last(), "request");
    for ([_]u64{ 2, 3, limit, limit + 1 }) |invalid| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        f.handler.streamData(f.session, invalid, open, true);
        try f.client.expect(.close, 0, "", false);
        try f.server.sent.quiet();
        try f.expectRoutes(0);
    }
}

test "a rejected OPEN cannot send a request before both tracking entries are reserved" {
    for ([_]bool{ false, true }) |fail_inbound| {
        var f = ServiceFixture{};
        try f.init();
        defer f.deinit();
        const ctx = f.context();
        var buf: [96]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const open = try encoder.encodeOpen(.service, test_route, .none, .last(), "request");
        const allocator = if (fail_inbound) &ctx.inbound_exchanges.allocator else &f.worker.inflight.allocator;
        const original = allocator.*;
        allocator.* = std.testing.failing_allocator;
        f.handler.streamData(f.session, 0, open, true);
        allocator.* = original;

        var reply_buf: [96]u8 = undefined;
        var reply = codec.FrameEncoder.init(&reply_buf);
        try f.client.expect(.write, 0, try reply.encodeControlReply(.gateway_error, "gateway busy"), true);
        // Even when allocation is possible again, a second OPEN on the rejected stream is stale.
        f.handler.streamData(f.session, 0, open, true);
        try f.client.quiet();
        try f.server.sent.quiet();
        try f.expectRoutes(0);
        try std.testing.expectEqual(0, ctx.inboundExchangeCount());
        try std.testing.expect(f.worker.inflight.next_expiry_at == null);

        f.handler.streamData(f.session, 4, open, true);
        try f.server.sent.expect(.open, 0, open, true);
        try f.client.expect(.write, 4, "", true);
        try f.expectRoutes(1);
    }
}

test "a rejected service OPEN stops parsing the rest of the same input" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    var buf: [128]u8 = undefined;
    var first = codec.FrameEncoder.init(&buf);
    const unknown = protocol.frame.RouteId.init(test_route.group, test_route.route_key + 1);
    const bad = try first.encodeOpen(.service, unknown, .required, .last(), "bad");
    var rest = codec.FrameEncoder.init(buf[bad.len..]);
    const good = try rest.encodeOpen(.service, test_route, .required, .last(), "good");
    f.handler.streamData(f.session, 0, buf[0 .. bad.len + good.len], true);
    try f.server.sent.quiet();
    try f.expectRoutes(0);
    try f.client.expect(.write, 0, try first.encodeControlReply(.gateway_error, "route not found"), true);
}

test "one maintenance batch prioritizes admission expiry over lease renewal" {
    const t = std.testing;
    const lifecycle = @import("../lifecycle.zig");
    const now = lifecycle.refresh_interval_us;
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    var second = ServiceTrace{};
    _ = try f.handler.accept(second.session(), null);
    var cursor: usize = 0;
    const batch = f.worker.conn_manager.clientBatch(&cursor, 256);
    var clients = batch;
    const live = clients.next().?;
    const expired = clients.next().?;
    for ([_]@TypeOf(live){ live, expired }) |ctx| {
        ctx.authenticated = true;
        ctx.auth_policy.lifecycle_route = test_route;
    }
    expired.auth_expires_at = now;
    f.worker.inflight.route_quota.capacity = 1;
    lifecycle.maintain(&f.worker, batch, now);
    try t.expect(!expired.authenticated);
    try t.expect(live.authenticated);
    const sent = &f.server.sent;
    try t.expectEqual(1, sent.calls);
    const offline = try codec.parseExactFrame(sent.bytes[0..sent.len]);
    try t.expectEqual(.admission_expired, (try protocol.body.SessionLifecycle.decode(offline.body)).reason);
    try f.expectRoutes(1);

    // The expired session stays revoked and cannot be refreshed on the next sweep.
    f.worker.inflight.route_quota.capacity = 2;
    live.lifecycle_refreshed_at = 0;
    lifecycle.maintain(&f.worker, batch, now);
    try t.expectEqual(2, sent.calls);
    const online = try codec.parseExactFrame(sent.bytes[0..sent.len]);
    try t.expectEqual(.lease_refresh, (try protocol.body.SessionLifecycle.decode(online.body)).reason);
    try t.expectEqual(1, expired.lifecycle_sequence);
    try f.expectRoutes(2);
}

test "lifecycle notifications do not reach the backend without a completion slot" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const ctx = f.context();
    ctx.auth_policy.lifecycle_route = test_route;
    f.worker.inflight.allocator = std.testing.failing_allocator;
    defer f.worker.inflight.allocator = std.testing.allocator;
    @import("../lifecycle.zig").admit(&f.worker, ctx, .{ .dest_id = 1, .ttl_seconds = 0 });
    try f.server.sent.quiet();
    try f.expectRoutes(0);
    try std.testing.expect(f.worker.inflight.next_expiry_at == null);
}

test "rejecting an OPEN without transport FIN stops further input after the reply" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const unknown = protocol.frame.RouteId.init(test_route.group, test_route.route_key + 1);
    const bad = try encoder.encodeOpen(.service, unknown, .required, .{}, "bad");
    f.handler.streamData(f.session, 0, bad, false);
    try std.testing.expectEqual(2, f.client.calls);
    try std.testing.expectEqual(ServiceTrace.Op.stop, f.client.op);
    try std.testing.expectEqual(0, f.client.stream);
    f.client.calls = 0;
    f.handler.control(f.session, 0, .reset);
    try f.client.quiet();
    try f.server.sent.quiet();
    try f.expectRoutes(0);
}

test "credit follows each downstream independently and maintenance can restart idle senders" {
    const flow = @import("../flow.zig");
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    f.server.sent.blocked = true;
    const key = try f.open(f.session, 0);
    try std.testing.expect(f.client.paused);
    f.client.blocked = true;
    try f.response(key, &f.client, 0, "one", false);
    try std.testing.expect(f.server.sent.paused);
    try std.testing.expectEqual(1, f.worker.inflight.pausedCount());
    try std.testing.expectEqual(2, f.worker.inflight.pauses);
    const last = f.worker.inflight.lookupRoute(key).?.last_active_at;
    f.server.sent.blocked = false;
    flow.resumePaused(&f.worker);
    try std.testing.expect(!f.client.paused and f.server.sent.paused);
    f.client.blocked = false;
    flow.resumePaused(&f.worker);
    try std.testing.expect(!f.server.sent.paused);
    try std.testing.expectEqual(0, f.worker.inflight.pausedCount());
    try std.testing.expectEqual(last, f.worker.inflight.lookupRoute(key).?.last_active_at);
    f.client.blocked = true;
    try f.response(key, &f.client, 0, "two", false);
    try std.testing.expectEqual(1, f.worker.inflight.pausedCount());
    completion.failRoute(&f.worker, key, null);
    try std.testing.expectEqual(0, f.worker.inflight.pausedCount());
    flow.resumePaused(&f.worker);
}

test "a stopped response releases paused backend credit even if the client closes before maintenance" {
    const t = std.testing;
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 0);
    f.handler.streamData(f.session, 0, "", true);
    try f.server.sent.expect(.write, key.stream, "", true);
    f.client.blocked = true;
    try f.response(key, &f.client, 0, "part", false);
    try t.expect(f.server.sent.paused);
    f.handler.control(f.session, 0, .stop);
    try f.client.expect(.reset, 0, "", false);
    f.handler.closed(f.session);
    try f.expectRoutes(1);
    @import("../flow.zig").resumePaused(&f.worker);
    try t.expect(!f.server.sent.paused);
    try t.expectEqual(0, f.worker.inflight.pausedCount());
    try f.deliver(key, .data, "", true);
    try f.client.quiet();
    try f.server.sent.quiet();
    try f.expectRoutes(0);
}

test "pause tracking allocation failure restores credit immediately" {
    const flow = @import("../flow.zig");
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    const key = try f.open(f.session, 0);
    const ctx = f.context();
    f.server.sent.blocked = true;
    f.worker.inflight.allocator = std.testing.failing_allocator;
    defer f.worker.inflight.allocator = std.testing.allocator;
    flow.forwarded(&f.worker.inflight, key, &ctx.transport, 0, f.server.transport(), .request);
    try std.testing.expect(!f.client.paused);
    try std.testing.expectEqual(0, f.worker.inflight.pausedCount());
    try std.testing.expectEqual(0, f.worker.inflight.pauses);
}

test "streaming gateway control explicitly fails without applying the first frame or touching siblings" {
    var f = ServiceFixture{};
    try f.init();
    defer f.deinit();
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const route = protocol.frame.RouteId.init(0, @intFromEnum(protocol.frame.ControlType.heartbeat));
    const open = try encoder.encodeOpen(.gateway, route, .required, .{}, "");
    f.handler.streamData(f.session, 0, open, true);
    try f.client.expect(.write, 0, try encoder.encodeControlReply(.gateway_error, "streaming control exchange not supported"), true);
    try f.server.sent.quiet();
    try f.expectRoutes(0);
    _ = try f.open(f.session, 4);
    try f.expectRoutes(1);
}
