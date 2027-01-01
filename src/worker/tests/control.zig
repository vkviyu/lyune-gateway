//! End-to-end control exchanges across the Worker binding and backend tables.
const std = @import("std");
const t = std.testing;
const protocol = @import("../../protocol/mod.zig");
const frame = protocol.frame;
const codec = protocol.codec;
const fixture = @import("fixture.zig");
const Fixture = @import("exchange.zig").Fixture;
const StreamKey = @import("../inflight.zig").StreamKey;

fn beginAuth(f: *Fixture, stream: u64) !StreamKey {
    const ctx = f.context();
    ctx.auth_policy.route = fixture.test_route;
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const request = try encoder.encodeControlFrame(.auth_request, "login");
    f.handler.streamData(f.session, stream, request, true);
    const sent = &f.server.sent;
    const key = StreamKey{ .transport = f.server.transport().id(), .stream = sent.stream };
    const bytes = sent.bytes[0..sent.len];
    const forwarded = try codec.parseExactFrame(bytes);
    try t.expectEqual(frame.ControlType.auth_request, forwarded.header.controlType().?);
    try t.expectEqual(frame.ResponseMode.required, forwarded.header.response_mode);
    try t.expectEqualStrings("login", forwarded.body[protocol.body.AuthContext.SIZE..]);
    try sent.expect(.open, key.stream, bytes, true);
    try t.expect(f.worker.inflight.hasAuth(key));
    return key;
}

test "late RESET preserves authentication after FIN and input history eviction" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();
    const key = try beginAuth(&f, 4);
    const ctx = f.context();
    try t.expect(ctx.inboundExchange(4) == null);
    f.handler.control(f.session, 4, .reset);
    ctx.stopped_inputs.remember(4096);
    f.handler.control(f.session, 4, .reset);
    try f.client.quiet();
    try f.server.sent.quiet();
    try t.expect(f.worker.inflight.hasAuth(key));
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const reply = try encoder.encodeControlFrame(.auth_failure, "denied");
    try f.deliver(key, .data, reply, true);
    try f.client.expect(.write, 4, reply, true);
    try t.expectEqual(0, f.worker.inflight.authCount());
}

test "oversized authentication response without FIN retires only its own exchange" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();
    const bad = try beginAuth(&f, 0);
    const sibling = try beginAuth(&f, 4);
    const ctx = f.context();

    var buf: [frame.MAX_FRAME_SIZE]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const body = try t.allocator.alloc(u8, frame.MAX_BODY_SIZE);
    defer t.allocator.free(body);
    @memset(body, 'x');
    const grant: protocol.body.AuthGrant = .{ .dest_id = 32, .ttl_seconds = 500 };
    try grant.encode(body);
    const bytes = try encoder.encodeControlFrame(.auth_success, body);
    try f.deliver(bad, .data, bytes, false);
    try f.client.quiet();
    try t.expect(!ctx.authenticated);
    try f.deliver(bad, .data, "x", false);
    try t.expect(!f.worker.inflight.hasAuth(bad));
    try t.expect(f.worker.inflight.hasAuth(sibling));
    try t.expectEqual(1, f.worker.inflight.auth_quota.count(fixture.test_realm));
    try f.server.sent.expect(.invalidate, bad.stream, "", false);
    try t.expect(!ctx.authenticated);
    var failure: [128]u8 = undefined;
    var reply = codec.FrameEncoder.init(&failure);
    try f.client.expect(.write, 0, try reply.encodeControlFrame(.auth_failure, "invalid auth service response"), true);

    // The largest legal frame still works, even with a split header and an empty FIN.
    try f.deliver(sibling, .data, bytes[0..2], false);
    try f.deliver(sibling, .data, bytes[2..], false);
    try f.client.quiet();
    try f.deliver(sibling, .data, "", true);
    try f.client.expect(.write, 4, bytes, true);
    // A late STOP cannot reset an authentication reply that already carried FIN.
    f.handler.control(f.session, 4, .stop);
    try f.client.quiet();
    try t.expect(ctx.authenticated);
    try t.expectEqual(32, ctx.dest_id);
    try t.expectEqual(0, f.worker.inflight.authCount());
    try t.expectEqual(0, f.worker.inflight.auth_quota.count(fixture.test_realm));
}

test "a STOP preceding the auth OPEN survives response history eviction" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();
    const ctx = f.context();
    f.handler.control(f.session, 4, .stop);
    try f.client.expect(.reset, 4, "", false);
    ctx.noteResponseClosed(4096);
    // An empty, non-final WSS STREAM does not advance the input.
    f.handler.streamData(f.session, 4, "", false);
    try t.expect(ctx.responseClosed(4));
    const key = try beginAuth(&f, 4);
    try t.expectEqual(0, ctx.spills.count());
    try t.expect(!ctx.responseClosed(4));
    f.handler.control(f.session, 4, .stop);
    try f.client.quiet();

    var grant: [protocol.body.AuthGrant.SIZE]u8 = undefined;
    try (protocol.body.AuthGrant{ .dest_id = 35, .ttl_seconds = 60 }).encode(&grant);
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    try f.deliver(key, .data, try encoder.encodeControlFrame(.auth_success, &grant), true);
    try t.expect(ctx.authenticated);
    try t.expectEqual(35, ctx.dest_id);
    try t.expectEqual(0, f.worker.inflight.authCount());
    try f.client.quiet();
}

test "a trailing byte before FIN rejects authentication even when the caller stopped reading" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();
    const key = try beginAuth(&f, 0);
    f.handler.control(f.session, 0, .stop);
    try f.client.expect(.reset, 0, "", false);
    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const reply = try encoder.encodeControlFrame(.auth_failure, "wrong");
    try f.deliver(key, .data, reply, false);
    try t.expect(f.worker.inflight.hasAuth(key));
    try f.deliver(key, .data, "x", false);
    try f.client.quiet();
    try f.server.sent.expect(.invalidate, key.stream, "", false);
    try t.expectEqual(0, f.worker.inflight.authCount());
}

test "a legal full-size ping has a full-size pong and does not touch the backend" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();
    const payload = try t.allocator.alloc(u8, frame.MAX_BODY_SIZE);
    defer t.allocator.free(payload);
    @memset(payload, 'p');
    var buf: [frame.MAX_FRAME_SIZE]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const request = try encoder.encodeControlFrame(.ping, payload);
    f.handler.streamData(f.session, 0, request, true);
    try f.client.expect(.write, 0, try encoder.encodeControlFrame(.pong, payload), true);
    try f.server.sent.quiet();
}

test "authentication reservation failure never forwards the login" {
    var f = Fixture{};
    try f.init();
    defer f.deinit();
    const ctx = f.context();
    ctx.auth_policy.route = fixture.test_route;
    f.worker.inflight.allocator = t.failing_allocator;
    defer f.worker.inflight.allocator = t.allocator;

    var buf: [128]u8 = undefined;
    var encoder = codec.FrameEncoder.init(&buf);
    const request = try encoder.encodeControlFrame(.auth_request, "login");
    f.handler.streamData(f.session, 0, request, true);
    try f.server.sent.quiet();
    try f.client.expect(.write, 0, try encoder.encodeControlReply(.auth_failure, "authentication service busy"), true);
    try t.expect(!ctx.authenticated);
    try t.expectEqual(0, ctx.inboundExchangeCount());
    try t.expectEqual(0, f.worker.inflight.authCount());
    try t.expectEqual(0, f.worker.inflight.auth_quota.total);
    try t.expect(f.worker.inflight.next_expiry_at == null);
}

test "reauthentication retains memberships only for the same unexpired identity" {
    const Case = struct { expires_at: u64, dest_id: u64 = 42, retain: bool = false };
    for ([_]Case{
        .{ .expires_at = 101, .retain = true },
        .{ .expires_at = 100 },
        .{ .expires_at = 99 },
        .{ .expires_at = 101, .dest_id = 43 },
    }) |case| {
        var f = Fixture{};
        try f.init();
        defer f.deinit();
        f.worker.nowUs = struct {
            fn now() u64 {
                return 100;
            }
        }.now;
        const manager = &f.worker.conn_manager;
        const ctx = manager.getByHandle(f.session).?;
        ctx.authenticated = true;
        ctx.auth_expires_at = case.expires_at;
        manager.bindDest(f.session, 42);
        try manager.joinGroup(f.session, 77);
        ctx.bindChannel(1, 77);

        const key = try beginAuth(&f, 0);
        const grant = protocol.body.AuthGrant{ .dest_id = case.dest_id, .ttl_seconds = 12 };
        var body: [protocol.body.AuthGrant.SIZE]u8 = undefined;
        try grant.encode(&body);
        var buf: [128]u8 = undefined;
        var encoder = codec.FrameEncoder.init(&buf);
        const bytes = try encoder.encodeControlReply(.auth_success, &body);
        try f.deliver(key, .data, bytes, true);
        try f.client.expect(.write, 0, bytes, true);
        try t.expect(ctx.authenticated);
        try t.expectEqual(case.dest_id, ctx.dest_id);
        try t.expectEqual(100 + 12 * std.time.us_per_s, ctx.auth_expires_at);
        try t.expectEqual(case.retain, manager.isGroupMember(f.session, 77));
        try t.expectEqual(case.retain, ctx.channelGroup(1) != null);
        try t.expectEqual(@intFromBool(case.retain), manager.groups.quota.total);
    }
}
