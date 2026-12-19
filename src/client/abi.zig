//! C ABI conversions only. The client owns all I/O, state and queue lifetime.
const std = @import("std");
const Client = @import("client.zig").Client;
const frame = @import("../protocol/mod.zig").frame;
const header = @cImport(@cInclude("lyune_client.h"));
const allocator = std.heap.c_allocator;
const Result = ?[*:0]const u8;

// These values are consumed by language bindings. Keep the header and
// the internal event queue in lockstep without leaking C imports into it.
comptime {
    const Kind = @import("events.zig").Kind;
    const kinds = [_]struct { Kind, c_int }{
        .{ Kind.response, header.LYUNE_RESPONSE },
        .{ Kind.push, header.LYUNE_PUSH },
        .{ Kind.rejected, header.LYUNE_REJECTED },
        .{ Kind.reset, header.LYUNE_RESET },
        .{ Kind.wire, header.LYUNE_WSS_WRITE },
        .{ Kind.accepted, header.LYUNE_ACCEPTED },
        .{ Kind.ephemeral, header.LYUNE_EPHEMERAL },
    };
    for (kinds) |pair| {
        if (@intFromEnum(pair[0]) != pair[1]) @compileError("lyune_event_kind mismatch");
    }
    if (@intFromEnum(frame.DestKind.gateway) != header.LYUNE_GATEWAY or
        @intFromEnum(frame.DestKind.service) != header.LYUNE_SERVICE or
        @intFromEnum(frame.DestKind.peer) != header.LYUNE_PEER or
        @intFromEnum(frame.DestKind.multicast) != header.LYUNE_MULTICAST or
        @intFromEnum(frame.ResponseMode.required) != header.LYUNE_REQUIRED or
        @intFromEnum(frame.ResponseMode.none) != header.LYUNE_NONE)
        @compileError("lyune_client.h and the protocol disagree");
}

export fn lyune_client_abi_version() u32 {
    return 1;
}

export fn lyune_client_raw(ip: [*:0]const u8, port: u16, sni: [*:0]const u8, ca: [*:0]const u8, out: *?*Client) Result {
    out.* = null;
    const client = allocator.create(Client) catch |err| return @errorName(err).ptr;
    client.initRaw(allocator, std.mem.span(ip), port, std.mem.span(sni), std.mem.span(ca)) catch |err| {
        allocator.destroy(client);
        return @errorName(err).ptr;
    };
    out.* = client;
    return null;
}

export fn lyune_client_wss(out: *?*Client) Result {
    out.* = null;
    const client = allocator.create(Client) catch |err| return @errorName(err).ptr;
    client.* = Client.initWss(allocator);
    out.* = client;
    return null;
}

export fn lyune_client_destroy(client: ?*Client) void {
    const c = client orelse return;
    c.deinit();
    allocator.destroy(c);
}

export fn lyune_client_poll(client: *Client, ready: *u8) Result {
    ready.* = 0;
    ready.* = @intFromBool(client.poll() catch |err| return @errorName(err).ptr);
    return null;
}

fn slice(ptr: ?[*]const u8, len: usize) ![]const u8 {
    if (len == 0) return &.{};
    return (ptr orelse return error.NullBuffer)[0..len];
}

export fn lyune_client_request(client: *Client, dest: u8, group: u8, key: u8, mode: u8, data: ?[*]const u8, len: usize, out: *u64) Result {
    const bytes = slice(data, len) catch |err| return @errorName(err).ptr;
    const d = frame.DestKind.decode(dest) catch |err| return @errorName(err).ptr;
    const m = frame.ResponseMode.decode(mode) catch |err| return @errorName(err).ptr;
    out.* = client.request(d, .init(group, key), m, bytes) catch |err| return @errorName(err).ptr;
    return null;
}

export fn lyune_client_cancel(client: *Client, id: u64) Result {
    client.cancel(id) catch |err| {
        client.fail(err);
        return @errorName(err).ptr;
    };
    return null;
}

export fn lyune_client_feed_wss(client: *Client, data: ?[*]const u8, len: usize) Result {
    const bytes = slice(data, len) catch |err| return @errorName(err).ptr;
    client.feed(bytes) catch |err| {
        client.fail(err);
        return @errorName(err).ptr;
    };
    return null;
}

export fn lyune_client_peek(client: *Client, out: *header.lyune_event) u8 {
    const m = client.peek() orelse return 0;
    out.* = .{
        .stream_id = m.id,
        .dest_id = m.dest_id,
        .data = m.data.ptr,
        .len = m.data.len,
        .kind = @intFromEnum(m.kind),
        .ttl_seconds = m.ttl,
        .error_code = m.code,
        .dest = @intFromEnum(m.dest),
        .group = m.route.group,
        .route_key = m.route.route_key,
    };
    return 1;
}

export fn lyune_client_pop(client: *Client) void {
    client.pop();
}
