const std = @import("std");
const Client = @import("client.zig").Client;
const frame = @import("../protocol/frame.zig");
const header = @cImport(@cInclude("lyune_client.h"));
const allocator = std.heap.c_allocator;
const Result = ?[*:0]const u8;

export fn lyune_client_abi_version() u32 {
    return 1;
}

export fn lyune_client_raw(ip: [*:0]const u8, port: u16, sni: [*:0]const u8, ca: [*:0]const u8, out: *?*Client) Result {
    out.* = null;
    const client = allocator.create(Client) catch |err| return @errorName(err).ptr;
    client.* = Client.init(allocator);
    client.connect(std.mem.span(ip), port, std.mem.span(sni), std.mem.span(ca)) catch |err| {
        client.deinit();
        allocator.destroy(client);
        return @errorName(err).ptr;
    };
    out.* = client;
    return null;
}

export fn lyune_client_wss(out: *?*Client) Result {
    out.* = null;
    const client = allocator.create(Client) catch |err| return @errorName(err).ptr;
    client.* = Client.init(allocator);
    client.ready = true;
    out.* = client;
    return null;
}

export fn lyune_client_destroy(client: ?*Client) void {
    const c = client orelse return;
    c.deinit();
    allocator.destroy(c);
}

export fn lyune_client_poll(client: *Client, ready: *u8) Result {
    if (client.failure == null) {
        if (client.raw) |raw| raw.loop.run(.no_wait) catch |err| client.fail(err);
    }
    ready.* = @intFromBool(client.ready and client.failure == null);
    return if (client.failure) |err| @errorName(err).ptr else null;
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
    if (client.events.items.len == 0) return 0;
    const m = client.events.items[0];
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
    if (client.events.items.len == 0) return;
    const m = client.events.orderedRemove(0);
    client.queued_bytes -= m.data.len;
    client.session.allocator.free(m.data);
}
