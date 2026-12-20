//! Connections are shared by backend name. Each scoped route keeps a distinct
//! transport identity, even when many realms share one broker and prefix.
const std = @import("std");
const xev = @import("xev");
const foundation = @import("../../foundation/mod.zig");
const Config = @import("../config.zig").NatsConfig;
const Route = @import("../registry.zig").ScopedRoute;
const Channel = @import("channel.zig");
const Transport = @import("transport.zig");
const wire = @import("wire.zig");
const Factory = @This();

allocator: std.mem.Allocator,
io: std.Io,
loop: *xev.Loop,
links: std.StringHashMapUnmanaged(*Link) = .empty,
pending_routes: usize = 0,

pub fn idle(self: *const Factory) bool {
    return self.pending_routes == 0;
}

pub fn deinit(self: *Factory) void {
    var it = self.links.valueIterator();
    while (it.next()) |link| link.*.destroy();
    self.links.deinit(self.allocator);
}

pub fn create(self: *Factory, scope: Route, cfg: Config) !*Transport {
    const entry = try self.links.getOrPut(self.allocator, cfg.name);
    if (!entry.found_existing) {
        errdefer _ = self.links.remove(cfg.name);
        entry.value_ptr.* = try Link.create(self, cfg);
    }
    const link = entry.value_ptr.*;
    const route = try self.allocator.create(Transport);
    errdefer self.allocator.destroy(route);
    route.* = .{
        .channel = &link.channel,
        .subject = wire.Subject.request(cfg.prefix, scope),
        .token = wire.newToken(self.io),
    };
    try link.routes.putNoClobber(self.allocator, route.token, route);
    return route;
}

pub fn discard(self: *Factory, route: *Transport) void {
    // Once registered with libxev, the link lives for the lifetime of the
    // Worker. A later lazy installation can reuse an otherwise empty link.
    const link = self.links.get(route.channel.client.config.name).?;
    _ = link.routes.remove(route.token);
    route.deinit();
    self.allocator.destroy(route);
}

pub const Stats = struct {
    links: usize = 0,
    ready: usize = 0,
    active: usize = 0,
    waiting: usize = 0,
    incoming: usize = 0,
    outgoing: usize = 0,
    rejected: u64 = 0,
    no_responders: u64 = 0,
    reconnects: u64 = 0,
};

pub fn stats(self: *const Factory) Stats {
    var result = Stats{ .links = self.links.count() };
    var it = self.links.valueIterator();
    while (it.next()) |link| {
        const ch = &link.*.channel;
        const queues = ch.client.stats();
        if (ch.session != null) result.ready += 1;
        result.active += ch.active;
        result.waiting += ch.waiting.messages;
        result.incoming += queues.incoming;
        result.outgoing += queues.outgoing;
        result.rejected +|= ch.rejected +| queues.rejected;
        result.no_responders +|= ch.no_responders;
        result.reconnects +|= ch.connections -| 1;
    }
    return result;
}

pub fn maintain(self: *Factory) void {
    var it = self.links.valueIterator();
    while (it.next()) |link| {
        const now = link.*.channel.nowMs();
        var routes = link.*.routes.valueIterator();
        while (routes.next()) |route| route.*.maintain(now);
    }
}

const Link = struct {
    channel: Channel,
    routes: std.AutoHashMapUnmanaged(wire.Token, *Transport) = .empty,
    async_source: xev.Async,
    completion: xev.Completion = .{},

    fn create(owner: *Factory, cfg: Config) !*Link {
        const self = try owner.allocator.create(Link);
        errdefer owner.allocator.destroy(self);
        self.* = .{
            .channel = .{
                .client = .{ .allocator = owner.allocator, .config = cfg, .io = owner.io, .notify = &self.async_source },
                .pending_routes = &owner.pending_routes,
            },
            .async_source = try xev.Async.init(),
        };
        errdefer self.async_source.deinit();
        try self.channel.client.start();
        self.async_source.wait(owner.loop, &self.completion, Link, self, onReady);
        return self;
    }

    fn destroy(self: *Link) void {
        const allocator = self.channel.client.allocator;
        self.channel.client.deinit();
        self.async_source.deinit();
        var it = self.routes.valueIterator();
        while (it.next()) |route| {
            route.*.deinit();
            allocator.destroy(route.*);
        }
        self.routes.deinit(allocator);
        std.debug.assert(self.channel.active == 0 and self.channel.waiting.messages == 0);
        std.debug.assert(self.channel.client.rx.messages == 0);
        allocator.destroy(self);
    }

    fn onReady(ud: ?*Link, loop: *xev.Loop, completion: *xev.Completion, result: xev.Async.WaitError!void) xev.CallbackAction {
        const self = ud.?;
        result catch |err| std.log.err("[NATS] async wait failed: {}", .{err});
        self.pump();
        return foundation.readiness.repeat(loop, completion, true);
    }

    fn pump(self: *Link) void {
        const ch = &self.channel;
        var batch = ch.client.take();
        if (!std.meta.eql(ch.session, batch.session)) {
            const was_ready = ch.session != null;
            ch.session = batch.session;
            if (batch.session) |nonce| {
                ch.inbox = wire.Subject.inbox(ch.client.config.prefix, nonce);
                ch.connections +|= 1;
            }
            var it = self.routes.valueIterator();
            while (it.next()) |route| {
                if (was_ready) route.*.lost();
                if (ch.session != null) route.*.connected();
            }
            std.log.info("[NATS] {s} {s}", .{ ch.client.config.name, if (ch.session != null) "ready" else "disconnected" });
        }
        while (batch.messages.pop()) |msg| {
            if (ch.session != null) {
                if (ch.inbox.parse(msg.payload.subject())) |address| {
                    if (self.routes.get(address.route)) |route| {
                        msg.address = address;
                        route.enqueue(msg);
                        continue;
                    }
                }
            }
            msg.release();
        }
    }
};
