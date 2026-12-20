//! One publisher thread and one Core NATS subscription per Worker/backend.
//! The Worker only queues bytes and takes batches. It never waits for DNS,
//! certificate loading, socket writes, a broker round trip, or a handler.
const std = @import("std");
const xev = @import("xev");
const Config = @import("../config.zig").NatsConfig;
const Error = @import("../transport.zig").TransportError;
const queue = @import("queue.zig");
const wire = @import("wire.zig");
const Subject = wire.Subject;
const c = @cImport({
    @cDefine("NATS_STATIC", "1");
    @cDefine("NATS_HAS_TLS", "1");
    @cInclude("nats.h");
});

var library_used: std.atomic.Value(bool) = .init(false);

/// Called by the process owner after every worker, including reloads, has joined.
pub fn shutdownLibrary() void {
    if (!library_used.swap(false, .acq_rel)) return;
    const status = c.nats_CloseAndWait(5_000);
    if (status != c.NATS_OK) std.log.warn("[NATS] shutdown: {s}", .{c.natsStatus_GetText(status)});
}

pub const Message = struct {
    next: ?*Message = null,
    raw: *c.natsMsg,
    owner: *Client,
    address: wire.Address = undefined,

    pub fn subject(self: *const Message) []const u8 {
        return std.mem.span(c.natsMsg_GetSubject(self.raw));
    }

    pub fn reply(self: *const Message) ?[]const u8 {
        const ptr = c.natsMsg_GetReply(self.raw) orelse return null;
        if (ptr[0] == 0) return null;
        return std.mem.span(ptr);
    }

    pub fn data(self: *const Message) []const u8 {
        const len: usize = @intCast(c.natsMsg_GetDataLength(self.raw));
        if (len == 0) return &.{};
        return c.natsMsg_GetData(self.raw)[0..len];
    }

    pub fn noResponders(self: *const Message) bool {
        return c.natsMsg_IsNoResponders(self.raw);
    }

    pub fn release(self: *Message) void {
        const client = self.owner;
        const size = self.data().len;
        c.natsMsg_Destroy(self.raw);
        client.allocator.destroy(self);
        // The batch and the per-route queue borrow this same allocation.
        // Capacity becomes reusable only after the Worker releases the event.
        client.mutex.lockUncancelable(client.io);
        client.rx.remove(size);
        client.mutex.unlock(client.io);
    }
};

const Publication = struct {
    next: ?*Publication = null,
    subject: Subject,
    reply: ?Subject,
    bytes: []u8,

    fn destroy(self: *Publication, allocator: std.mem.Allocator) void {
        allocator.free(self.bytes);
        allocator.destroy(self);
    }

    fn publish(self: *const Publication, conn: *c.natsConnection) !void {
        const data = if (self.bytes.len == 0) null else self.bytes.ptr;
        const len: c_int = @intCast(self.bytes.len);
        if (self.reply) |*reply| {
            try check(c.natsConnection_PublishRequest(conn, self.subject.text().ptr, reply.text().ptr, data, len));
        } else {
            try check(c.natsConnection_Publish(conn, self.subject.text().ptr, data, len));
        }
    }
};

pub const Batch = struct {
    session: ?wire.Token,
    messages: queue.Fifo(Message) = .{},
};

pub const Client = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    config: Config,
    notify: *xev.Async,
    thread: ?std.Thread = null,
    stop: std.Io.Event = .unset,
    wake: std.Io.Event = .unset,
    complete: std.Io.Event = .unset,

    // No NATS connection call while holding this lock. On a session change
    // the old queues are detached under the same lock as the generation.
    mutex: std.Io.Mutex = .init,
    inbound: Batch = .{ .session = null },
    outbound: queue.Fifo(Publication) = .{},
    rx: queue.Budget = .{},
    tx: queue.Budget = .{},
    broken: bool = false,
    max_payload: usize = 0,
    rejected: u64 = 0,

    pub const Stats = struct {
        outgoing: usize,
        incoming: usize,
        rejected: u64,
    };

    pub fn stats(self: *Client) Stats {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return .{ .outgoing = self.tx.messages, .incoming = self.rx.messages, .rejected = self.rejected };
    }

    pub fn start(self: *Client) !void {
        self.thread = try std.Thread.spawn(.{}, run, .{self});
    }

    pub fn deinit(self: *Client) void {
        self.stop.set(self.io);
        self.wake.set(self.io);
        if (self.thread) |thread| thread.join();
        self.withdraw();
    }

    pub fn take(self: *Client) Batch {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const batch = self.inbound;
        self.inbound.messages = .{};
        return batch;
    }

    pub fn send(self: *Client, session: wire.Token, subject: Subject, reply: ?Subject, bytes: []const u8) Error!void {
        const item = try self.allocator.create(Publication);
        errdefer self.allocator.destroy(item);
        item.* = .{ .subject = subject, .reply = reply, .bytes = try self.allocator.dupe(u8, bytes) };
        errdefer self.allocator.free(item.bytes);

        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.stop.isSet() or self.broken or self.inbound.session == null or
            !std.mem.eql(u8, &session, &self.inbound.session.?)) return error.ConnectionFailed;
        if (bytes.len > self.max_payload or !self.tx.allows(self.config, bytes.len)) {
            self.rejected +|= 1;
            return error.SendFailed;
        }
        self.tx.add(bytes.len);
        self.outbound.push(item);
        self.wake.set(self.io);
    }

    fn signal(self: *Client) void {
        self.notify.notify() catch |err| std.log.err("[NATS] worker notification failed: {}", .{err});
    }

    fn run(self: *Client) void {
        library_used.store(true, .release);
        var endpoint: usize = 0;
        var failures: usize = 0;
        while (!self.stop.isSet()) {
            self.connected(self.config.servers[endpoint], &failures) catch |err| {
                if (self.stop.isSet()) return;
                failures +|= 1;
                if (std.math.isPowerOfTwo(failures)) {
                    std.log.warn("[NATS] {s} endpoint {} unavailable ({s}), attempt {}", .{
                        self.config.name, endpoint, @errorName(err), failures,
                    });
                }
            };
            endpoint = (endpoint + 1) % self.config.servers.len;
            if (failures % self.config.servers.len != 0) continue;
            self.stop.waitTimeout(self.io, .{ .duration = .{
                .raw = .fromMilliseconds(self.config.reconnect_wait_ms),
                .clock = .awake,
            } }) catch {};
        }
    }

    fn connected(self: *Client, url: [:0]const u8, failures: *usize) !void {
        const cfg = self.config;
        var opts: ?*c.natsOptions = null;
        try check(c.natsOptions_Create(&opts));
        defer c.natsOptions_Destroy(opts);
        try check(c.natsOptions_SetURL(opts, url.ptr));
        try check(c.natsOptions_SetName(opts, "lyune-gateway"));
        try check(c.natsOptions_SetTimeout(opts, cfg.connect_timeout_ms));
        try check(c.natsOptions_SetWriteDeadline(opts, cfg.connect_timeout_ms));
        try check(c.natsOptions_SetPingInterval(opts, @intCast(@min(cfg.idle_timeout_ms, std.math.maxInt(i64)))));
        try check(c.natsOptions_SetMaxPingsOut(opts, 2));
        // Library reconnect buffering could reissue a non-idempotent operation.
        try check(c.natsOptions_SetAllowReconnect(opts, false));
        try check(c.natsOptions_SetSendAsap(opts, true));
        try check(c.natsOptions_SetErrorHandler(opts, onBrokerError, null));
        if (cfg.root_cert_file) |ca| {
            try check(c.natsOptions_SetSecure(opts, true));
            try check(c.natsOptions_LoadCATrustedCertificates(opts, ca.ptr));
            if (cfg.cert_file) |cert| try check(c.natsOptions_LoadCertificatesChain(opts, cert.ptr, cfg.key_file.?.ptr));
        }
        if (cfg.credentials_file) |creds| try check(c.natsOptions_SetUserCredentialsFromFiles(opts, creds.ptr, null));

        var raw: ?*c.natsConnection = null;
        try check(c.natsConnection_Connect(&raw, opts));
        const conn = raw.?;
        defer c.natsConnection_Destroy(conn);
        const session = wire.newToken(self.io);
        const inbox = Subject.inbox(cfg.prefix, session);
        const pattern = Subject.init("{s}.>", .{inbox.text()});
        var sub: ?*c.natsSubscription = null;
        self.complete.reset();
        try check(c.natsConnection_Subscribe(&sub, conn, pattern.text().ptr, onMessage, self));
        defer c.natsSubscription_Destroy(sub);
        try check(c.natsSubscription_SetOnCompleteCB(sub, onComplete, self));
        defer {
            self.withdraw();
            c.natsConnection_Close(conn);
            // The callback runs on a library thread, possibly after Close.
            self.complete.waitUncancelable(self.io);
            // Pair with the last release in onComplete before reusing or freeing self.
            self.mutex.lockUncancelable(self.io);
            self.mutex.unlock(self.io);
        }
        try check(c.natsSubscription_SetPendingLimits(sub, @intCast(cfg.max_pending_messages), @intCast(cfg.max_pending_bytes)));
        try check(c.natsConnection_FlushTimeout(conn, cfg.connect_timeout_ms));
        const max_payload = c.natsConnection_GetMaxPayload(conn);
        if (max_payload <= 0 or self.complete.isSet()) return error.Disconnected;
        self.mutex.lockUncancelable(self.io);
        self.max_payload = @intCast(max_payload);
        self.inbound.session = session;
        self.broken = false;
        self.mutex.unlock(self.io);
        failures.* = 0;
        self.signal();
        try self.publishQueued(conn);
    }

    fn publishQueued(self: *Client, conn: *c.natsConnection) !void {
        // Session-offline events may still be queued at normal shutdown.
        // Drain only this live generation and bound the final broker barrier.
        var deadline: ?i64 = null;
        while (true) {
            if (self.complete.isSet()) return error.Disconnected;
            var remaining: i64 = 0;
            if (self.stop.isSet()) {
                const now = std.Io.Timestamp.now(self.io, .awake).toMilliseconds();
                if (deadline == null) deadline = now + self.config.connect_timeout_ms;
                remaining = deadline.? - now;
                if (remaining <= 0) {
                    std.log.warn("[NATS] {s} shutdown queue timed out", .{self.config.name});
                    return;
                }
            }
            self.mutex.lockUncancelable(self.io);
            if (self.broken) {
                self.mutex.unlock(self.io);
                return error.SlowConsumer;
            }
            const item = self.outbound.pop() orelse {
                self.wake.reset();
                self.mutex.unlock(self.io);
                if (deadline != null) {
                    const status = c.natsConnection_FlushTimeout(conn, remaining);
                    if (status != c.NATS_OK) std.log.warn("[NATS] {s} final flush: {s}", .{ self.config.name, c.natsStatus_GetText(status) });
                    return;
                }
                if (!self.complete.isSet() and !self.stop.isSet()) self.wake.waitUncancelable(self.io);
                continue;
            };
            self.mutex.unlock(self.io);
            defer {
                const size = item.bytes.len;
                item.destroy(self.allocator);
                self.mutex.lockUncancelable(self.io);
                self.tx.remove(size);
                self.mutex.unlock(self.io);
            }
            try item.publish(conn);
        }
    }

    fn withdraw(self: *Client) void {
        self.mutex.lockUncancelable(self.io);
        var pending = self.inbound;
        var publications = self.outbound;
        self.inbound = .{ .session = null };
        self.outbound = .{};
        self.tx = .{};
        self.mutex.unlock(self.io);
        if (pending.session != null and !self.stop.isSet()) self.signal();
        while (pending.messages.pop()) |item| item.release();
        while (publications.pop()) |item| item.destroy(self.allocator);
    }

    // nats.c may reject a message before onMessage runs, including the
    // first one. Closing the affected connection also wakes the publisher
    // through subscription completion. No application pointer escapes to
    // the library's separate asynchronous error dispatcher.
    fn onBrokerError(conn: ?*c.natsConnection, _: ?*c.natsSubscription, status: c.natsStatus, _: ?*anyopaque) callconv(.c) void {
        std.log.warn("[NATS] asynchronous failure: {s}", .{c.natsStatus_GetText(status)});
        c.natsConnection_Close(conn);
    }

    fn onComplete(ctx: ?*anyopaque) callconv(.c) void {
        const self: *Client = @ptrCast(@alignCast(ctx.?));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.complete.set(self.io);
        self.wake.set(self.io);
    }

    fn onMessage(_: ?*c.natsConnection, sub: ?*c.natsSubscription, msg: ?*c.natsMsg, ctx: ?*anyopaque) callconv(.c) void {
        const self: *Client = @ptrCast(@alignCast(ctx.?));
        const raw = msg orelse return;
        var dropped: i64 = 0;
        const lost = c.natsSubscription_GetDropped(sub, &dropped) != c.NATS_OK or dropped != 0;
        const size: usize = @intCast(c.natsMsg_GetDataLength(raw));
        self.mutex.lockUncancelable(self.io);
        if (self.inbound.session != null and !self.broken) {
            if (!lost and self.rx.allows(self.config, size)) {
                if (self.allocator.create(Message)) |item| {
                    item.* = .{ .raw = raw, .owner = self };
                    const empty = self.inbound.messages.first == null;
                    self.inbound.messages.push(item);
                    self.rx.add(size);
                    self.mutex.unlock(self.io);
                    if (empty) self.signal();
                    return;
                } else |_| {}
            }
            // A missing chunk invalidates ordering. Fail the connection instead
            // of delivering a truncated stream as a successful response.
            self.rejected +|= 1;
            self.broken = true;
            self.wake.set(self.io);
        }
        self.mutex.unlock(self.io);
        c.natsMsg_Destroy(raw);
    }
};

fn check(status: c.natsStatus) !void {
    if (status != c.NATS_OK) {
        std.log.debug("[NATS] {s}", .{c.natsStatus_GetText(status)});
        return error.NatsError;
    }
}
