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
const Broker = @import("broker.zig");
pub const shutdownLibrary = Broker.shutdownLibrary;

/// One allocation follows a message from the callback through the batch and
/// route queues. Only release() returns its credit after the Worker is done.
pub const Message = struct {
    next: ?*Message = null,
    payload: Broker.Message,
    owner: *Client,
    address: wire.Address = undefined,

    pub fn release(self: *Message) void {
        const client = self.owner;
        const size = self.payload.data().len;
        self.payload.destroy();
        client.allocator.destroy(self);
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

    fn publish(self: *const Publication, broker: Broker) !void {
        const reply = if (self.reply) |*to| to.text() else null;
        try broker.publish(self.subject.text(), reply, self.bytes);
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

    pub fn congested(self: *Client, paused: bool) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const divisor: u32 = if (paused) 4 else 2;
        return self.tx.messages > self.config.max_pending_messages / divisor or self.tx.bytes > self.config.max_pending_bytes / divisor;
    }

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
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const current = self.inbound.session orelse return error.ConnectionFailed;
        if (self.stop.isSet() or self.complete.isSet() or self.broken) return error.ConnectionFailed;
        if (!std.mem.eql(u8, &session, &current)) return error.ConnectionFailed;
        if (bytes.len > self.max_payload or !self.tx.allows(self.config, bytes.len)) {
            self.rejected +|= 1;
            return error.SendFailed;
        }
        // Admission precedes copying. No broker call or wakeup can observe a
        // partially initialized publication, even during a generation change.
        const item = try self.allocator.create(Publication);
        errdefer self.allocator.destroy(item);
        item.* = .{ .subject = subject, .reply = reply, .bytes = try self.allocator.dupe(u8, bytes) };
        self.tx.add(bytes.len);
        self.outbound.push(item);
        self.wake.set(self.io);
    }

    fn signal(self: *Client) void {
        self.notify.notify() catch |err| std.log.err("[NATS] worker notification failed: {}", .{err});
    }

    fn run(self: *Client) void {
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
        const broker = try Broker.connect(cfg, url);
        defer broker.deinit();
        const session = wire.newToken(self.io);
        const inbox = Subject.inbox(cfg.prefix, session);
        const pattern = Subject.init("{s}.>", .{inbox.text()});
        self.complete.reset();
        const sub = try broker.subscribe(pattern.text(), self);
        defer sub.deinit();
        defer self.endSession(broker);

        try sub.setLimits(cfg);
        try broker.flush(cfg.connect_timeout_ms);
        try self.activate(session, try broker.maxPayload());
        failures.* = 0;
        self.signal();
        try self.publishQueued(broker);
    }

    /// Publish the generation only after the broker has acknowledged the
    /// subscription. Serialize with onComplete to avoid resurrecting a dead link.
    fn activate(self: *Client, session: wire.Token, max_payload: usize) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.complete.isSet() or self.stop.isSet()) return error.Disconnected;
        self.max_payload = max_payload;
        self.inbound.session = session;
        self.broken = false;
    }

    fn endSession(self: *Client, broker: Broker) void {
        self.withdraw();
        broker.close();
        self.complete.waitUncancelable(self.io);
        // Pair with the final unlock in onComplete before reusing or freeing self.
        self.mutex.lockUncancelable(self.io);
        self.mutex.unlock(self.io);
    }

    fn nextPublication(self: *Client) !?*Publication {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.broken) return error.SlowConsumer;
        if (self.outbound.pop()) |item| return item;
        // Queue emptiness and reset must be observed in the same critical
        // section to avoid losing the wakeup for the next send().
        self.wake.reset();
        return null;
    }

    fn releasePublication(self: *Client, item: *Publication) void {
        const size = item.bytes.len;
        item.destroy(self.allocator);
        self.mutex.lockUncancelable(self.io);
        self.tx.remove(size);
        self.mutex.unlock(self.io);
    }

    fn publishQueued(self: *Client, broker: Broker) !void {
        // Drain only this live generation on normal shutdown.
        var deadline: ?i64 = null;
        while (!self.complete.isSet()) {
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
            if (try self.nextPublication()) |item| {
                defer self.releasePublication(item);
                try item.publish(broker);
                continue;
            }
            if (deadline != null) {
                broker.flush(remaining) catch |err| std.log.warn("[NATS] {s} final flush: {}", .{ self.config.name, err });
                return;
            }
            if (!self.complete.isSet() and !self.stop.isSet()) self.wake.waitUncancelable(self.io);
        }
        return error.Disconnected;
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

    pub fn onComplete(self: *Client) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.complete.set(self.io);
        self.wake.set(self.io);
    }

    pub fn onMessage(self: *Client, msg: Broker.Message, lost: bool) void {
        const size = msg.data().len;
        switch (self.enqueue(msg, size, lost)) {
            .discard => msg.destroy(),
            .notify => self.signal(),
            .queued => {},
        }
    }

    fn enqueue(self: *Client, msg: Broker.Message, size: usize, lost: bool) enum { discard, notify, queued } {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.inbound.session == null or self.broken) return .discard;
        if (lost or !self.rx.allows(self.config, size)) {
            self.failSession();
            return .discard;
        }
        const item = self.allocator.create(Message) catch {
            self.failSession();
            return .discard;
        };
        const empty = self.inbound.messages.first == null;
        item.* = .{ .payload = msg, .owner = self };
        self.inbound.messages.push(item);
        self.rx.add(size);
        return if (empty) .notify else .queued;
    }

    /// Called under the mutex. Continuing after a lost chunk could deliver
    /// a truncated stream as a successful response.
    fn failSession(self: *Client) void {
        self.rejected +|= 1;
        self.broken = true;
        self.wake.set(self.io);
    }
};
