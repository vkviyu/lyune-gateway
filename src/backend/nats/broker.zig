//! The nats.c boundary. Connection, subscription and message ownership are
//! explicit. No Worker, route or application context is stored in the library's
//! asynchronous error handler.
const std = @import("std");
const Config = @import("../config.zig").NatsConfig;
const Broker = @This();
const c = @cImport({
    @cDefine("NATS_STATIC", "1");
    @cDefine("NATS_HAS_TLS", "1");
    @cInclude("nats.h");
});

handle: *c.natsConnection,

var library_used: std.atomic.Value(bool) = .init(false);

/// Called by the process owner after every worker, including reloads, has joined.
pub fn shutdownLibrary() void {
    if (!library_used.swap(false, .acq_rel)) return;
    const status = c.nats_CloseAndWait(5_000);
    if (status != c.NATS_OK) std.log.warn("[NATS] shutdown: {s}", .{c.natsStatus_GetText(status)});
}

pub const Message = struct {
    raw: *c.natsMsg,

    /// Exercise the real receive and release path without a broker thread.
    pub fn forTest(bytes: []const u8) !Message {
        // The usual connection setup initializes nats.c's message collector.
        try check(c.nats_Open(-1));
        library_used.store(true, .release);
        var raw: ?*c.natsMsg = null;
        try check(c.natsMsg_Create(&raw, "test.push", null, bytes.ptr, @intCast(bytes.len)));
        return .{ .raw = raw.? };
    }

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

    pub fn destroy(self: Message) void {
        c.natsMsg_Destroy(self.raw);
    }
};

pub fn connect(cfg: Config, url: [:0]const u8) !Broker {
    library_used.store(true, .release);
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
    return .{ .handle = raw.? };
}

pub fn close(self: Broker) void {
    c.natsConnection_Close(self.handle);
}

pub fn deinit(self: Broker) void {
    c.natsConnection_Destroy(self.handle);
}

pub fn publish(self: Broker, subject: [:0]const u8, reply: ?[:0]const u8, bytes: []const u8) !void {
    const data = if (bytes.len == 0) null else bytes.ptr;
    const len: c_int = @intCast(bytes.len);
    if (reply) |to| {
        try check(c.natsConnection_PublishRequest(self.handle, subject.ptr, to.ptr, data, len));
    } else {
        try check(c.natsConnection_Publish(self.handle, subject.ptr, data, len));
    }
}

pub fn flush(self: Broker, timeout_ms: i64) !void {
    try check(c.natsConnection_FlushTimeout(self.handle, timeout_ms));
}

pub fn maxPayload(self: Broker) !usize {
    const limit = c.natsConnection_GetMaxPayload(self.handle);
    if (limit <= 0) return error.Disconnected;
    return @intCast(limit);
}

pub const Subscription = struct {
    handle: *c.natsSubscription,

    pub fn setLimits(self: Subscription, cfg: Config) !void {
        try check(c.natsSubscription_SetPendingLimits(self.handle, @intCast(cfg.max_pending_messages), @intCast(cfg.max_pending_bytes)));
    }

    pub fn deinit(self: Subscription) void {
        c.natsSubscription_Destroy(self.handle);
    }
};

/// On success the listener must stay alive until onComplete has returned.
/// Install the completion callback before returning the subscription, so all
/// subsequent failures (including limit and flush errors) share one teardown.
pub fn subscribe(self: Broker, pattern: [:0]const u8, listener: anytype) !Subscription {
    const Listener = @TypeOf(listener);
    const Callbacks = struct {
        fn complete(ctx: ?*anyopaque) callconv(.c) void {
            const target: Listener = @ptrCast(@alignCast(ctx.?));
            target.onComplete();
        }

        fn message(_: ?*c.natsConnection, sub: ?*c.natsSubscription, msg: ?*c.natsMsg, ctx: ?*anyopaque) callconv(.c) void {
            const target: Listener = @ptrCast(@alignCast(ctx.?));
            const raw = msg orelse return;
            var dropped: i64 = 0;
            const lost = c.natsSubscription_GetDropped(sub, &dropped) != c.NATS_OK or dropped != 0;
            target.onMessage(.{ .raw = raw }, lost);
        }
    };
    var raw: ?*c.natsSubscription = null;
    try check(c.natsConnection_Subscribe(&raw, self.handle, pattern.ptr, Callbacks.message, listener));
    errdefer c.natsSubscription_Destroy(raw);
    try check(c.natsSubscription_SetOnCompleteCB(raw, Callbacks.complete, listener));
    return .{ .handle = raw.? };
}

// nats.c may reject a message before onMessage runs, including the
// first one. Closing the affected connection also wakes the publisher
// through subscription completion. No application pointer escapes to
// the library's separate asynchronous error dispatcher.
fn onBrokerError(conn: ?*c.natsConnection, _: ?*c.natsSubscription, status: c.natsStatus, _: ?*anyopaque) callconv(.c) void {
    std.log.warn("[NATS] asynchronous failure: {s}", .{c.natsStatus_GetText(status)});
    c.natsConnection_Close(conn);
}

fn check(status: c.natsStatus) !void {
    if (status != c.NATS_OK) {
        std.log.debug("[NATS] {s}", .{c.natsStatus_GetText(status)});
        return error.NatsError;
    }
}
