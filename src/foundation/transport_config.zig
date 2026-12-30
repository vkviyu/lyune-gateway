//! JSON transport settings. Validation runs before app/config.zig resolves
//! paths and creates the immutable, transport-specific backend profiles.
const std = @import("std");
const InvalidBackend = error{InvalidBackendConfig};

pub const default_alpn = "lyune/2";
pub const default_congestion_control = "bbr";

pub const CongestionControl = enum { bbr, cubic, reno, fast };

pub fn parseCongestionControl(value: []const u8) !CongestionControl {
    if (std.mem.eql(u8, value, "bbr")) return .bbr;
    if (std.mem.eql(u8, value, "cubic")) return .cubic;
    if (std.mem.eql(u8, value, "newreno")) return .reno;
    if (std.mem.eql(u8, value, "fast")) return .fast;
    return error.InvalidCongestionControl;
}

pub const Backend = struct {
    transport: enum { quic, nats },
    endpoints: []const Endpoint,
    tls: Tls = .{},
    idle_timeout_ms: u64 = 30_000,
    alpn: ?[]const u8 = null,
    congestion_control: ?[]const u8 = null,
    nats: ?Nats = null,

    pub fn validate(self: Backend) InvalidBackend!void {
        if (self.endpoints.len == 0 or self.idle_timeout_ms == 0 or
            self.idle_timeout_ms > std.math.maxInt(u64) / std.time.us_per_ms) return error.InvalidBackendConfig;
        try self.tls.validate();
        for (self.endpoints) |ep| {
            if (ep.port == 0 or !validString(ep.host)) return error.InvalidBackendConfig;
        }
        switch (self.transport) {
            .quic => {
                if (!self.tls.enabled or self.nats != null) return error.InvalidBackendConfig;
                const alpn = self.quicAlpn();
                if (alpn.len == 0 or alpn.len > 255) return error.InvalidBackendConfig;
                _ = parseCongestionControl(self.quicCongestionControl()) catch return error.InvalidBackendConfig;
            },
            .nats => {
                if (!self.tls.verify_certificate or self.alpn != null or self.congestion_control != null)
                    return error.InvalidBackendConfig;
                const opts = self.nats orelse return error.InvalidBackendConfig;
                try opts.validate();
                for (self.endpoints) |ep| try ep.validateNatsHost();
            },
        }
    }

    pub fn quicAlpn(self: Backend) []const u8 {
        return self.alpn orelse default_alpn;
    }

    pub fn quicCongestionControl(self: Backend) []const u8 {
        return self.congestion_control orelse default_congestion_control;
    }
};

pub const Endpoint = struct {
    host: []const u8,
    port: u16,

    /// URLs are assembled from bare hosts. Reject embedded credentials,
    /// schemes, ports and lists before passing a server URL to nats.c.
    fn validateNatsHost(self: Endpoint) InvalidBackend!void {
        if (self.host.len > 253) return error.InvalidBackendConfig;
        if (std.mem.indexOfScalar(u8, self.host, ':') != null) {
            _ = std.Io.net.Ip6Address.parse(self.host, self.port) catch return error.InvalidBackendConfig;
            return;
        }
        for (self.host) |c| if (c != '.' and !nameChar(c)) return error.InvalidBackendConfig;
    }
};

const Tls = struct {
    enabled: bool = true,
    verify_certificate: bool = true,
    root_certificate_file: ?[]const u8 = null,
    client_certificate_file: ?[]const u8 = null,
    client_private_key_file: ?[]const u8 = null,

    fn validate(self: Tls) InvalidBackend!void {
        if (self.enabled and self.verify_certificate and self.root_certificate_file == null)
            return error.InvalidBackendConfig;
        if ((self.client_certificate_file == null) != (self.client_private_key_file == null))
            return error.InvalidBackendConfig;
        for ([_]?[]const u8{ self.root_certificate_file, self.client_certificate_file, self.client_private_key_file }) |opt| {
            const path = opt orelse continue;
            if (!self.enabled or !validString(path)) return error.InvalidBackendConfig;
        }
    }
};

pub const Nats = struct {
    subject_prefix: []const u8,
    credentials_file: ?[]const u8 = null,
    connect_timeout_ms: u32 = 2_000,
    reconnect_wait_ms: u32 = 1_000,
    max_pending_messages: u32 = 1024,
    max_pending_bytes: u32 = 8 * 1024 * 1024,
    max_inflight: u32 = 4096,

    fn validate(self: Nats) InvalidBackend!void {
        if (!validPrefix(self.subject_prefix) or self.max_inflight == 0) return error.InvalidBackendConfig;
        if (self.credentials_file) |path| {
            if (!validString(path)) return error.InvalidBackendConfig;
        }
        for ([_]u32{ self.connect_timeout_ms, self.reconnect_wait_ms }) |ms| {
            if (ms == 0 or ms > 60_000) return error.InvalidBackendConfig;
        }
        // natsSubscription_SetPendingLimits takes two positive C ints.
        for ([_]u32{ self.max_pending_messages, self.max_pending_bytes }) |limit| {
            if (limit == 0 or limit > std.math.maxInt(i32)) return error.InvalidBackendConfig;
        }
    }

    fn validPrefix(prefix: []const u8) bool {
        if (prefix.len == 0 or prefix.len > 64) return false;
        var parts = std.mem.splitScalar(u8, prefix, '.');
        while (parts.next()) |part| {
            if (part.len == 0) return false;
            for (part) |c| if (!nameChar(c)) return false;
        }
        return true;
    }
};

fn nameChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '-' or c == '_';
}

fn validString(s: []const u8) bool {
    return s.len != 0 and std.mem.indexOfScalar(u8, s, 0) == null;
}

test "NATS requires explicit secure or plaintext policy and a concrete prefix" {
    const t = std.testing;
    var svc = Backend{
        .transport = .nats,
        .endpoints = &.{.{ .host = "localhost", .port = 4222 }},
    };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.nats = .{ .subject_prefix = "lyune.office" };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.tls.root_certificate_file = "ca.pem";
    try svc.validate();
    svc.tls.verify_certificate = false;
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.tls = .{ .enabled = false, .root_certificate_file = "unused.pem" };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.tls = .{ .enabled = false };
    try svc.validate();
    for ([_][]const u8{ "", "x.", ".y", "x..y", "*", "x.>", "$SYS", "x y", "x\x00y", "x" ** 65 }) |prefix| {
        svc.nats.?.subject_prefix = prefix;
        try t.expectError(error.InvalidBackendConfig, svc.validate());
    }
    svc.nats.?.subject_prefix = "tenant_2.im-eu";
    svc.endpoints = &.{.{ .host = "::1", .port = 4222 }};
    try svc.validate();
    for ([_][]const u8{ "nats://example.com", "host:4222", "user@host", "a,b", "a/b", "a\nb", "a\x00b" }) |host| {
        svc.endpoints = &.{.{ .host = host, .port = 4222 }};
        try t.expectError(error.InvalidBackendConfig, svc.validate());
    }
}

test "transport-specific fields and unsafe queue limits are rejected during loading" {
    const t = std.testing;
    const config = Backend{
        .transport = .nats,
        .tls = .{ .enabled = false },
        .endpoints = &.{.{ .host = "127.0.0.1", .port = 4222 }},
        .nats = .{ .subject_prefix = "office" },
    };
    inline for (.{ "connect_timeout_ms", "reconnect_wait_ms", "max_pending_messages", "max_pending_bytes", "max_inflight" }) |field| {
        var svc = config;
        @field(svc.nats.?, field) = 0;
        try t.expectError(error.InvalidBackendConfig, svc.validate());
    }
    var svc = config;
    svc.nats.?.max_pending_bytes = std.math.maxInt(u32);
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.nats.?.credentials_file = "creds\x00invalid";
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.alpn = "lyune/2";
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.congestion_control = "bbr";
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc = config;
    svc.transport = .quic;
    svc.tls = .{ .verify_certificate = false };
    try t.expectError(error.InvalidBackendConfig, svc.validate());
    svc.nats = null;
    try svc.validate();
    svc.tls.enabled = false;
    try t.expectError(error.InvalidBackendConfig, svc.validate());
}
