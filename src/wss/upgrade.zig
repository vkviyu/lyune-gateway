//! HTTP Upgrade 请求解析、Origin 策略与 Host/SNI 校验。此处只处理明文字节。
const std = @import("std");

pub const path = "/lyune/v2";
pub const subprotocol = "lyune.v2";
pub const max_http_head_size: usize = 8 * 1024;
const websocket_guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

pub const UpgradeRequest = struct {
    key: []const u8,
    origin: ?[]const u8,
    host: []const u8,
    consumed: usize,
};

pub const OriginPolicy = struct {
    allowed: []const []const u8,
    /// 原生非浏览器客户端可能没有 Origin。该降级必须由配置显式打开。
    allow_missing: bool = false,

    pub fn allows(self: OriginPolicy, origin: ?[]const u8) bool {
        const value = origin orelse return self.allow_missing;
        for (self.allowed) |candidate| {
            if (std.mem.eql(u8, candidate, value)) return true;
        }
        return false;
    }
};

pub const UpgradeError = error{
    NeedMore,
    HeaderTooLarge,
    MalformedRequest,
    WrongMethodOrVersion,
    WrongPath,
    MissingHost,
    DuplicateHost,
    MissingUpgrade,
    MissingConnectionUpgrade,
    MissingWebSocketKey,
    DuplicateWebSocketKey,
    InvalidWebSocketKey,
    WrongWebSocketVersion,
    DuplicateWebSocketVersion,
    MissingSubprotocol,
    DuplicateOrigin,
};

/// 解析一份完整或部分 HTTP/1.1 Upgrade head。返回切片借用 `input`。
pub fn parseUpgrade(input: []const u8) UpgradeError!UpgradeRequest {
    if (input.len > max_http_head_size and std.mem.indexOf(u8, input, "\r\n\r\n") == null) {
        return error.HeaderTooLarge;
    }
    const end = std.mem.indexOf(u8, input, "\r\n\r\n") orelse return error.NeedMore;
    const consumed = end + 4;
    if (consumed > max_http_head_size) return error.HeaderTooLarge;
    const head = input[0..end];

    const first_end = std.mem.indexOf(u8, head, "\r\n") orelse return error.MalformedRequest;
    const request_line = head[0..first_end];
    var request_parts = std.mem.splitScalar(u8, request_line, ' ');
    const method = request_parts.next() orelse return error.MalformedRequest;
    const target = request_parts.next() orelse return error.MalformedRequest;
    const http_version = request_parts.next() orelse return error.MalformedRequest;
    if (request_parts.next() != null) return error.MalformedRequest;
    if (!std.mem.eql(u8, method, "GET") or !std.mem.eql(u8, http_version, "HTTP/1.1")) {
        return error.WrongMethodOrVersion;
    }
    if (!std.mem.eql(u8, target, path)) return error.WrongPath;

    var host: ?[]const u8 = null;
    var key: ?[]const u8 = null;
    var origin: ?[]const u8 = null;
    var upgrade = false;
    var connection_upgrade = false;
    var version_13 = false;
    var version_seen = false;
    var protocol_match = false;

    var lines = std.mem.splitSequence(u8, head[first_end + 2 ..], "\r\n");
    while (lines.next()) |line| {
        if (line.len == 0 or line[0] == ' ' or line[0] == '\t') return error.MalformedRequest;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.MalformedRequest;
        const name = line[0..colon];
        const value = trimOws(line[colon + 1 ..]);
        if (!validHeaderName(name) or !validHeaderValue(value)) return error.MalformedRequest;

        if (std.ascii.eqlIgnoreCase(name, "host")) {
            if (host != null) return error.DuplicateHost;
            host = value;
        } else if (std.ascii.eqlIgnoreCase(name, "upgrade")) {
            upgrade = upgrade or containsToken(value, "websocket");
        } else if (std.ascii.eqlIgnoreCase(name, "connection")) {
            connection_upgrade = connection_upgrade or containsToken(value, "upgrade");
        } else if (std.ascii.eqlIgnoreCase(name, "sec-websocket-key")) {
            if (key != null) return error.DuplicateWebSocketKey;
            key = value;
        } else if (std.ascii.eqlIgnoreCase(name, "sec-websocket-version")) {
            if (version_seen) return error.DuplicateWebSocketVersion;
            version_seen = true;
            version_13 = std.mem.eql(u8, value, "13");
        } else if (std.ascii.eqlIgnoreCase(name, "sec-websocket-protocol")) {
            protocol_match = protocol_match or containsToken(value, subprotocol);
        } else if (std.ascii.eqlIgnoreCase(name, "origin")) {
            if (origin != null) return error.DuplicateOrigin;
            origin = value;
        }
    }

    const actual_host = host orelse return error.MissingHost;
    if (actual_host.len == 0) return error.MissingHost;
    if (!upgrade) return error.MissingUpgrade;
    if (!connection_upgrade) return error.MissingConnectionUpgrade;
    const actual_key = key orelse return error.MissingWebSocketKey;
    if (!validKey(actual_key)) return error.InvalidWebSocketKey;
    if (!version_13) return error.WrongWebSocketVersion;
    if (!protocol_match) return error.MissingSubprotocol;
    return .{ .key = actual_key, .origin = origin, .host = actual_host, .consumed = consumed };
}

/// 生成 101 响应，并固定回显 `lyune.v2` 子协议。输出上限当前为 173 字节。
pub fn buildUpgradeResponse(out: []u8, key: []const u8) ![]const u8 {
    if (!validKey(key)) return error.InvalidWebSocketKey;
    var sha1 = std.crypto.hash.Sha1.init(.{});
    sha1.update(key);
    sha1.update(websocket_guid);
    var digest: [std.crypto.hash.Sha1.digest_length]u8 = undefined;
    sha1.final(&digest);
    var accept: [28]u8 = undefined;
    _ = std.base64.standard.Encoder.encode(&accept, &digest);
    return std.fmt.bufPrint(
        out,
        "HTTP/1.1 101 Switching Protocols\r\n" ++
            "Upgrade: websocket\r\n" ++
            "Connection: Upgrade\r\n" ++
            "Sec-WebSocket-Accept: {s}\r\n" ++
            "Sec-WebSocket-Protocol: " ++ subprotocol ++ "\r\n\r\n",
        .{accept},
    );
}

fn validKey(key: []const u8) bool {
    const decoded_len = std.base64.standard.Decoder.calcSizeForSlice(key) catch return false;
    if (decoded_len != 16) return false;
    var decoded: [16]u8 = undefined;
    std.base64.standard.Decoder.decode(&decoded, key) catch return false;
    return true;
}

fn trimOws(value: []const u8) []const u8 {
    return std.mem.trim(u8, value, " \t");
}

fn containsToken(value: []const u8, expected: []const u8) bool {
    var tokens = std.mem.splitScalar(u8, value, ',');
    while (tokens.next()) |raw| {
        if (std.ascii.eqlIgnoreCase(trimOws(raw), expected)) return true;
    }
    return false;
}

fn validHeaderName(name: []const u8) bool {
    if (name.len == 0) return false;
    for (name) |byte| {
        if (!(std.ascii.isAlphanumeric(byte) or std.mem.indexOfScalar(u8, "!#$%&'*+-.^_`|~", byte) != null)) {
            return false;
        }
    }
    return true;
}

fn validHeaderValue(value: []const u8) bool {
    for (value) |byte| {
        if (byte == 0 or byte == '\r' or byte == '\n' or (byte < 0x20 and byte != '\t')) return false;
    }
    return true;
}

pub fn hostMatchesServerName(host: []const u8, server_name: ?[]const u8) bool {
    const expected = server_name orelse return false;
    if (std.ascii.eqlIgnoreCase(host, expected)) return true;
    if (host.len <= expected.len + 1 or host[expected.len] != ':') return false;
    if (!std.ascii.eqlIgnoreCase(host[0..expected.len], expected)) return false;
    const port_text = host[expected.len + 1 ..];
    for (port_text) |byte| if (!std.ascii.isDigit(byte)) return false;
    const port = std.fmt.parseInt(u16, port_text, 10) catch return false;
    return port != 0;
}

test "Upgrade parser validates key protocol and Origin policy" {
    const request =
        "GET /lyune/v2 HTTP/1.1\r\n" ++
        "Host: gateway.example.com\r\n" ++
        "Upgrade: WebSocket\r\n" ++
        "Connection: keep-alive, Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" ++
        "Sec-WebSocket-Version: 13\r\n" ++
        "Sec-WebSocket-Protocol: other, lyune.v2\r\n" ++
        "Origin: https://chat.example.com\r\n\r\n" ++
        "next";
    const parsed = try parseUpgrade(request);
    try std.testing.expectEqualStrings("gateway.example.com", parsed.host);
    try std.testing.expectEqualStrings("https://chat.example.com", parsed.origin.?);
    try std.testing.expectEqual(request.len - 4, parsed.consumed);
    const policy = OriginPolicy{ .allowed = &.{"https://chat.example.com"} };
    try std.testing.expect(policy.allows(parsed.origin));
    try std.testing.expect(!policy.allows("https://evil.example"));
    try std.testing.expect(!policy.allows(null));
}

test "Upgrade response matches the RFC 6455 example" {
    var response: [256]u8 = undefined;
    const bytes = try buildUpgradeResponse(&response, "dGhlIHNhbXBsZSBub25jZQ==");
    try std.testing.expect(std.mem.indexOf(u8, bytes, "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "Sec-WebSocket-Protocol: lyune.v2\r\n") != null);
}

test "Upgrade rejects protocol downgrade and malformed keys" {
    const missing_protocol =
        "GET /lyune/v2 HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n" ++
        "Connection: Upgrade\r\nSec-WebSocket-Key: bad\r\nSec-WebSocket-Version: 13\r\n\r\n";
    try std.testing.expectError(error.InvalidWebSocketKey, parseUpgrade(missing_protocol));

    const wrong_path =
        "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n" ++
        "Sec-WebSocket-Protocol: lyune.v2\r\n\r\n";
    try std.testing.expectError(error.WrongPath, parseUpgrade(wrong_path));

    const duplicate_host =
        "GET /lyune/v2 HTTP/1.1\r\nHost: localhost\r\nHost: attacker.example\r\n" ++
        "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n" ++
        "Sec-WebSocket-Protocol: lyune.v2\r\n\r\n";
    try std.testing.expectError(error.DuplicateHost, parseUpgrade(duplicate_host));

    const wrong_version =
        "GET /lyune/v2 HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 12, 13\r\n" ++
        "Sec-WebSocket-Protocol: lyune.v2\r\n\r\n";
    try std.testing.expectError(error.WrongWebSocketVersion, parseUpgrade(wrong_version));

    const duplicate_version =
        "GET /lyune/v2 HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n" ++
        "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: lyune.v2\r\n\r\n";
    try std.testing.expectError(error.DuplicateWebSocketVersion, parseUpgrade(duplicate_version));

    const split_upgrade =
        "GET /lyune/v2 HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nUpgrade: h2c\r\n" ++
        "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" ++
        "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: lyune.v2\r\n\r\n";
    _ = try parseUpgrade(split_upgrade);
}

test "HTTP Host must match the TLS SNI while allowing an explicit port" {
    try std.testing.expect(hostMatchesServerName("gateway.example", "gateway.example"));
    try std.testing.expect(hostMatchesServerName("GATEWAY.EXAMPLE:8444", "gateway.example"));
    try std.testing.expect(!hostMatchesServerName("gateway.example.evil", "gateway.example"));
    try std.testing.expect(!hostMatchesServerName("gateway.example:", "gateway.example"));
    try std.testing.expect(!hostMatchesServerName("gateway.example:bad", "gateway.example"));
    try std.testing.expect(!hostMatchesServerName("gateway.example:0", "gateway.example"));
    try std.testing.expect(!hostMatchesServerName("gateway.example:65536", "gateway.example"));
    try std.testing.expect(!hostMatchesServerName("gateway.example", null));
}
