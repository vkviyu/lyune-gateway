//! Only the subject envelope is NATS-specific. Payloads are unmodified Lyune frames.
const std = @import("std");
const ScopedRoute = @import("../registry.zig").ScopedRoute;

pub const Token = [32]u8;
pub const Address = struct {
    route: Token,
    destination: union(enum) {
        response: struct { handle: u64, signal: enum { frame, stop, reset } },
        push: Token,
    },
};

pub fn newToken(io: std.Io) Token {
    var bytes: [16]u8 = undefined;
    io.random(&bytes);
    return std.fmt.bytesToHex(bytes, .lower);
}

/// The prefix is at most 64 bytes. All remaining components have fixed bounds.
/// Keep the sentinel with the value so a queued subject never aliases a stack buffer.
pub const Subject = struct {
    buf: [192]u8 = undefined,
    len: u8 = 0,

    pub fn init(comptime fmt: []const u8, args: anytype) Subject {
        var result: Subject = .{};
        const s = std.fmt.bufPrintZ(&result.buf, fmt, args) catch unreachable;
        result.len = @intCast(s.len);
        return result;
    }

    pub fn text(self: *const Subject) [:0]const u8 {
        return self.buf[0..self.len :0];
    }

    pub fn request(prefix: []const u8, scope: ScopedRoute) Subject {
        return init("{s}.req.{}.{}.{}", .{ prefix, scope.realm, scope.route.group, scope.route.route_key });
    }

    pub fn inbox(prefix: []const u8, session: Token) Subject {
        return init("{s}.gw.{s}", .{ prefix, session });
    }

    pub fn response(self: *const Subject, route: Token, handle: u64) Subject {
        return init("{s}.{s}.r.{x:0>16}", .{ self.text(), route, handle });
    }

    /// Never publish to an arbitrary Reply supplied by a subscriber.
    pub fn private(prefix: []const u8, raw: []const u8) ?Subject {
        const suffix = under(prefix, raw) orelse return null;
        var parts = std.mem.splitScalar(u8, suffix, '.');
        if (!std.mem.eql(u8, parts.next() orelse return null, "in")) return null;
        _ = token(parts.next() orelse return null) orelse return null;
        _ = token(parts.next() orelse return null) orelse return null;
        if (parts.next() != null) return null;
        return init("{s}", .{raw});
    }

    pub fn parse(self: *const Subject, raw: []const u8) ?Address {
        const suffix = under(self.text(), raw) orelse return null;
        var parts = std.mem.splitScalar(u8, suffix, '.');
        const route = token(parts.next() orelse return null) orelse return null;
        const kind = parts.next() orelse return null;
        const id = parts.next() orelse return null;
        if (std.mem.eql(u8, kind, "p")) {
            if (parts.next() != null) return null;
            return .{ .route = route, .destination = .{ .push = token(id) orelse return null } };
        }
        if (!std.mem.eql(u8, kind, "r") or id.len != 16 or !hex(id)) return null;
        const handle = std.fmt.parseInt(u64, id, 16) catch return null;
        const signal = parts.next();
        if (parts.next() != null) return null;
        return .{ .route = route, .destination = .{ .response = .{
            .handle = handle,
            .signal = if (signal) |s| blk: {
                if (std.mem.eql(u8, s, "stop")) break :blk .stop;
                if (std.mem.eql(u8, s, "reset")) break :blk .reset;
                return null;
            } else .frame,
        } } };
    }
};

fn under(prefix: []const u8, raw: []const u8) ?[]const u8 {
    if (raw.len <= prefix.len or !std.mem.startsWith(u8, raw, prefix) or raw[prefix.len] != '.') return null;
    return raw[prefix.len + 1 ..];
}

fn hex(s: []const u8) bool {
    for (s) |c| if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return false;
    return true;
}

fn token(s: []const u8) ?Token {
    if (s.len != 32 or !hex(s)) return null;
    return s[0..32].*;
}

test "strict subjects bind the route and session independently of payloads" {
    const t = std.testing;
    const prefix = "office.dev";
    const session = "0123456789abcdef0123456789abcdef";
    const route = "abcdef0123456789abcdef0123456789";
    const req = Subject.request(prefix, ScopedRoute.init(2, 1, 3));
    try t.expectEqualStrings("office.dev.req.2.1.3", req.text());
    const inbox = Subject.inbox(prefix, session.*);
    const response = inbox.response(route.*, 256);
    const raw = prefix ++ ".gw." ++ session ++ "." ++ route ++ ".r.0000000000000100";
    try t.expectEqualStrings(raw, response.text());
    const parsed = inbox.parse(raw ++ ".stop").?;
    try t.expectEqual(route.*, parsed.route);
    try t.expectEqual(256, parsed.destination.response.handle);
    try t.expectEqual(.stop, parsed.destination.response.signal);
    try t.expect(inbox.parse(raw ++ ".stop.extra") == null);
    try t.expect(inbox.parse(raw ++ "_") == null);
    try t.expect(inbox.parse("x" ++ raw) == null);
    try t.expect(inbox.parse(prefix ++ ".gw." ++ session ++ "." ++ route ++ ".p.*") == null);
    try t.expect(Subject.private(prefix, prefix ++ ".in." ++ session ++ "." ++ route) != null);
    try t.expect(Subject.private(prefix, prefix ++ ".in." ++ session ++ ".>") == null);
    try t.expect(Subject.private(prefix, "office.deviant.in." ++ session ++ "." ++ route) == null);
    try t.expect(Subject.private(prefix, raw) == null);
}
