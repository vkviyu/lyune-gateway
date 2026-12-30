//! RFC 6455 帧边界、掩码、分片重组与控制帧。HTTP 握手见 upgrade.zig。
const std = @import("std");

pub const max_server_header_size = @import("../protocol/mod.zig").wss.max_server_header_size;
pub const max_client_header_size = max_server_header_size + 4; // mask key

pub const Opcode = enum(u4) {
    continuation = 0x0,
    binary = 0x2,
    close = 0x8,
    ping = 0x9,
    pong = 0xA,
};

pub const Frame = struct {
    opcode: Opcode,
    fin: bool,
    payload: []u8,
};

pub const ParsedFrame = struct {
    frame: Frame,
    consumed: usize,
};

pub const FrameError = error{
    NeedMore,
    ReservedBitsSet,
    UnsupportedOpcode,
    ClientFrameNotMasked,
    NonCanonicalLength,
    PayloadTooLarge,
    FragmentedControlFrame,
    InvalidControlPayload,
};

/// 从 TCP 累积缓冲的开头解出一个客户端 frame，并就地解除 masking。
pub fn parseClientFrame(input: []u8, max_payload: usize) FrameError!ParsedFrame {
    if (input.len < 2) return error.NeedMore;
    const first = input[0];
    const second = input[1];
    const fin = first & 0x80 != 0;
    if (first & 0x70 != 0) return error.ReservedBitsSet;
    const opcode: Opcode = switch (first & 0x0F) {
        0x0 => .continuation,
        0x2 => .binary,
        0x8 => .close,
        0x9 => .ping,
        0xA => .pong,
        else => return error.UnsupportedOpcode,
    };
    if (second & 0x80 == 0) return error.ClientFrameNotMasked;

    var offset: usize = 2;
    var payload_len: u64 = second & 0x7F;
    if (payload_len == 126) {
        if (input.len < offset + 2) return error.NeedMore;
        payload_len = std.mem.readInt(u16, input[offset..][0..2], .big);
        offset += 2;
        if (payload_len < 126) return error.NonCanonicalLength;
    } else if (payload_len == 127) {
        if (input.len < offset + 8) return error.NeedMore;
        payload_len = std.mem.readInt(u64, input[offset..][0..8], .big);
        offset += 8;
        if (payload_len <= std.math.maxInt(u16) or payload_len >> 63 != 0) return error.NonCanonicalLength;
    }
    if (payload_len > max_payload or payload_len > std.math.maxInt(usize)) return error.PayloadTooLarge;
    if (@intFromEnum(opcode) >= 0x8) {
        if (!fin) return error.FragmentedControlFrame;
        if (payload_len > 125 or (opcode == .close and payload_len == 1)) return error.InvalidControlPayload;
    }
    if (input.len < offset + 4) return error.NeedMore;
    const mask = input[offset..][0..4].*;
    offset += 4;
    const len: usize = @intCast(payload_len);
    if (input.len < offset + len) return error.NeedMore;
    const payload = input[offset .. offset + len];
    for (payload, 0..) |*byte, index| byte.* ^= mask[index & 3];
    return .{ .frame = .{ .opcode = opcode, .fin = fin, .payload = payload }, .consumed = offset + len };
}

/// 服务端 frame 不使用 masking。返回写入 `out` 的头部切片，payload 由调用者随后发送。
pub fn encodeServerHeader(out: *[max_server_header_size]u8, opcode: Opcode, fin: bool, payload_len: usize) ![]const u8 {
    if (@intFromEnum(opcode) >= 0x8 and (!fin or payload_len > 125)) return error.InvalidControlPayload;
    out[0] = (if (fin) @as(u8, 0x80) else 0) | @intFromEnum(opcode);
    if (payload_len <= 125) {
        out[1] = @intCast(payload_len);
        return out[0..2];
    }
    if (payload_len <= std.math.maxInt(u16)) {
        out[1] = 126;
        std.mem.writeInt(u16, out[2..4], @intCast(payload_len), .big);
        return out[0..4];
    }
    out[1] = 127;
    std.mem.writeInt(u64, out[2..10], payload_len, .big);
    return out[0..10];
}

pub const Message = union(enum) {
    binary: []const u8,
    close: []const u8,
    ping: []const u8,
    pong: []const u8,
    incomplete,
};

pub const MessageError = error{
    UnexpectedContinuation,
    InterleavedDataMessage,
    MessageTooLarge,
};

/// 在控制帧可插入任意分片之间的前提下，重组一条 binary message。
pub const MessageAssembler = struct {
    scratch: []u8,
    len: usize = 0,
    fragmented: bool = false,

    pub fn init(scratch: []u8) MessageAssembler {
        return .{ .scratch = scratch };
    }

    pub fn accept(self: *MessageAssembler, frame: Frame) MessageError!Message {
        switch (frame.opcode) {
            .binary => {
                if (self.fragmented) return error.InterleavedDataMessage;
                if (frame.fin) return .{ .binary = frame.payload };
                self.fragmented = true;
                self.len = 0;
                try self.append(frame.payload);
                return .incomplete;
            },
            .continuation => {
                if (!self.fragmented) return error.UnexpectedContinuation;
                try self.append(frame.payload);
                if (!frame.fin) return .incomplete;
                self.fragmented = false;
                const message = self.scratch[0..self.len];
                self.len = 0;
                return .{ .binary = message };
            },
            .close => return .{ .close = frame.payload },
            .ping => return .{ .ping = frame.payload },
            .pong => return .{ .pong = frame.payload },
        }
    }

    fn append(self: *MessageAssembler, bytes: []const u8) MessageError!void {
        if (bytes.len > self.scratch.len - self.len) return error.MessageTooLarge;
        @memcpy(self.scratch[self.len..][0..bytes.len], bytes);
        self.len += bytes.len;
    }
};

pub fn validClosePayload(payload: []const u8) bool {
    if (payload.len == 0) return true;
    if (payload.len == 1) return false;
    const code = std.mem.readInt(u16, payload[0..2], .big);
    if (code < 1000 or code >= 5000 or code == 1004 or code == 1005 or code == 1006 or code == 1015) return false;
    if (code >= 1016 and code <= 2999) return false;
    return std.unicode.utf8ValidateSlice(payload[2..]);
}

test "client frame parser unmasks binary payload and rejects unmasked input" {
    var frame_bytes = [_]u8{ 0x82, 0x84, 0x37, 0xfa, 0x21, 0x3d, 0x63, 0x9f, 0x52, 0x49 };
    const parsed = try parseClientFrame(&frame_bytes, 64);
    try std.testing.expectEqual(Opcode.binary, parsed.frame.opcode);
    try std.testing.expectEqualStrings("Test", parsed.frame.payload);
    try std.testing.expectEqual(frame_bytes.len, parsed.consumed);

    var unmasked = [_]u8{ 0x82, 0x00 };
    try std.testing.expectError(error.ClientFrameNotMasked, parseClientFrame(&unmasked, 64));
}

test "message assembler permits control frames between binary fragments" {
    var scratch: [32]u8 = undefined;
    var assembler = MessageAssembler.init(&scratch);
    try std.testing.expectEqual(Message.incomplete, try assembler.accept(.{ .opcode = .binary, .fin = false, .payload = @constCast("hel") }));
    const ping = try assembler.accept(.{ .opcode = .ping, .fin = true, .payload = @constCast("?") });
    try std.testing.expectEqualStrings("?", ping.ping);
    const complete = try assembler.accept(.{ .opcode = .continuation, .fin = true, .payload = @constCast("lo") });
    try std.testing.expectEqualStrings("hello", complete.binary);
}

test "server frame headers are unmasked and use canonical lengths" {
    var header: [max_server_header_size]u8 = undefined;
    const small = try encodeServerHeader(&header, .binary, true, 12);
    try std.testing.expectEqualSlices(u8, &.{ 0x82, 12 }, small);
    const medium = try encodeServerHeader(&header, .binary, true, 126);
    try std.testing.expectEqualSlices(u8, &.{ 0x82, 126, 0, 126 }, medium);
}
test "WebSocket close payload validation rejects reserved codes and invalid UTF-8" {
    var normal: [2]u8 = undefined;
    std.mem.writeInt(u16, &normal, 1000, .big);
    try std.testing.expect(validClosePayload(&normal));
    var reserved: [2]u8 = undefined;
    std.mem.writeInt(u16, &reserved, 1006, .big);
    try std.testing.expect(!validClosePayload(&reserved));
    try std.testing.expect(!validClosePayload(&.{0}));
    try std.testing.expect(!validClosePayload(&.{ 0x03, 0xE8, 0xFF }));
}
