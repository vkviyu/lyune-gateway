//! SWIM 的纯状态机只写 outbox，Runner 在协议线程中使用非阻塞 UDP 收发。
//! 仿真网络直接搬运 outbox，不依赖 socket。

const std = @import("std");
const foundation = @import("../../foundation/mod.zig");
const net = foundation.net;
const socket = @import("../../io/mod.zig").socket;

/// 尽力而为 gossip 发送接口对系统错误的稳定归并。
pub const SendError = error{
    /// 发送缓冲区暂时写不进去。gossip 帧允许直接丢弃（协议自会重试）。
    WouldBlock,
    /// 其余系统级发送失败的归并。gossip 是尽力而为语义，调用方计数后继续即可。
    SendFailed,
};

/// 基于非阻塞 UDP socket 的生产实现。
/// 收发共用一个 socket：本地端口即对外通告端口，对端回包自然回到这里。
pub const UdpTransport = struct {
    fd: std.posix.socket_t,

    /// 创建、配置并绑定非阻塞 CLOEXEC UDP socket；支持端口 0。
    pub fn init(bind_address: net.Address) !UdpTransport {
        return .{ .fd = try socket.bind(bind_address, .udp) };
    }

    /// 关闭 UDP socket；调用后实例不可再使用。
    pub fn deinit(self: *UdpTransport) void {
        _ = std.c.close(self.fd);
        self.* = undefined;
    }

    /// 实际绑定的本地地址（端口配 0 时由内核分配，测试与诊断需要读回）。
    pub fn localAddress(self: *const UdpTransport) !net.Address {
        return socket.localAddress(self.fd);
    }

    /// 非阻塞发送一帧。任何失败都归并为 SendError（gossip 尽力而为，调用方计数即可）。
    pub fn send(self: *UdpTransport, to: net.Address, payload: []const u8) SendError!void {
        const storage = net.toSockAddrStorage(to);
        const rc = std.c.sendto(self.fd, payload.ptr, payload.len, 0, @ptrCast(&storage), net.sockAddrLen(to));
        if (rc == -1) {
            return switch (std.posix.errno(rc)) {
                .AGAIN => error.WouldBlock,
                else => error.SendFailed,
            };
        }
    }

    /// 非阻塞收一帧；无数据返回 null。buf 建议不小于 codec.max_message_size。
    pub fn recv(self: *UdpTransport, buf: []u8) !?struct { len: usize, from: net.Address } {
        var storage: std.posix.sockaddr.storage = undefined;
        var addr_len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.storage);
        const rc = std.c.recvfrom(self.fd, buf.ptr, buf.len, 0, @ptrCast(&storage), &addr_len);
        if (rc == -1) {
            return switch (std.posix.errno(rc)) {
                .AGAIN => null,
                else => error.RecvFailed,
            };
        }
        return .{ .len = @intCast(rc), .from = try net.fromSockAddrStorage(&storage) };
    }
};

test "udp transport loopback roundtrip" {
    var a = try UdpTransport.init(net.initIp4(.{ 127, 0, 0, 1 }, 0));
    defer a.deinit();
    var b = try UdpTransport.init(net.initIp4(.{ 127, 0, 0, 1 }, 0));
    defer b.deinit();

    const b_addr = try b.localAddress();
    try a.send(b_addr, "swim-frame");

    // 非阻塞收包：本机环回通常立刻可读，保守起见带上限重试。
    var buf: [64]u8 = undefined;
    var received: ?[]const u8 = null;
    for (0..100) |_| {
        if (try b.recv(&buf)) |result| {
            received = buf[0..result.len];
            break;
        }
        try std.Io.sleep(
            std.Io.Threaded.global_single_threaded.io(),
            std.Io.Duration.fromMilliseconds(1),
            .awake,
        );
    }
    try std.testing.expectEqualStrings("swim-frame", received.?);
}
