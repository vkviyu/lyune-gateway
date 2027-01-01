//! POSIX socket 的创建、绑定和地址查询。调用方接管成功返回的 fd。
const std = @import("std");
const builtin = @import("builtin");
const net = @import("../foundation/mod.zig").net;

const Socket = std.posix.socket_t;
const nonblocking: c_int = @bitCast(std.posix.O{ .NONBLOCK = true });

/// 独立 UDP 端点独占端口，多个 Worker 的监听器显式复用端口。
pub const Mode = enum { udp, shared_udp, shared_tcp };

/// 返回非阻塞、close-on-exec 的套接字。TCP 的 listen 由接管它的 Worker 执行。
pub fn bind(address: net.Address, mode: Mode) !Socket {
    const family: c_uint = switch (address) {
        .ip4 => std.posix.AF.INET,
        .ip6 => std.posix.AF.INET6,
    };
    const kind: c_uint = if (mode == .shared_tcp) std.posix.SOCK.STREAM else std.posix.SOCK.DGRAM;
    const flags = if (builtin.os.tag.isDarwin()) 0 else std.posix.SOCK.NONBLOCK | std.posix.SOCK.CLOEXEC;
    const fd = std.c.socket(family, kind | flags, 0);
    if (fd < 0) return error.SocketCreateFailed;
    errdefer _ = std.c.close(fd);

    // Darwin 的 socket 不接受 Linux 的原子创建标志。
    if (builtin.os.tag.isDarwin()) {
        if (std.c.fcntl(fd, std.posix.F.SETFD, @as(c_int, std.posix.FD_CLOEXEC)) < 0) return error.SetCloseOnExecFailed;
        const status = std.c.fcntl(fd, std.posix.F.GETFL);
        if (status < 0) return error.GetSocketFlagsFailed;
        if (std.c.fcntl(fd, std.posix.F.SETFL, status | nonblocking) < 0) return error.SetNonblockingFailed;
    }

    const enabled: c_int = 1;
    if (mode == .shared_tcp) try std.posix.setsockopt(fd, std.posix.SOL.SOCKET, std.posix.SO.REUSEADDR, std.mem.asBytes(&enabled));
    if (mode != .udp) try std.posix.setsockopt(fd, std.posix.SOL.SOCKET, std.posix.SO.REUSEPORT, std.mem.asBytes(&enabled));
    var storage = net.toSockAddrStorage(address);
    if (std.c.bind(fd, @ptrCast(&storage), net.sockAddrLen(address)) != 0) return error.BindFailed;
    return fd;
}

pub fn localAddress(fd: Socket) !net.Address {
    var storage: std.posix.sockaddr.storage = undefined;
    var len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.storage);
    if (std.c.getsockname(fd, @ptrCast(&storage), &len) != 0) return error.GetSockNameFailed;
    return net.fromSockAddrStorage(&storage);
}

test "all bound sockets are nonblocking and close-on-exec" {
    const address = net.initIp4(.{ 127, 0, 0, 1 }, 0);
    for (std.enums.values(Mode)) |mode| {
        const fd = try bind(address, mode);
        defer _ = std.c.close(fd);
        const status = std.c.fcntl(fd, std.posix.F.GETFL);
        const fd_flags = std.c.fcntl(fd, std.posix.F.GETFD);
        try std.testing.expect(status >= 0 and status & nonblocking != 0);
        try std.testing.expect(fd_flags >= 0 and fd_flags & std.posix.FD_CLOEXEC != 0);
        try std.testing.expect(net.addressPort(try localAddress(fd)) != 0);
    }
}
