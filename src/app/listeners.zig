//! 多 Worker 监听端口的预绑定与所有权交接。每行属于一个 Worker，
//! 每列属于一个端口，按 worker_id 顺序绑定以保持 CID 与内核 socket 下标一致。
const std = @import("std");
const net = @import("../foundation/mod.zig").net;
const io = @import("../io/mod.zig");
const socket = io.socket;
const Socket = std.posix.socket_t;

pub const Addresses = struct {
    client: net.Address,
    peer: ?net.Address = null,
    wss: ?net.Address = null,
};

pub const Set = struct {
    client: ?Socket = null,
    peer: ?Socket = null,
    wss: ?Socket = null,

    /// 启动闸门放行后，每个 Worker 只取自己的一行。主线程在 join 后回收剩余行。
    pub fn take(self: *Set) Set {
        const sockets = self.*;
        self.* = .{};
        return sockets;
    }

    fn close(self: Set) void {
        if (self.client) |fd| _ = std.c.close(fd);
        if (self.peer) |fd| _ = std.c.close(fd);
        if (self.wss) |fd| _ = std.c.close(fd);
    }
};

pub const Groups = struct {
    allocator: std.mem.Allocator,
    workers: []Set,

    pub fn init(allocator: std.mem.Allocator, count: u16, addresses: Addresses) !Groups {
        if (count == 0 or count > 256) return error.InvalidThreadCount;
        const groups: Groups = .{ .allocator = allocator, .workers = try allocator.alloc(Set, count) };
        @memset(groups.workers, .{});
        errdefer groups.deinit();

        var ports = addresses;
        for (groups.workers) |*worker| {
            worker.client = try bindShared(&ports.client, .shared_udp);
            if (ports.peer) |*peer| worker.peer = try bindShared(peer, .shared_udp);
            if (ports.wss) |*wss| worker.wss = try bindShared(wss, .shared_tcp);
        }

        // 两个 UDP 端口分别挂载 CID 分类器。TCP 建连后始终由接受它的 Worker 处理。
        const first = groups.workers[0];
        try io.reuseport.attach(first.client.?, count);
        if (first.peer) |fd| try io.reuseport.attach(fd, count);
        return groups;
    }

    pub fn deinit(self: Groups) void {
        for (self.workers) |worker| worker.close();
        self.allocator.free(self.workers);
    }
};

/// 临时端口只由第一个 Worker 分配，后续 Worker 复用同一个实际端口。
fn bindShared(address: *net.Address, mode: socket.Mode) !Socket {
    const fd = try socket.bind(address.*, mode);
    errdefer _ = std.c.close(fd);
    if (net.addressPort(address.*) == 0) address.* = try socket.localAddress(fd);
    return fd;
}

const loopback = net.initIp4(.{ 127, 0, 0, 1 }, 0);

test "workers share ports but own separate descriptors after the start gate opens" {
    const groups = try Groups.init(std.testing.allocator, 2, .{ .client = loopback, .peer = loopback, .wss = loopback });
    const first = groups.workers[0].take();
    defer first.close();
    const second = groups.workers[1].take();
    defer second.close();
    groups.deinit();

    inline for (.{ "client", "peer", "wss" }) |name| {
        const a = @field(first, name).?;
        const b = @field(second, name).?;
        try std.testing.expect(a != b);
        try std.testing.expectEqualDeep(try socket.localAddress(a), try socket.localAddress(b));
    }
    try std.testing.expect(net.addressPort(try socket.localAddress(first.client.?)) != net.addressPort(try socket.localAddress(first.peer.?)));
}

test "a peer bind failure rolls back the partially bound client group" {
    const occupied = try socket.bind(loopback, .udp);
    defer _ = std.c.close(occupied);
    const peer = try socket.localAddress(occupied);
    const client = available: {
        const candidate = try socket.bind(loopback, .udp);
        defer _ = std.c.close(candidate);
        break :available try socket.localAddress(candidate);
    };

    try std.testing.expectError(error.BindFailed, Groups.init(std.testing.allocator, 2, .{ .client = client, .peer = peer }));
    const rebound = try socket.bind(client, .udp);
    defer _ = std.c.close(rebound);
}

test "aborting startup before handing off sockets releases the whole group" {
    const address = bound: {
        const groups = try Groups.init(std.testing.allocator, 2, .{ .client = loopback });
        defer groups.deinit();
        for (groups.workers) |worker| {
            try std.testing.expect(worker.peer == null and worker.wss == null);
        }
        break :bound try socket.localAddress(groups.workers[0].client.?);
    };
    const rebound = try socket.bind(address, .udp);
    defer _ = std.c.close(rebound);
}
