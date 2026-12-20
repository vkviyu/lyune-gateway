//! WSS 接入端。拥有监听 socket、共享 TLS 配置和活动连接链表。
//! 单连接只借用 Context。驱动回调结束后由监听器统一摘链、释放。
const std = @import("std");
const xev = @import("xev");

const foundation = @import("../foundation/mod.zig");
const client_session = @import("../session/mod.zig");
const Handler = client_session.Handler;
const tls = @import("tls.zig");

const connection_mod = @import("connection.zig");
const Connection = connection_mod.Connection;
const adapter = @import("transport.zig");
pub const Config = connection_mod.Config;

pub const Listener = struct {
    context: connection_mod.Context,
    tcp: xev.TCP,
    supplied_socket: bool,
    listener_fd_open: bool = true,
    accepting: bool = false,
    accept_completion: xev.Completion = undefined,
    connections: ?*Connection = null,
    connection_count: usize = 0,

    /// 成功时接管预绑定的 socket。若 TLS 初始化失败，仍由调用方关闭它。
    pub fn init(
        allocator: std.mem.Allocator,
        loop: *xev.Loop,
        config: Config,
        handler: Handler,
        socket_fd: ?std.posix.socket_t,
    ) !Listener {
        var tls_context = try tls.Context.init(config.cert_file, config.key_file);
        errdefer tls_context.deinit();

        const address = foundation.net.initIp4(config.bind_address, config.bind_port);
        const tcp = if (socket_fd) |fd| xev.TCP.initFd(fd) else try xev.TCP.init(address);

        return .{
            .context = .{
                .allocator = allocator,
                .loop = loop,
                .config = config,
                .handler = handler,
                .tls_context = tls_context,
                .transport_vtable = &adapter.vtable,
            },
            .tcp = tcp,
            .supplied_socket = socket_fd != null,
        };
    }

    /// 暴露给 Worker 的非拥有生命周期端口；具体 Listener 仍由 app 装配层持有。
    pub fn asAcceptor(self: *Listener) client_session.Acceptor {
        return .{ .ptr = self, .vtable = &acceptor_vtable };
    }

    const acceptor_vtable: client_session.Acceptor.VTable = .{
        .start = startFromAcceptor,
        .stop_accepting = stopFromAcceptor,
        .poll = pollFromAcceptor,
    };

    fn fromAcceptor(ptr: *anyopaque) *Listener {
        return @ptrCast(@alignCast(ptr));
    }

    fn startFromAcceptor(ptr: *anyopaque) anyerror!void {
        try fromAcceptor(ptr).start();
    }

    fn stopFromAcceptor(ptr: *anyopaque) void {
        fromAcceptor(ptr).stopAccepting();
    }

    fn pollFromAcceptor(ptr: *anyopaque, now_us: u64) void {
        fromAcceptor(ptr).poll(now_us);
    }

    /// 绑定并开始循环 accept。调用后 Listener 地址必须保持稳定。
    pub fn start(self: *Listener) !void {
        if (self.accepting) return;
        const address = foundation.net.initIp4(self.context.config.bind_address, self.context.config.bind_port);
        if (!self.supplied_socket) try self.tcp.bind(address);
        try self.tcp.listen(256);
        self.accepting = true;
        self.tcp.accept(self.context.loop, &self.accept_completion, Listener, self, acceptCallback);
        std.log.info("[WSS] listener started on {}.{}.{}.{}:{}", .{
            self.context.config.bind_address[0],
            self.context.config.bind_address[1],
            self.context.config.bind_address[2],
            self.context.config.bind_address[3],
            self.context.config.bind_port,
        });
    }

    /// 停止接新 TCP，不影响已经完成 Upgrade 的存量会话。
    pub fn stopAccepting(self: *Listener) void {
        self.accepting = false;
        if (self.listener_fd_open) {
            _ = std.c.close(self.tcp.fd);
            self.listener_fd_open = false;
        }
    }

    /// 由 Worker 的既有周期泵调用，避免为 WSS 再引入一套定时器。
    pub fn poll(self: *Listener, now_us: u64) void {
        var current = self.connections;
        while (current) |connection| {
            current = connection.next;

            if (connection.poll(now_us)) {
                self.remove(connection);
                connection.finishClose();
            }
        }
    }

    /// 只可在所属事件循环已经停止之后调用。未决 completion 此后不会再回调，因此
    /// 可以同步关闭并回收；每条已注册会话仍先通知 Worker，使 SessionHandle 正常失效。
    pub fn deinitAfterLoopStopped(self: *Listener) void {
        self.stopAccepting();

        while (self.connections) |connection| {
            self.remove(connection);
            connection.destroyAfterLoopStopped();
        }
        self.context.tls_context.deinit();
        self.* = undefined;
    }

    fn acceptCallback(
        userdata: ?*Listener,
        loop: *xev.Loop,
        completion: *xev.Completion,
        result: xev.AcceptError!xev.TCP,
    ) xev.CallbackAction {
        const self = userdata orelse return .disarm;
        const client = result catch |err| {
            if (self.accepting) std.log.warn("[WSS] accept failed: {s}", .{@errorName(err)});
            return foundation.readiness.repeat(loop, completion, self.accepting);
        };

        if (!self.accepting or self.connection_count >= self.context.config.max_connections) {
            _ = std.c.close(client.fd);
            return foundation.readiness.repeat(loop, completion, self.accepting);
        }

        const connection = Connection.create(&self.context, client) catch |err| {
            std.log.warn("[WSS] cannot initialize accepted connection: {s}", .{@errorName(err)});
            _ = std.c.close(client.fd);
            return foundation.readiness.repeat(loop, completion, self.accepting);
        };
        self.insert(connection);
        connection.startRead();
        return foundation.readiness.repeat(loop, completion, self.accepting);
    }

    fn insert(self: *Listener, connection: *Connection) void {
        connection.next = self.connections;
        if (self.connections) |head| head.prev = connection;
        self.connections = connection;
        self.connection_count += 1;
    }

    fn remove(self: *Listener, connection: *Connection) void {
        if (connection.prev) |prev| {
            prev.next = connection.next;
        } else {
            self.connections = connection.next;
        }
        if (connection.next) |next| next.prev = connection.prev;
        self.connection_count -= 1;
        connection.prev = null;
        connection.next = null;
    }
};
