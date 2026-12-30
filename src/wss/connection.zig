//! 一条 TCP 连接的 TLS 驱动、WebSocket 消息解析和关闭顺序。
//! 只有已完成 Upgrade 的连接才向 Worker 注册，所有字节都在所属事件循环处理。
const std = @import("std");
const xev = @import("xev");

const client_session = @import("../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const TransportSession = client_session.TransportSession;
const Handler = client_session.Handler;
const envelope = @import("envelope.zig");
const output_queue = @import("output_queue.zig");
const tls = @import("tls.zig");
const websocket = @import("websocket.zig");
const upgrade = @import("upgrade.zig");
const Streams = @import("streams.zig").Streams;

const encrypted_buffer_size: usize = 16 * 1024;
const max_client_frame_size = envelope.max_record_size + websocket.max_client_header_size;
const plain_buffer_size = @max(upgrade.max_http_head_size, max_client_frame_size);
const close_protocol_error: u16 = 1002;

pub const Config = struct {
    bind_address: [4]u8,
    bind_port: u16,
    cert_file: [:0]const u8,
    key_file: [:0]const u8,
    allowed_origins: []const []const u8,
    allow_missing_origin: bool,
    max_connections: usize,
    max_queued_bytes: usize,
    max_queued_records: usize,
    tls_bio_capacity: usize,
    handshake_timeout_ms: u64,
};

/// 各连接借用同一个上下文。适配表由监听器注入，避免 I/O 层反向引用 adapter。
pub const Context = struct {
    allocator: std.mem.Allocator,
    loop: *xev.Loop,
    config: Config,
    handler: Handler,
    tls_context: tls.Context,
    transport_vtable: *const TransportSession.VTable,
};

pub const Connection = struct {
    context: *Context,
    tcp: xev.TCP,
    tls_connection: tls.Connection,
    output: output_queue.Queue,
    encrypted_in: []u8,
    encrypted_in_len: usize = 0,
    encrypted_in_offset: usize = 0,
    encrypted_out: []u8,
    encrypted_out_len: usize = 0,
    encrypted_out_offset: usize = 0,
    plain: []u8,
    plain_len: usize = 0,
    message_scratch: []u8,
    assembler: websocket.MessageAssembler,
    state: State = .tls_handshake,
    session: ?SessionHandle = null,

    streams: Streams = .{},
    handshake_deadline_us: u64,
    close_after_flush: bool = false,
    /// Worker 在处理入站 record 时可能同步写响应。此时只入队，由外层 driver 继续泵；
    /// 若递归进入 `drive`，尚未 consume 的同一 WebSocket frame 会被重复分派。
    driving: bool = false,
    read_active: bool = false,
    write_active: bool = false,
    socket_closed: bool = false,
    read_completion: xev.Completion = undefined,
    write_completion: xev.Completion = undefined,
    prev: ?*Connection = null,
    next: ?*Connection = null,

    const State = enum { tls_handshake, http_upgrade, open, closing };

    pub fn create(context: *Context, tcp: xev.TCP) !*Connection {
        const allocator = context.allocator;
        const self = try allocator.create(Connection);
        errdefer allocator.destroy(self);

        var tls_connection = try tls.Connection.init(&context.tls_context, context.config.tls_bio_capacity);
        errdefer tls_connection.deinit();
        var output = try output_queue.Queue.init(
            allocator,
            context.config.max_queued_bytes,
            context.config.max_queued_records,
        );
        errdefer output.deinit();

        const encrypted_in = try allocator.alloc(u8, encrypted_buffer_size);
        errdefer allocator.free(encrypted_in);
        const encrypted_out = try allocator.alloc(u8, encrypted_buffer_size);
        errdefer allocator.free(encrypted_out);
        const plain = try allocator.alloc(u8, plain_buffer_size);
        errdefer allocator.free(plain);
        const message_scratch = try allocator.alloc(u8, envelope.max_record_size);
        errdefer allocator.free(message_scratch);

        self.* = .{
            .context = context,
            .tcp = tcp,
            .tls_connection = tls_connection,
            .output = output,
            .encrypted_in = encrypted_in,
            .encrypted_out = encrypted_out,
            .plain = plain,
            .message_scratch = message_scratch,
            .assembler = websocket.MessageAssembler.init(message_scratch),
            .handshake_deadline_us = context.handler.nowUs() +|
                context.config.handshake_timeout_ms *| std.time.us_per_ms,
        };
        return self;
    }

    /// true 表示没有未决回调，可以从拥有者的活动链表中摘下。
    pub fn poll(self: *Connection, now_us: u64) bool {
        if ((self.state == .tls_handshake or self.state == .http_upgrade) and now_us >= self.handshake_deadline_us) {
            std.log.warn("[WSS] TLS/Upgrade handshake timed out", .{});
            self.beginImmediateClose();
        }
        return self.readyToDestroy();
    }

    pub fn canSend(self: *const Connection) bool {
        return self.state == .open and !self.close_after_flush;
    }

    pub fn startRead(self: *Connection) void {
        if (self.read_active or self.state == .closing or self.close_after_flush) return;
        self.read_active = true;
        self.tcp.read(
            self.context.loop,
            &self.read_completion,
            .{ .slice = self.encrypted_in },
            Connection,
            self,
            readCallback,
        );
    }

    fn readCallback(
        userdata: ?*Connection,
        loop: *xev.Loop,
        completion: *xev.Completion,
        tcp: xev.TCP,
        buffer: xev.ReadBuffer,
        result: xev.ReadError!usize,
    ) xev.CallbackAction {
        _ = loop;
        _ = completion;
        _ = tcp;
        _ = buffer;
        const self = userdata orelse return .disarm;
        self.read_active = false;
        const count = result catch {
            self.beginImmediateClose();
            return .disarm;
        };
        if (count == 0 or self.state == .closing) {
            self.beginImmediateClose();
            return .disarm;
        }

        self.encrypted_in_len = count;
        self.encrypted_in_offset = 0;
        self.drive() catch |err| {
            std.log.warn("[WSS] connection failed: {s}", .{@errorName(err)});
            self.beginImmediateClose();
        };
        if (self.state != .closing) self.startRead();
        return .disarm;
    }

    /// 推进 BIO、TLS、HTTP/WS 明文和发送队列，直到当前输入耗尽或 OpenSSL 需要 I/O。
    pub fn drive(self: *Connection) !void {
        if (self.driving) return;
        self.driving = true;
        defer self.driving = false;

        for (0..128) |_| {
            if (self.state == .closing) return;
            var progressed = self.provideInput();
            if (self.state == .tls_handshake and try self.tls_connection.handshake()) {
                self.state = .http_upgrade;
                progressed = true;
            }

            if (self.state != .tls_handshake and !self.close_after_flush) {
                if (try self.readPlain()) progressed = true;
                if (self.state == .closing) return;
            }
            if (try self.writePlain()) progressed = true;
            if (self.state == .closing) return;
            if (try self.flushEncrypted()) progressed = true;

            // flushEncrypted 已经检查过 BIO。最后一条 TLS record 也已写完才能关闭。
            if (self.close_after_flush and self.output.queuedBytes() == 0 and !self.write_active)
                return self.beginImmediateClose();
            if (progressed) continue;

            if (self.encrypted_in_offset != self.encrypted_in_len) return error.TlsBioCapacityExhausted;
            self.encrypted_in_len = 0;
            self.encrypted_in_offset = 0;
            return;
        }
        return error.TlsProgressLoopExceeded;
    }

    fn provideInput(self: *Connection) bool {
        if (self.encrypted_in_offset == self.encrypted_in_len) return false;
        const pending = self.encrypted_in[self.encrypted_in_offset..self.encrypted_in_len];
        const count = self.tls_connection.provideEncrypted(pending);
        self.encrypted_in_offset += count;
        return count != 0;
    }

    fn readPlain(self: *Connection) !bool {
        if (self.plain_len == self.plain.len) return error.PlainInputTooLarge;
        switch (try self.tls_connection.readPlain(self.plain[self.plain_len..])) {
            .bytes => |count| {
                self.plain_len += count;
                try self.processPlain();
                return count != 0;
            },
            .would_block => return false,
            .closed => {
                self.beginImmediateClose();
                return false;
            },
        }
    }

    fn writePlain(self: *Connection) !bool {
        const part = self.output.peek() orelse return false;
        switch (try self.tls_connection.writePlain(part)) {
            .bytes => |count| {
                self.output.consume(count);
                return count != 0;
            },
            .would_block => return false,
            .closed => {
                self.beginImmediateClose();
                return false;
            },
        }
    }

    fn flushEncrypted(self: *Connection) !bool {
        if (self.write_active) return false;
        const count = try self.tls_connection.takeEncrypted(self.encrypted_out);
        if (count == 0) return false;
        self.encrypted_out_len = count;
        self.encrypted_out_offset = 0;
        self.startWrite();
        return true;
    }

    fn processPlain(self: *Connection) !void {
        // 同一批明文可能包含多条记录。只在退出时搬移一次不完整的尾部。
        var consumed: usize = 0;
        defer if (consumed != 0) self.consumePlain(consumed);
        while (consumed < self.plain_len and !self.close_after_flush) {
            const input = self.plain[consumed..self.plain_len];
            switch (self.state) {
                .http_upgrade => {
                    const request = upgrade.parseUpgrade(input) catch |err| {
                        if (err == error.NeedMore) return;
                        return err;
                    };
                    try self.acceptSession(request);
                    consumed += request.consumed;
                },
                .open => {
                    const parsed = websocket.parseClientFrame(input, envelope.max_record_size) catch |err| {
                        if (err == error.NeedMore) return;
                        return self.protocolClose(close_protocol_error);
                    };
                    const message = self.assembler.accept(parsed.frame) catch return self.protocolClose(close_protocol_error);
                    try self.handleMessage(message);
                    consumed += parsed.consumed;
                },
                .tls_handshake => unreachable,
                .closing => return,
            }
        }
    }

    fn acceptSession(self: *Connection, request: upgrade.UpgradeRequest) !void {
        const policy = upgrade.OriginPolicy{
            .allowed = self.context.config.allowed_origins,
            .allow_missing = self.context.config.allow_missing_origin,
        };
        if (!policy.allows(request.origin)) return error.OriginRejected;
        const server_name = self.tls_connection.serverName();
        if (!upgrade.hostMatchesServerName(request.host, server_name)) return error.HostSniMismatch;

        var response: [256]u8 = undefined;
        const bytes = try upgrade.buildUpgradeResponse(&response, request.key);
        try self.output.enqueueRaw(bytes);

        const handle = self.context.handler.accept(
            TransportSession.init(.wss, self, self.context.transport_vtable, null),
            server_name,
        ) catch return error.SessionRejected;
        self.session = handle;
        self.state = .open;
    }

    fn handleMessage(self: *Connection, message: websocket.Message) !void {
        const handle = self.session orelse return error.SessionMissing;
        switch (message) {
            .incomplete, .pong => {},
            .ping => |payload| {
                self.output.enqueueControl(.pong, payload) catch {
                    self.beginImmediateClose();
                    return;
                };
            },
            .close => |payload| {
                if (!websocket.validClosePayload(payload)) {
                    self.protocolClose(close_protocol_error);
                    return;
                }
                self.output.enqueueControl(.close, payload) catch {
                    self.beginImmediateClose();
                    return;
                };
                self.close_after_flush = true;
            },
            .binary => |bytes| {
                const record = envelope.decode(bytes) catch {
                    self.protocolClose(close_protocol_error);
                    return;
                };

                if (!self.streams.accepts(record)) {
                    self.protocolClose(close_protocol_error);
                    return;
                }
                switch (record.record_type) {
                    .stream => self.context.handler.streamData(handle, record.stream_id, record.payload, record.fin),
                    .reset => self.context.handler.control(handle, record.stream_id, .reset),
                    .stop => self.context.handler.control(handle, record.stream_id, .stop),
                    .ephemeral => self.context.handler.ephemeral(handle, record.payload),
                }
            },
        }
    }

    fn consumePlain(self: *Connection, count: usize) void {
        std.debug.assert(count <= self.plain_len);
        const remaining = self.plain_len - count;
        std.mem.copyForwards(u8, self.plain[0..remaining], self.plain[count..self.plain_len]);
        self.plain_len = remaining;
    }

    fn startWrite(self: *Connection) void {
        std.debug.assert(!self.write_active);
        std.debug.assert(self.encrypted_out_offset < self.encrypted_out_len);
        self.write_active = true;
        self.tcp.write(
            self.context.loop,
            &self.write_completion,
            .{ .slice = self.encrypted_out[self.encrypted_out_offset..self.encrypted_out_len] },
            Connection,
            self,
            writeCallback,
        );
    }

    fn writeCallback(
        userdata: ?*Connection,
        loop: *xev.Loop,
        completion: *xev.Completion,
        tcp: xev.TCP,
        buffer: xev.WriteBuffer,
        result: xev.WriteError!usize,
    ) xev.CallbackAction {
        _ = loop;
        _ = completion;
        _ = tcp;
        _ = buffer;
        const self = userdata orelse return .disarm;
        self.write_active = false;
        const count = result catch {
            self.beginImmediateClose();
            return .disarm;
        };
        if (count == 0) {
            self.beginImmediateClose();
            return .disarm;
        }
        self.encrypted_out_offset += count;
        if (self.encrypted_out_offset < self.encrypted_out_len and self.state != .closing) {
            self.startWrite();
            return .disarm;
        }
        self.encrypted_out_len = 0;
        self.encrypted_out_offset = 0;
        if (self.state != .closing) {
            self.drive() catch {
                self.beginImmediateClose();
            };
        }
        return .disarm;
    }

    pub fn protocolClose(self: *Connection, code: u16) void {
        if (self.state == .closing or self.close_after_flush) return;
        var payload: [2]u8 = undefined;
        std.mem.writeInt(u16, &payload, code, .big);
        self.output.enqueueControl(.close, &payload) catch {
            self.beginImmediateClose();
            return;
        };
        self.close_after_flush = true;
    }

    pub fn beginImmediateClose(self: *Connection) void {
        if (self.state == .closing) return;
        self.state = .closing;
        self.tls_connection.shutdown();
        _ = std.posix.system.shutdown(self.tcp.fd, std.posix.SHUT.RDWR);
    }

    fn readyToDestroy(self: *const Connection) bool {
        return self.state == .closing and !self.read_active and !self.write_active and !self.socket_closed;
    }

    /// libxev 的 kqueue `TCP.close` 需要可选 thread pool，而 Gateway 的 Loop 刻意没有
    /// 配它。等 read/write completion 都已回调后，close(2) 本身不会阻塞；由 Listener
    /// 的周期 poll 同步关闭还能保证不在当前 completion 栈上释放 `self`。
    pub fn finishClose(self: *Connection) void {
        std.debug.assert(self.readyToDestroy());
        _ = std.c.close(self.tcp.fd);
        self.socket_closed = true;
        self.destroy();
    }

    fn notifySessionClosed(self: *Connection) void {
        if (self.session) |handle| {
            self.session = null;
            self.context.handler.closed(handle);
        }
    }

    fn destroy(self: *Connection) void {
        const allocator = self.context.allocator;
        self.notifySessionClosed();
        self.tls_connection.deinit();
        self.output.deinit();
        allocator.free(self.encrypted_in);
        allocator.free(self.encrypted_out);
        allocator.free(self.plain);
        allocator.free(self.message_scratch);
        allocator.destroy(self);
    }

    pub fn destroyAfterLoopStopped(self: *Connection) void {
        self.state = .closing;
        if (!self.socket_closed) _ = std.c.close(self.tcp.fd);
        self.socket_closed = true;
        self.destroy();
    }
};
