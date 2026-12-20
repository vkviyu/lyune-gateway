//! Worker 通过路由索引取得已绑定的后端。实例由工厂持有，流句柄只在实例内唯一。
const std = @import("std");

pub const TransportError = error{
    /// 连接后端失败
    ConnectionFailed,
    /// 发送数据失败
    SendFailed,
    /// An existing request write failed with STOP_SENDING still queued for that handle.
    /// The event remains available to receive(); the response direction stays independent.
    RequestStopped,
    /// 接收数据失败
    ReceiveFailed,
    /// 路由未找到（RouteId 未注册）
    RouteNotFound,
    /// 操作超时
    Timeout,
    /// 连接已关闭
    Closed,
    /// 内存分配失败
    OutOfMemory,
};

/// 就绪回调允许同步完成。异步实现必须确保 ctx 在回调时仍有效。
pub const ResolveCallback = *const fn (ctx: ?*anyopaque, err: ?TransportError) void;

/// 后端流回调的种类。RESET_STREAM 与 STOP_SENDING 必须保持为异常终止，不能伪装成
/// 空 FIN；后者会让上层把被取消的响应误判成一次成功的空响应。
pub const RecvKind = enum {
    data,
    stream_reset,
    stop_sending,
    /// Request failed before any response bytes were delivered (e.g. no responder).
    unavailable,
};

/// 后端传输接收事件。
///
/// `data` 借用传输层的接收内存。处理完必须调用 `BackendTransport.releaseRecv`，
/// 让 Direct 归还接收槽位或让 Relay 释放消息并归还接收额度。
///
/// `stream_id` 是传输实例内的流句柄，与 transport 身份一起标识回程。
/// `token` 仅供传输层定位接收资源，必须原样回传。
pub const TransportRecv = struct {
    stream_id: u64,
    data: []const u8,
    is_fin: bool,
    kind: RecvKind = .data,
    token: u64 = 0,
    /// 后端主动开的流可以触发推送。已失去回程映射的普通响应必须丢弃。
    peer_initiated: bool = false,
};

/// 一次 transport 接收失败影响哪些后端流。
///
/// `mask == 0` 表示这个 transport 上的全部流；其余实现可以用句柄中稳定的位域
/// 精确圈定故障域。DirectTransport 用句柄高 32 位的 connection id + generation
/// 定位一个连接代际，因此副本断开时不会误伤健康副本或重连后的新流。
pub const StreamSelector = struct {
    mask: u64 = 0,
    value: u64 = 0,

    pub fn matches(self: StreamSelector, stream: u64) bool {
        return stream & self.mask == self.value;
    }
};

/// 借用已绑定的传输实例。工厂负责销毁它，使用方只能操作连接内的流。
pub const BackendTransport = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    const VTable = struct {
        resolve: *const fn (*anyopaque, ?ResolveCallback, ?*anyopaque) void,
        sendStream: *const fn (*anyopaque, ?u64, []const u8, bool) TransportError!u64,
        receive: *const fn (*anyopaque) TransportError!?TransportRecv,
        releaseRecv: *const fn (*anyopaque, TransportRecv) void,
        failureSelector: *const fn (*anyopaque) StreamSelector,
        invalidateStream: *const fn (*anyopaque, u64) void,
    };

    /// 初始化或维护连接。后台维护传 null，不重复登记回调。
    pub fn resolve(self: BackendTransport, callback: ?ResolveCallback, ctx: ?*anyopaque) void {
        self.vtable.resolve(self.ptr, callback, ctx);
    }

    pub fn send(self: BackendTransport, data: []const u8) TransportError!u64 {
        return self.sendStream(null, data, true);
    }

    /// null 新建流，续写必须携带原实例返回的句柄。fin 仅关闭写方向。
    pub fn sendStream(self: BackendTransport, handle: ?u64, data: []const u8, fin: bool) TransportError!u64 {
        return self.vtable.sendStream(self.ptr, handle, data, fin);
    }

    /// 非阻塞。每个非空事件必须配对一次 releaseRecv，包括异常终止事件。
    pub fn receive(self: BackendTransport) TransportError!?TransportRecv {
        return self.vtable.receive(self.ptr);
    }

    pub fn releaseRecv(self: BackendTransport, recv: TransportRecv) void {
        self.vtable.releaseRecv(self.ptr, recv);
    }

    /// receive 返回错误后，限定本次故障影响的流。
    pub fn failureSelector(self: BackendTransport) StreamSelector {
        return self.vtable.failureSelector(self.ptr);
    }

    pub fn invalidateStream(self: BackendTransport, stream: u64) void {
        self.vtable.invalidateStream(self.ptr, stream);
    }

    /// 工厂保证实例地址稳定。回程及推送索引一律使用 (id, stream)，
    /// 避免两个 realm 各自分配相同的流号时发生串话。
    pub fn id(self: BackendTransport) usize {
        return @intFromPtr(self.ptr);
    }

    pub fn init(comptime T: type, impl: *T) BackendTransport {
        const Adapter = struct {
            fn cast(ptr: *anyopaque) *T {
                return @ptrCast(@alignCast(ptr));
            }

            fn resolveImpl(ptr: *anyopaque, callback: ?ResolveCallback, ctx: ?*anyopaque) void {
                cast(ptr).resolveImpl(callback, ctx);
            }

            fn sendStreamImpl(ptr: *anyopaque, handle: ?u64, data: []const u8, fin: bool) TransportError!u64 {
                return cast(ptr).sendStreamImpl(handle, data, fin);
            }

            fn receiveImpl(ptr: *anyopaque) TransportError!?TransportRecv {
                return cast(ptr).receiveImpl();
            }

            fn releaseRecvImpl(ptr: *anyopaque, recv: TransportRecv) void {
                cast(ptr).releaseRecvImpl(recv);
            }

            fn failureSelectorImpl(ptr: *anyopaque) StreamSelector {
                if (@hasDecl(T, "failureSelectorImpl")) return cast(ptr).failureSelectorImpl();
                return .{};
            }

            fn invalidateStreamImpl(ptr: *anyopaque, stream: u64) void {
                if (@hasDecl(T, "invalidateStreamImpl")) cast(ptr).invalidateStreamImpl(stream);
            }
        };
        return .{ .ptr = impl, .vtable = &.{
            .resolve = Adapter.resolveImpl,
            .sendStream = Adapter.sendStreamImpl,
            .receive = Adapter.receiveImpl,
            .releaseRecv = Adapter.releaseRecvImpl,
            .failureSelector = Adapter.failureSelectorImpl,
            .invalidateStream = Adapter.invalidateStreamImpl,
        } };
    }
};

test "BackendTransport interface" {
    // 测试用的简单实现（同步模拟）
    const TestTransport = struct {
        resolved: bool = false,
        sent_data: ?[]const u8 = null,
        last_handle: ?u64 = null,
        last_is_fin: bool = false,
        invalidated: ?u64 = null,

        pub fn resolveImpl(
            self: *@This(),
            on_ready: ?ResolveCallback,
            ctx: ?*anyopaque,
        ) void {
            self.resolved = true;
            // 同步场景下立即调用回调
            if (on_ready) |cb| {
                cb(ctx, null); // 成功
            }
        }

        pub fn sendStreamImpl(
            self: *@This(),
            handle: ?u64,
            data: []const u8,
            is_fin: bool,
        ) TransportError!u64 {
            self.sent_data = data;
            self.last_handle = handle;
            self.last_is_fin = is_fin;
            return handle orelse 0;
        }

        pub fn receiveImpl(_: *@This()) TransportError!?TransportRecv {
            return null;
        }

        pub fn releaseRecvImpl(_: *@This(), _: TransportRecv) void {}

        pub fn invalidateStreamImpl(self: *@This(), id: u64) void {
            self.invalidated = id;
        }
    };

    var impl = TestTransport{};
    const transport = BackendTransport.init(TestTransport, &impl);

    // 测试 resolve（异步回调模式）
    const TestCtx = struct {
        called: bool = false,
        err: ?TransportError = null,

        fn onReady(ctx: ?*anyopaque, err: ?TransportError) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            self.err = err;
        }
    };

    var test_ctx = TestCtx{};
    transport.resolve(TestCtx.onReady, &test_ctx);
    try std.testing.expect(impl.resolved);
    try std.testing.expect(test_ctx.called);
    try std.testing.expect(test_ctx.err == null);

    // 测试 send（一次性请求：新开流并立即 fin）
    const test_data = "hello";
    const backend_stream_id = try transport.send(test_data);
    try std.testing.expectEqual(@as(u64, 0), backend_stream_id);
    try std.testing.expectEqualStrings(test_data, impl.sent_data.?);
    try std.testing.expectEqual(@as(?u64, null), impl.last_handle);
    try std.testing.expect(impl.last_is_fin);

    // 测试 sendStream（流式续写：句柄透传，中间分片不 fin）
    const continued = try transport.sendStream(7, "chunk", false);
    try std.testing.expectEqual(@as(u64, 7), continued);
    try std.testing.expectEqual(@as(?u64, 7), impl.last_handle);
    try std.testing.expect(!impl.last_is_fin);

    // 测试 receive
    const received = try transport.receive();
    try std.testing.expect(received == null);

    transport.invalidateStream(continued);
    try std.testing.expectEqual(continued, impl.invalidated.?);
    try std.testing.expect(transport.failureSelector().matches(continued));
}

test "stream selector can isolate a connection encoded in the high bits" {
    const selector = StreamSelector{
        .mask = @as(u64, std.math.maxInt(u16)) << 48,
        .value = @as(u64, 7) << 48,
    };
    try std.testing.expect(selector.matches((@as(u64, 7) << 48) | 12));
    try std.testing.expect(!selector.matches((@as(u64, 8) << 48) | 12));
    try std.testing.expect((StreamSelector{}).matches(1234));
}
