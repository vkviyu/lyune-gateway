//! Worker 通过路由索引取得已绑定的后端。实例由工厂持有，流句柄只在实例内唯一。
const std = @import("std");

/// 网关内部的流句柄。Direct 保留完整的 QUIC 流号及 32 位副本、代际信息。
/// NATS 只使用低 64 位。各传输协议的线上格式独立于此类型。
pub const StreamHandle = u96;

pub const TransportError = error{
    /// 连接后端失败
    ConnectionFailed,
    /// 发送数据失败
    SendFailed,
    /// 当前副本的 QUIC 流号已用尽，已有流仍可继续收发。
    StreamIdExhausted,
    /// An existing request write failed with STOP_SENDING still queued for that handle.
    /// The event remains available to receive(); the response direction stays independent.
    RequestStopped,
    /// 接收数据失败
    ReceiveFailed,
    /// 路由未找到（RouteId 未注册）
    RouteNotFound,
    /// 该路由已有一个未完成的就绪通知，新登记不覆盖它。
    ResolvePending,
    /// 操作超时
    Timeout,
    /// 连接已关闭
    Closed,
    /// 内存分配失败
    OutOfMemory,
};

/// 回调可以同步完成。调用方须保持 context 有效，直到回调执行或 transport 销毁。
/// 该通知不持有请求，销毁 transport 时未触发的通知随之取消。
pub const ResolveCallback = struct {
    context: ?*anyopaque = null,
    callback: *const fn (?*anyopaque, ?TransportError) void,

    pub fn complete(self: ResolveCallback, err: ?TransportError) void {
        self.callback(self.context, err);
    }
};

/// 每个 transport 最多保留一个一次性通知。回调可以同步发起下一次 resolve。
pub const ResolveSlot = struct {
    pending: ?ResolveCallback = null,

    pub fn wait(self: *ResolveSlot, callback: ResolveCallback) void {
        if (self.pending != null) return callback.complete(error.ResolvePending);
        self.pending = callback;
    }

    pub fn complete(self: *ResolveSlot, err: ?TransportError) void {
        const callback = self.pending orelse return;
        self.pending = null;
        callback.complete(err);
    }
};

/// 后端流回调的种类。RESET_STREAM 与 STOP_SENDING 必须保持为异常终止，不能伪装成
/// 空 FIN；后者会让上层把被取消的响应误判成一次成功的空响应。
pub const RecvKind = enum {
    data,
    stream_reset,
    stop_sending,
    /// No responder or local receive overload. If the response already started,
    /// Worker resets it instead of appending another OPEN.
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
    stream_id: StreamHandle,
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
    mask: StreamHandle = 0,
    value: StreamHandle = 0,

    pub fn matches(self: StreamSelector, stream: StreamHandle) bool {
        return stream & self.mask == self.value;
    }
};

/// 借用已绑定的传输实例。工厂负责销毁它，使用方只能操作连接内的流。
pub const BackendTransport = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    const VTable = struct {
        resolve: *const fn (*anyopaque, ?ResolveCallback) void,
        isReady: *const fn (*anyopaque) bool,
        congested: *const fn (*anyopaque, StreamHandle, bool) bool,
        updateCredit: *const fn (*anyopaque, StreamHandle, bool) bool,
        sendStream: *const fn (*anyopaque, ?StreamHandle, []const u8, bool) TransportError!StreamHandle,
        receive: *const fn (*anyopaque) TransportError!?TransportRecv,
        releaseRecv: *const fn (*anyopaque, TransportRecv) void,
        failureSelector: *const fn (*anyopaque) StreamSelector,
        invalidateStream: *const fn (*anyopaque, StreamHandle) void,
    };

    /// 已就绪可同步完成。拨号期间只接受一个一次性通知，重复登记返回 ResolvePending。
    /// null 只推进维护，不覆盖通知。借用的 context 保持到回调完成或 transport 销毁。
    pub fn resolve(self: BackendTransport, callback: ?ResolveCallback) void {
        self.vtable.resolve(self.ptr, callback);
    }

    /// 只读取所属 Worker 上的当前连接状态。不会拨号或消费一次性 resolve 回调。
    pub fn isReady(self: BackendTransport) bool {
        return self.vtable.isReady(self.ptr);
    }

    pub fn send(self: BackendTransport, data: []const u8) TransportError!StreamHandle {
        return self.sendStream(null, data, true);
    }

    pub fn congested(self: BackendTransport, handle: StreamHandle, paused: bool) bool {
        return self.vtable.congested(self.ptr, handle, paused);
    }

    pub fn updateCredit(self: BackendTransport, handle: StreamHandle, paused: bool) bool {
        return self.vtable.updateCredit(self.ptr, handle, paused);
    }

    /// null 新建流，续写必须携带原实例返回的句柄。fin 仅关闭写方向。
    pub fn sendStream(self: BackendTransport, handle: ?StreamHandle, data: []const u8, fin: bool) TransportError!StreamHandle {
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

    pub fn invalidateStream(self: BackendTransport, stream: StreamHandle) void {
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

            fn resolveImpl(ptr: *anyopaque, callback: ?ResolveCallback) void {
                cast(ptr).resolveImpl(callback);
            }

            fn isReady(ptr: *anyopaque) bool {
                if (@hasDecl(T, "isReady")) return cast(ptr).isReady();
                return false;
            }

            fn sendStreamImpl(ptr: *anyopaque, handle: ?StreamHandle, data: []const u8, fin: bool) TransportError!StreamHandle {
                return cast(ptr).sendStreamImpl(handle, data, fin);
            }

            fn congested(ptr: *anyopaque, handle: StreamHandle, paused: bool) bool {
                if (@hasDecl(T, "congested")) return cast(ptr).congested(handle, paused);
                return false;
            }

            fn updateCredit(ptr: *anyopaque, handle: StreamHandle, paused: bool) bool {
                if (@hasDecl(T, "updateCredit")) return cast(ptr).updateCredit(handle, paused);
                return false;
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

            fn invalidateStreamImpl(ptr: *anyopaque, stream: StreamHandle) void {
                if (@hasDecl(T, "invalidateStreamImpl")) cast(ptr).invalidateStreamImpl(stream);
            }
        };
        return .{ .ptr = impl, .vtable = &.{
            .resolve = Adapter.resolveImpl,
            .isReady = Adapter.isReady,
            .sendStream = Adapter.sendStreamImpl,
            .congested = Adapter.congested,
            .updateCredit = Adapter.updateCredit,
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
        last_handle: ?StreamHandle = null,
        last_is_fin: bool = false,
        invalidated: ?StreamHandle = null,

        pub fn resolveImpl(self: *@This(), on_ready: ?ResolveCallback) void {
            self.resolved = true;
            if (on_ready) |cb| cb.complete(null);
        }

        pub fn sendStreamImpl(
            self: *@This(),
            handle: ?StreamHandle,
            data: []const u8,
            is_fin: bool,
        ) TransportError!StreamHandle {
            self.sent_data = data;
            self.last_handle = handle;
            self.last_is_fin = is_fin;
            return handle orelse 0;
        }

        pub fn receiveImpl(_: *@This()) TransportError!?TransportRecv {
            return null;
        }

        pub fn releaseRecvImpl(_: *@This(), _: TransportRecv) void {}

        pub fn invalidateStreamImpl(self: *@This(), id: StreamHandle) void {
            self.invalidated = id;
        }
    };

    var impl = TestTransport{};
    const transport = BackendTransport.init(TestTransport, &impl);

    transport.resolve(null);
    try std.testing.expect(impl.resolved);

    // 测试 send（一次性请求：新开流并立即 fin）
    const test_data = "hello";
    const backend_stream_id = try transport.send(test_data);
    try std.testing.expectEqual(@as(StreamHandle, 0), backend_stream_id);
    try std.testing.expectEqualStrings(test_data, impl.sent_data.?);
    try std.testing.expectEqual(@as(?StreamHandle, null), impl.last_handle);
    try std.testing.expect(impl.last_is_fin);

    // 测试 sendStream（流式续写：句柄透传，中间分片不 fin）
    const continued = try transport.sendStream(7, "chunk", false);
    try std.testing.expectEqual(@as(StreamHandle, 7), continued);
    try std.testing.expectEqual(@as(?StreamHandle, 7), impl.last_handle);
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
        .mask = @as(StreamHandle, std.math.maxInt(u16)) << 80,
        .value = @as(StreamHandle, 7) << 80,
    };
    try std.testing.expect(selector.matches((@as(StreamHandle, 7) << 80) | 12));
    try std.testing.expect(!selector.matches((@as(StreamHandle, 8) << 80) | 12));
    try std.testing.expect((StreamSelector{}).matches(1234));
}

test "resolve releases the slot before dispatching its callback" {
    const Probe = struct {
        slot: ResolveSlot = .{},
        calls: usize = 0,
        err: ?TransportError = null,

        fn onReady(ctx: ?*anyopaque, err: ?TransportError) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            self.err = err;
            if (self.calls == 1) self.slot.wait(.{ .context = self, .callback = onReady });
        }
    };
    var probe = Probe{};
    probe.slot.wait(.{ .context = &probe, .callback = Probe.onReady });
    probe.slot.complete(null);
    try std.testing.expectEqual(1, probe.calls);
    try std.testing.expectEqual(null, probe.err);
    probe.slot.complete(error.Timeout);
    probe.slot.complete(null);
    try std.testing.expectEqual(2, probe.calls);
    try std.testing.expectEqual(error.Timeout, probe.err.?);
}
