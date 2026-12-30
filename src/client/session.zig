//! Transport-independent bookkeeping. Send and receive have independent
//! lifetimes. A completed response can precede the last upload frame.
const std = @import("std");
const StreamType = @import("../session/mod.zig").StreamType;
const frame = @import("../protocol/mod.zig").frame;
const Incoming = @import("incoming.zig");
const events = @import("events.zig");

pub const max_streams = 64;
pub const max_exchange_bytes = Incoming.max_exchange_bytes;
pub const Action = enum { none, finish_push, abort_upload, abort_read, abort_both };
const State = union(enum) { connecting, ready, failed: anyerror };
const Upload = enum { open, finished, stopped };

const Stream = struct {
    mode: frame.ResponseMode,
    incoming: Incoming,
    upload: Upload,
    received: bool = false,
    discard_push: bool = false,
};

pub const Session = struct {
    allocator: std.mem.Allocator,
    events: events.Queue = .{},
    state: State = .connecting,
    streams: std.AutoHashMapUnmanaged(u64, Stream) = .empty,
    next_id: u64 = 0,
    stream_pushes: bool = false,

    pub fn deinit(self: *Session) void {
        self.events.deinit(self.allocator);
        var it = self.streams.valueIterator();
        while (it.next()) |s| s.incoming.deinit(self.allocator);
        self.streams.deinit(self.allocator);
    }

    pub fn fail(self: *Session, err: anyerror) void {
        if (self.state != .failed) self.state = .{ .failed = err };
    }

    pub fn ready(self: *const Session) !bool {
        return switch (self.state) {
            .connecting => false,
            .ready => true,
            .failed => |err| err,
        };
    }

    pub fn begin(self: *Session, mode: frame.ResponseMode, incremental: bool, final: bool) !u64 {
        const id = self.next_id;
        if (id >= StreamType.limit) return error.StreamIdExhausted;
        _ = try self.add(id, mode, incremental, if (final) .finished else .open);
        self.next_id += 4;
        return id;
    }

    fn add(self: *Session, id: u64, mode: frame.ResponseMode, incremental: bool, upload: Upload) !*Stream {
        if (self.streams.count() >= max_streams) return error.TooManyStreams;
        const s = try self.streams.getOrPut(self.allocator, id);
        s.value_ptr.* = .{ .mode = mode, .upload = upload, .incoming = .{ .incremental = incremental } };
        return s.value_ptr;
    }

    pub fn remove(self: *Session, id: u64) bool {
        var entry = self.streams.fetchRemove(id) orelse return false;
        entry.value.incoming.deinit(self.allocator);
        return true;
    }

    pub fn checkWrite(self: *Session, id: u64) !void {
        if (StreamType.fromStreamId(id) != .client_bidi) return error.InvalidStreamId;
        const s = self.streams.getPtr(id) orelse return error.UnknownStream;
        switch (s.upload) {
            .open => {},
            .finished => return error.UploadFinished,
            .stopped => return error.UploadStopped,
        }
    }

    pub fn finishUpload(self: *Session, id: u64) void {
        const s = self.streams.getPtr(id) orelse return;
        s.upload = .finished;
        if (s.received) _ = self.remove(id);
    }

    /// 主动取消先生成传输动作，待整组写入成功后再释放交换。
    pub fn cancelAction(self: *const Session, id: u64) Action {
        if (StreamType.fromStreamId(id) != .client_bidi) return .none;
        const s = self.streams.getPtr(id) orelse return .none;
        if (s.received) return .abort_upload;
        return if (s.upload == .open) .abort_both else .abort_read;
    }

    fn cancel(self: *Session, id: u64) Action {
        const action = self.cancelAction(id);
        if (action != .none) _ = self.remove(id);
        return action;
    }

    // STOP never discards a pending reply. A completed upload does not need
    // another user-visible notification.
    pub fn stop(self: *Session, id: u64, code: u64) !void {
        const s = self.streams.getPtr(id) orelse return;
        if (s.upload == .open and StreamType.fromStreamId(id) == .client_bidi) {
            try self.events.push(self.allocator, .{ .kind = .stopped, .id = id, .code = code });
        }
        s.upload = .stopped;
        if (s.received) _ = self.remove(id);
    }

    pub fn reset(self: *Session, id: u64, code: u64) !Action {
        const s = self.streams.getPtr(id) orelse return .none;
        defer _ = self.remove(id);
        if (!s.discard_push and (StreamType.fromStreamId(id) == .client_bidi or s.incoming.incremental))
            try self.events.push(self.allocator, .{ .kind = .reset, .id = id, .code = code });
        return if (s.upload == .open) .abort_upload else .none;
    }

    pub fn datagram(self: *Session, data: []const u8) void {
        if (self.state == .failed or self.events.count >= events.Queue.capacity - 8 or self.events.bytes + data.len > events.Queue.byte_limit / 2) return;
        _ = @import("../protocol/mod.zig").datagram.decode(data) catch return;
        self.events.push(self.allocator, .{ .kind = .ephemeral, .id = 0, .data = data }) catch return;
    }

    pub fn receive(self: *Session, id: u64, data: []const u8, fin: bool) !Action {
        const stream = StreamType.fromStreamId(id) orelse return error.InvalidStreamId;
        const push = stream == .server_bidi;
        const s = self.streams.getPtr(id) orelse blk: {
            if (!push) {
                if (id < self.next_id) return .none; // Late bytes after cancellation.
                return error.UnknownStream;
            }
            // 接入预算耗尽时只拒绝新推送，已接纳请求的上传与响应继续。
            break :blk self.add(id, .none, self.stream_pushes, .open) catch |err| {
                if (err != error.TooManyStreams) return err;
                try self.events.push(self.allocator, .{ .kind = .overflow, .id = id });
                return if (fin) .finish_push else .abort_both;
            };
        };
        errdefer _ = self.remove(id);
        if (s.received) return error.UnexpectedFrame;
        if (!s.discard_push) {
            s.incoming.feed(self.allocator, &self.events, id, s.mode, data, fin) catch |err| {
                switch (err) {
                    error.StreamBufferFull, error.ExchangeTooLarge => {},
                    else => return err,
                }
                try self.events.push(self.allocator, .{ .kind = .overflow, .id = id });
                if (!push) return self.cancel(id);

                // The peer allocated this stream ID. Drain through FIN without
                // retaining bytes or misinterpreting late DATA as a new OPEN.
                s.incoming.deinit(self.allocator);
                s.incoming = .{ .incremental = false };
                s.discard_push = true;
            };
        }
        if (!fin) return .none;
        s.received = true;
        if (push) {
            const action: Action = if (s.upload == .stopped) .none else .finish_push;
            _ = self.remove(id);
            return action;
        }
        if (s.upload != .open) {
            _ = self.remove(id);
        } else if (s.incoming.head != null and s.incoming.head.?.kind == .rejected) {
            return self.cancel(id);
        } else {
            // Release any final chunk while the caller finishes its upload.
            s.incoming.deinit(self.allocator);
            s.incoming = .{ .incremental = true };
        }
        return .none;
    }
};
