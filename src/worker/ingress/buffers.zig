//! Own only incomplete frames across callbacks. Aligned input is borrowed from
//! the transport and never creates a map entry. A frame callback can request a
//! drop, but cannot free the bytes it is currently inspecting.
const std = @import("std");
const protocol = @import("../../protocol/mod.zig");
const framing = protocol.framing;
const codec = protocol.codec;

pub const Buffers = struct {
    // A partial OPEN has not consumed an exchange slot. Cap these independently
    // so logical streams cannot accumulate unbounded parser state.
    pub const max_partial_frames = 128;

    allocator: std.mem.Allocator,
    entries: std.AutoHashMapUnmanaged(u64, framing.Spill) = .empty,
    draining: ?u64 = null,
    drop_requested: bool = false,

    pub fn deinit(self: *Buffers) void {
        var it = self.entries.valueIterator();
        while (it.next()) |spill| spill.deinit(self.allocator);
        self.entries.deinit(self.allocator);
    }

    pub fn count(self: *const Buffers) usize {
        return self.entries.count();
    }

    pub fn get(self: *const Buffers, id: u64) ?*const framing.Spill {
        return self.entries.getPtr(id);
    }

    pub fn drop(self: *Buffers, id: u64) void {
        if (self.draining == id) {
            self.drop_requested = true;
            return;
        }
        if (self.entries.fetchRemove(id)) |removed| {
            var spill = removed.value;
            spill.deinit(self.allocator);
        }
    }

    pub fn drain(
        self: *Buffers,
        stream_id: u64,
        data: []const u8,
        comptime Dispatcher: type,
        dispatcher: *Dispatcher,
        comptime onFrame: fn (*Dispatcher, codec.Frame) bool,
    ) !void {
        std.debug.assert(self.draining == null);
        self.draining = stream_id;
        defer {
            self.draining = null;
            self.drop_requested = false;
        }

        // Detach any old buffer first. Dispatch may remove this or other streams
        // without invalidating a borrowed pointer into the hash table.
        var spill: framing.Spill = if (self.entries.fetchRemove(stream_id)) |removed| removed.value else .empty;
        defer spill.deinit(self.allocator);
        try framing.drainFrames(Dispatcher, dispatcher, onFrame, &spill, self.allocator, data, codec.MAX_FRAME_SIZE);
        if (self.drop_requested or spill.items.len == 0) return;
        if (self.count() >= max_partial_frames) return error.TooManyPartialFrames;
        try self.entries.put(self.allocator, stream_id, spill);
        spill = .empty; // The table now owns the allocation.
    }
};
