//! Own only incomplete frames across callbacks. Aligned input is borrowed from
//! the transport and never creates a map entry. A frame callback can request a
//! drop, but cannot free the bytes it is currently inspecting.
const std = @import("std");
const protocol = @import("../protocol/mod.zig");
const framing = protocol.framing;
const codec = protocol.codec;

/// A fragmented OPEN occupies memory even before an exchange is admitted.
pub const ClientBuffers = FrameBuffers(u64, 128, false);
/// Stream handles are unique only within their backend transport.
pub const PushBuffers = FrameBuffers(@import("inflight.zig").StreamKey, 256, true);

fn FrameBuffers(comptime Key: type, comptime limit: usize, comptime timed: bool) type {
    return struct {
        const Self = @This();
        const Entry = struct {
            spill: framing.Spill,
            updated_at: if (timed) u64 else void,
        };
        pub const max_partial_frames = limit;

        allocator: std.mem.Allocator,
        entries: std.array_hash_map.Auto(Key, Entry) = .empty,
        draining: ?Key = null,
        drop_requested: bool = false,

        pub fn deinit(self: *Self) void {
            for (self.entries.values()) |*entry| entry.spill.deinit(self.allocator);
            self.entries.deinit(self.allocator);
        }

        pub fn count(self: *const Self) usize {
            return self.entries.count();
        }

        pub fn get(self: *const Self, id: Key) ?*const framing.Spill {
            const entry = self.entries.getPtr(id) orelse return null;
            return &entry.spill;
        }

        pub fn drop(self: *Self, id: Key) void {
            if (self.draining != null and std.meta.eql(self.draining.?, id)) {
                self.drop_requested = true;
                return;
            }
            if (self.entries.fetchSwapRemove(id)) |removed| {
                var spill = removed.value.spill;
                spill.deinit(self.allocator);
            }
        }

        /// Swap removal only moves entries already checked in reverse order.
        pub fn dropMatching(self: *Self, filter: anytype) void {
            var i = self.count();
            while (i != 0) {
                i -= 1;
                const key = self.entries.keys()[i];
                if (filter.matches(key)) self.drop(key);
            }
        }

        /// Caller removes the returned stream and aborts its downstream session.
        pub fn nextExpired(self: *const Self, cursor: *usize, now: u64, timeout: u64) ?Key {
            while (cursor.* != 0) {
                cursor.* -= 1;
                if (now -| self.entries.values()[cursor.*].updated_at >= timeout) {
                    return self.entries.keys()[cursor.*];
                }
            }
            return null;
        }

        pub fn drain(
            self: *Self,
            stream_id: Key,
            data: []const u8,
            nowUs: *const fn () u64,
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
            var spill: framing.Spill = if (self.entries.fetchSwapRemove(stream_id)) |removed| removed.value.spill else .empty;
            defer spill.deinit(self.allocator);
            try framing.drainFrames(Dispatcher, dispatcher, onFrame, &spill, self.allocator, data, codec.MAX_FRAME_SIZE);
            if (self.drop_requested or spill.items.len == 0) return;
            if (self.count() >= max_partial_frames) return error.TooManyPartialFrames;
            try self.entries.put(self.allocator, stream_id, .{
                .spill = spill,
                .updated_at = if (timed) nowUs() else {},
            });
            spill = .empty; // The table now owns the allocation.
        }
    };
}
