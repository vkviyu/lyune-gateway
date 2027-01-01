//! Own unfinished inputs across callbacks, including a STOP before the first
//! byte of an OPEN. Aligned frames need no entry. A frame callback can request a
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
        // Until an OPEN is complete, its spill is the only live input state.
        // Push buffers track inactivity instead of a client response half.
        const State = if (timed) struct { updated_at: u64 = 0 } else struct { response_closed: bool = false };
        const Entry = struct { spill: framing.Spill = .empty, state: State = .{} };
        const Drain = struct { id: Key, entry: Entry, drop: bool = false };
        pub const max_partial_frames = limit;

        allocator: std.mem.Allocator,
        entries: std.array_hash_map.Auto(Key, Entry) = .empty,
        draining: ?*Drain = null,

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

        /// An early STOP owns a slot until the first OPEN, FIN or RESET.
        /// No payload allocation or separate, unbounded stream index is needed.
        pub fn reserveInput(self: *Self, id: Key) !void {
            try self.retain(id, .{});
        }

        fn retain(self: *Self, id: Key, entry: Entry) !void {
            if (self.count() >= max_partial_frames) return error.TooManyPartialFrames;
            try self.entries.putNoClobber(self.allocator, id, entry);
        }

        /// Also available to dispatch while the entry is detached from the table.
        pub fn state(self: *Self, id: Key) ?*State {
            if (self.draining) |active| {
                if (std.meta.eql(active.id, id)) return &active.entry.state;
            }
            const entry = self.entries.getPtr(id) orelse return null;
            return &entry.state;
        }

        pub fn drop(self: *Self, id: Key) void {
            if (self.draining) |active| {
                if (std.meta.eql(active.id, id)) {
                    active.drop = true;
                    return;
                }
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
                if (now -| self.entries.values()[cursor.*].state.updated_at >= timeout) {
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
            dispatcher: anytype,
        ) !void {
            std.debug.assert(self.draining == null);
            // Detach first. A frame callback may remove this or other streams.
            var active = Drain{
                .id = stream_id,
                .entry = if (self.entries.fetchSwapRemove(stream_id)) |removed| removed.value else .{},
            };
            self.draining = &active;
            defer self.draining = null;
            const spill = &active.entry.spill;
            defer spill.deinit(self.allocator);
            try framing.drainFrames(dispatcher, spill, self.allocator, data, codec.MAX_FRAME_SIZE);
            if (active.drop or spill.items.len == 0) return;
            if (timed) active.entry.state.updated_at = nowUs();
            try self.retain(stream_id, active.entry);
            spill.* = .empty; // The table now owns the allocation.
        }
    };
}
