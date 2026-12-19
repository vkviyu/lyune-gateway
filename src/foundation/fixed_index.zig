//! Fixed-capacity, linear-probing index. An entry must have a zero-initialized
//! integer key, hash() and matches(). The owner enforces its population bound.
//! The table allocates at startup only and never invalidates addresses by resizing.
const std = @import("std");

pub fn FixedIndex(comptime Entry: type) type {
    return struct {
        const Self = @This();
        entries: []Entry,
        mask: usize,

        pub fn init(allocator: std.mem.Allocator, capacity: usize) !Self {
            var size: usize = 8;
            while (size < capacity * 2) size *= 2;
            const entries = try allocator.alloc(Entry, size);
            @memset(entries, .{});
            return .{ .entries = entries, .mask = size - 1 };
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            allocator.free(self.entries);
        }

        fn bucket(self: *const Self, entry: Entry) usize {
            const mixed = entry.hash() *% 0x9E3779B97F4A7C15;
            return @as(usize, @intCast(mixed >> 32)) & self.mask;
        }

        fn locate(self: *const Self, target: Entry) usize {
            var i = self.bucket(target);
            while (self.entries[i].key != 0 and !self.entries[i].matches(target)) {
                i = (i + 1) & self.mask;
            }
            return i;
        }

        pub fn put(self: *Self, entry: Entry) void {
            std.debug.assert(entry.key != 0);
            self.entries[self.locate(entry)] = entry;
        }

        pub fn get(self: *const Self, target: Entry) ?*Entry {
            if (target.key == 0) return null;
            const found = &self.entries[self.locate(target)];
            return if (found.key == 0) null else found;
        }

        fn distance(self: *const Self, from: usize, to: usize) usize {
            return (to -% from) & self.mask;
        }

        /// Move an entry only when its probe path crossed the hole. This keeps
        /// lookup valid across wraparound without accumulating tombstones.
        pub fn remove(self: *Self, target: Entry) ?Entry {
            if (target.key == 0) return null;
            var hole = self.locate(target);
            const removed = self.entries[hole];
            if (removed.key == 0) return null;

            var next = (hole + 1) & self.mask;
            while (self.entries[next].key != 0) : (next = (next + 1) & self.mask) {
                const ideal = self.bucket(self.entries[next]);
                if (self.distance(ideal, hole) < self.distance(ideal, next)) {
                    self.entries[hole] = self.entries[next];
                    hole = next;
                }
            }
            self.entries[hole] = .{};
            return removed;
        }
    };
}

test "deleting a middle entry keeps wrapped collision chains searchable" {
    const Sample = struct {
        key: u64 = 0,
        head: u32 = 0,

        pub fn hash(self: @This()) u64 {
            return self.key;
        }

        pub fn matches(self: @This(), other: @This()) bool {
            return self.key == other.key;
        }
    };
    const allocator = std.testing.allocator;
    var table = try FixedIndex(Sample).init(allocator, 4);
    defer table.deinit(allocator);
    var keys: [4]Sample = undefined;
    var key: u64 = 1;
    for (&keys, 0..) |*entry, i| {
        while (table.bucket(.{ .key = key }) != table.mask) key += 1;
        entry.* = .{ .key = key, .head = @intCast(i) };
        table.put(entry.*);
        key += 1;
    }
    try std.testing.expectEqual(keys[1], table.remove(keys[1]).?);
    try std.testing.expect(table.remove(keys[1]) == null);
    try std.testing.expectEqual(keys[0], table.remove(keys[0]).?);
    for (keys[2..]) |remaining| try std.testing.expectEqual(remaining, table.get(remaining).?.*);
}
