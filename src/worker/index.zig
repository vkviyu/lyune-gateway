//! Fixed-size linear probing shared by the Raw callback and membership indexes.
//! Key zero marks an unused entry. Allocate twice the maximum live population
//! at startup so every probe terminates without rehashing on the worker thread.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const RealmId = foundation.realm.RealmId;
const Table = foundation.FixedIndex;

const Callback = struct {
    key: usize = 0,
    slot: u32 = 0,

    pub fn hash(self: Callback) u64 {
        return @intCast(self.key >> 4); // Skip the pointer alignment bits.
    }

    pub fn matches(self: Callback, other: Callback) bool {
        return self.key == other.key;
    }
};

const Head = struct {
    key: u64 = 0,
    realm: RealmId = 0,
    head: u32 = 0,

    pub fn hash(self: Head) u64 {
        return self.key ^ (@as(u64, self.realm) *% 0xD6E8_FEB8_6659_FD93);
    }

    pub fn matches(self: Head, other: Head) bool {
        return self.realm == other.realm and self.key == other.key;
    }
};

pub const CallbackIndex = Table(Callback);

/// Both device slots and group membership edges form a per-realm linked list.
/// The caller owns the nodes. This index owns the heads and all link changes.
pub fn ChainIndex(comptime Node: type, comptime link: std.meta.FieldEnum(Node)) type {
    return struct {
        const Self = @This();
        heads: Table(Head),

        pub fn init(allocator: std.mem.Allocator, capacity: usize) !Self {
            return .{ .heads = try Table(Head).init(allocator, capacity) };
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            self.heads.deinit(allocator);
        }

        fn next(nodes: []Node, id: u32) *?u32 {
            return &@field(nodes[id], @tagName(link));
        }

        pub fn first(self: *const Self, realm: RealmId, key: u64) ?u32 {
            return (self.heads.get(.{ .realm = realm, .key = key }) orelse return null).head;
        }

        pub fn prepend(self: *Self, realm: RealmId, key: u64, nodes: []Node, id: u32) void {
            const old = next(nodes, id);
            std.debug.assert(old.* == null);
            if (self.heads.get(.{ .realm = realm, .key = key })) |entry| {
                old.* = entry.head;
                entry.head = id;
            } else {
                self.heads.put(.{ .realm = realm, .key = key, .head = id });
            }
        }

        /// A live node is linked exactly once. Never leave an empty head in the table.
        pub fn unlink(self: *Self, realm: RealmId, key: u64, nodes: []Node, id: u32) void {
            const entry = self.heads.get(.{ .realm = realm, .key = key }).?;
            const tail = next(nodes, id);
            if (entry.head == id) {
                if (tail.*) |successor| {
                    entry.head = successor;
                } else {
                    _ = self.heads.remove(.{ .realm = realm, .key = key });
                }
            } else {
                var previous = next(nodes, entry.head);
                while (previous.* != id) previous = next(nodes, previous.*.?);
                previous.* = tail.*;
            }
            tail.* = null;
        }
    };
}
