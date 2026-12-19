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

pub const CallbackIndex = struct {
    table: Table(Callback),

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !CallbackIndex {
        return .{ .table = try Table(Callback).init(allocator, capacity) };
    }

    pub fn deinit(self: *CallbackIndex, allocator: std.mem.Allocator) void {
        self.table.deinit(allocator);
    }

    pub fn put(self: *CallbackIndex, key: usize, slot: u32) void {
        self.table.put(.{ .key = key, .slot = slot });
    }

    pub fn get(self: *const CallbackIndex, key: usize) ?u32 {
        return (self.table.get(.{ .key = key }) orelse return null).slot;
    }

    pub fn remove(self: *CallbackIndex, key: usize) ?u32 {
        return (self.table.remove(.{ .key = key }) orelse return null).slot;
    }
};

pub const HeadTable = struct {
    table: Table(Head),

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !HeadTable {
        return .{ .table = try Table(Head).init(allocator, capacity) };
    }

    pub fn deinit(self: *HeadTable, allocator: std.mem.Allocator) void {
        self.table.deinit(allocator);
    }

    pub fn find(self: *HeadTable, realm: RealmId, key: u64) ?*Head {
        return self.table.get(.{ .realm = realm, .key = key });
    }

    pub fn insert(self: *HeadTable, realm: RealmId, key: u64, head: u32) void {
        self.table.put(.{ .realm = realm, .key = key, .head = head });
    }

    pub fn remove(self: *HeadTable, realm: RealmId, key: u64) void {
        _ = self.table.remove(.{ .realm = realm, .key = key });
    }
};
