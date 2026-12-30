//! Each membership occupies exactly one pooled edge in two lists. The group
//! list drives delivery. The slot list allows bounded removal at disconnect.
const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const RealmId = foundation.realm.RealmId;

pub const max_groups_per_connection: u8 = 8;

pub const GroupIndex = struct {
    edges: []Edge,
    table: GroupChains,
    free_head: ?u32,
    quota: foundation.quota.Quota,

    const GroupChains = @import("index.zig").ChainIndex(Edge, .next_in_group);
    const Edge = struct {
        realm: RealmId = 0,
        group_id: u64 = 0,
        slot: u32 = 0,
        next_in_group: ?u32 = null,
        next_of_slot: ?u32 = null,
        next_free: ?u32 = null,
    };

    pub const Error = error{ TooManyGroupMemberships, RealmQuotaExceeded };

    pub fn init(allocator: std.mem.Allocator, max_connections: usize) !GroupIndex {
        const capacity = max_connections * max_groups_per_connection;
        const edges = try allocator.alloc(Edge, capacity);
        errdefer allocator.free(edges);
        for (edges, 0..) |*edge, i| {
            edge.* = .{ .next_free = if (i + 1 < capacity) @intCast(i + 1) else null };
        }
        var table = try GroupChains.init(allocator, capacity);
        errdefer table.deinit(allocator);
        return .{
            .edges = edges,
            .table = table,
            .free_head = if (capacity == 0) null else 0,
            .quota = try foundation.quota.Quota.init(allocator, capacity, foundation.quota.default_watermark_percent),
        };
    }

    pub fn deinit(self: *GroupIndex, allocator: std.mem.Allocator) void {
        self.quota.deinit(allocator);
        self.table.deinit(allocator);
        allocator.free(self.edges);
    }

    pub fn join(self: *GroupIndex, head: *?u32, slot: u32, realm: RealmId, group_id: u64) Error!void {
        if (group_id == 0) return;
        var cursor = head.*;
        var count: usize = 0;
        while (cursor) |id| {
            const edge = &self.edges[id];
            if (edge.group_id == group_id) return; // Replays are idempotent at capacity.
            count += 1;
            cursor = edge.next_of_slot;
        }
        if (count >= max_groups_per_connection) return error.TooManyGroupMemberships;
        const id = self.free_head orelse return error.TooManyGroupMemberships;
        if (!self.quota.allows(realm)) return error.RealmQuotaExceeded;

        const edge = &self.edges[id];
        self.free_head = edge.next_free;
        self.quota.acquire(realm);
        edge.* = .{ .realm = realm, .group_id = group_id, .slot = slot, .next_of_slot = head.* };
        head.* = id;
        self.table.prepend(realm, group_id, self.edges, id);
    }

    /// A live slot belongs to exactly one realm. Its head is reset on reuse.
    pub fn contains(self: *const GroupIndex, head: ?u32, group_id: u64) bool {
        var cursor = head;
        while (cursor) |id| {
            const edge = &self.edges[id];
            if (edge.group_id == group_id) return true;
            cursor = edge.next_of_slot;
        }
        return false;
    }

    pub fn leave(self: *GroupIndex, head: *?u32, group_id: u64) bool {
        var link = head;
        while (link.*) |id| {
            const edge = &self.edges[id];
            if (edge.group_id == group_id) {
                link.* = edge.next_of_slot;
                self.release(id);
                return true;
            }
            link = &edge.next_of_slot;
        }
        return false;
    }

    pub fn leaveAll(self: *GroupIndex, head: *?u32) void {
        while (head.*) |id| {
            head.* = self.edges[id].next_of_slot;
            self.release(id);
        }
    }

    /// The caller has already unlinked the slot side.
    fn release(self: *GroupIndex, id: u32) void {
        const edge = &self.edges[id];
        self.table.unlink(edge.realm, edge.group_id, self.edges, id);
        self.quota.release(edge.realm);
        edge.* = .{ .next_free = self.free_head };
        self.free_head = id;
    }

    pub fn first(self: *GroupIndex, realm: RealmId, group_id: u64) ?u32 {
        return self.table.first(realm, group_id);
    }

    pub fn nextSlot(self: *const GroupIndex, cursor: *?u32) ?u32 {
        const edge = &self.edges[cursor.* orelse return null];
        cursor.* = edge.next_in_group;
        return edge.slot;
    }
};
