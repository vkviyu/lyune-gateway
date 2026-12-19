//! One bounded anti-entropy exchange. The caller owns UDP, timers and sequence
//! numbers. A page owns its events until the caller encodes the response.
const std = @import("std");
const membership = @import("table.zig");
const NodeId = membership.NodeId;
const codec = @import("codec.zig");

pub const Session = struct {
    peer: NodeId,
    next_id: NodeId = 1,
    deadline: u64,

    // Join starts without a known ID. Pin the first accepted sender and never
    // request the same range twice when pages are delayed or duplicated.
    pub fn accept(self: *Session, sender: NodeId, cursor: NodeId, more: bool, deadline: u64) bool {
        if (self.peer != membership.invalid_node_id and sender != self.peer) return false;
        if (more and cursor <= self.next_id) return false;
        self.peer = sender;
        self.next_id = cursor;
        self.deadline = deadline;
        return true;
    }
};

pub const Page = struct {
    events: [codec.max_events]codec.Event = undefined,
    count: usize = 1,
    next_id: NodeId,
    more: bool = false,

    // The local declaration is first on every page. Sparse slots consume no
    // event space, but the cursor must advance past them.
    pub fn read(table: *const membership.Table, start: NodeId, local: codec.Event) Page {
        var page = Page{ .next_id = start };
        page.events[0] = local;
        while (page.next_id < table.capacity() and page.count < page.events.len) : (page.next_id += 1) {
            const member = table.get(page.next_id) orelse continue;
            page.events[page.count] = .{
                .node_id = member.node_id,
                .status = member.status,
                .incarnation = member.incarnation,
                .address = member.address,
            };
            page.count += 1;
        }
        page.more = page.next_id < table.capacity();
        return page;
    }
};

/// Include dead nodes for partition recovery. A node that left gracefully is excluded.
pub fn choosePeer(table: *const membership.Table, random: std.Random) ?membership.Member {
    var chosen: ?membership.Member = null;
    var seen: usize = 0;
    var it = table.iterator();
    while (it.next()) |member| {
        if (member.status == .left) continue;
        seen += 1;
        if (random.intRangeLessThan(usize, 0, seen) == 0) chosen = member;
    }
    return chosen;
}

test "only the selected peer can advance a join cursor" {
    var session = Session{ .peer = membership.invalid_node_id, .deadline = 100 };
    try std.testing.expect(session.accept(3, 16, true, 150));
    try std.testing.expect(!session.accept(3, 16, true, 200));
    try std.testing.expect(!session.accept(2, 32, true, 250));
    try std.testing.expectEqual(150, session.deadline);
    try std.testing.expectEqual(16, session.next_id);
    try std.testing.expect(session.accept(3, 32, false, 260));
}
