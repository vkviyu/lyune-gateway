//! Pure membership ordering and suspicion evidence. The caller checks the
//! sender, node ID and address before consulting these rules.
const std = @import("std");
const membership = @import("table.zig");
const codec = @import("codec.zig");
const Params = @import("params.zig").Params;
const NodeId = membership.NodeId;

pub const Decision = enum { accept, confirm, ignore };

pub fn decide(current: ?membership.Member, event: codec.Event) Decision {
    const known = current orelse return switch (event.status) {
        .alive, .suspect => .accept,
        .dead, .left => .ignore,
    };
    if (event.incarnation < known.incarnation) return .ignore;
    if (event.incarnation > known.incarnation) return .accept;
    if (event.status == .suspect and known.status == .suspect) return .confirm;
    return if (rank(event.status) > rank(known.status)) .accept else .ignore;
}

// At the same incarnation an explicit departure outranks a timeout.
// Do not couple merge semantics to the numeric values in the wire format.
fn rank(status: membership.NodeStatus) u2 {
    return switch (status) {
        .alive => 0,
        .suspect => 1,
        .dead => 2,
        .left => 3,
    };
}

pub const Suspicion = struct {
    deadline: u64,
    confirmations: u8 = 0,
    sources: [Params.max_confirmations]NodeId = undefined,

    /// A fresh incarnation always gets a fresh timer and confirmation set.
    pub fn start(now_ms: u64, timeout_ms: u64, source: NodeId) Suspicion {
        var result = Suspicion{ .deadline = now_ms +| timeout_ms, .confirmations = 1 };
        result.sources[0] = source;
        return result;
    }

    pub fn confirm(self: *Suspicion, source: NodeId, now_ms: u64, timeout_ms: u64, limit: u8) void {
        if (self.confirmations >= limit) return;
        if (std.mem.indexOfScalar(NodeId, self.sources[0..self.confirmations], source) != null) return;
        self.sources[self.confirmations] = source;
        self.confirmations += 1;
        const remaining = @max(@as(u64, 1), timeout_ms / self.confirmations);
        self.deadline = @min(self.deadline, now_ms +| remaining);
    }
};

test "only distinct witnesses can shorten a suspicion deadline" {
    const t = std.testing;
    var suspicion = Suspicion.start(100, 1000, 1);
    suspicion.confirm(1, 110, 1000, 2);
    try t.expectEqual(1100, suspicion.deadline);
    suspicion.confirm(2, 120, 1000, 2);
    try t.expectEqual(620, suspicion.deadline);
    suspicion.confirm(3, 130, 1000, 2);
    try t.expectEqual(620, suspicion.deadline);
    try t.expectEqual(2, suspicion.confirmations);
}

test "newer terminal events advance the incarnation and left wins a same-generation tie" {
    const expect = std.testing.expectEqual;
    var current = membership.Member{
        .node_id = 3,
        .address = @import("../../foundation/mod.zig").net.initIp4(.{ 127, 0, 0, 1 }, 8000),
        .status = .dead,
        .incarnation = 10,
    };
    var event = codec.Event{ .node_id = 3, .status = .dead, .incarnation = 11, .address = current.address };
    try expect(Decision.accept, decide(current, event));
    current.incarnation = 11;
    try expect(Decision.ignore, decide(current, event));
    event.status = .left;
    try expect(Decision.accept, decide(current, event));
    current.status = .left;
    event.status = .dead;
    try expect(Decision.ignore, decide(current, event));
    event.status = .alive;
    try expect(Decision.ignore, decide(current, event));
    event.incarnation += 1;
    try expect(Decision.accept, decide(current, event));
}
