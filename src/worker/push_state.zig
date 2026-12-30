//! Worker-local storage for backend-initiated streams. Dispatch code lives in egress.
const std = @import("std");
const protocol = @import("../protocol/mod.zig");
const frame = protocol.frame;
const PushBuffers = @import("frame_buffers.zig").PushBuffers;
const StreamKey = @import("inflight.zig").StreamKey;
const push_session = @import("push_session.zig");

/// 下行出口状态：推送流的重组缓冲 + 投递回报的复用编码缓冲。
///
/// 线程私有，每个 Worker 一份。
pub const Egress = struct {
    pub const max_waiting_fin = 256;

    allocator: std.mem.Allocator,
    /// 每个 Worker 最多为 256 条后端流保留跨回调的残帧。
    pushes: PushBuffers,
    /// 应用 EOF 先于传输 FIN 到达。不再接收新帧，也不能 reset 刚刚写出的回报。
    /// 独立计数，避免挤占残帧额度。
    waiting_fin: std.array_hash_map.Auto(StreamKey, u64) = .empty,
    /// 投递回报的编码缓冲。
    ///
    /// 启动期一次分配、之后复用：回报最坏是一整帧（8191 个不可达目标），放栈上
    /// 会炸栈，每次现分配又违背运行期零分配。回报是逐个目标增量写进来的，
    /// 因此直接在这块缓冲上就地拼，不需要第二块缓冲和一次拷贝。
    report_buf: []u8,
    /// 用节点编号索引。发送时遍历目标并记录实际受理结果，两块内存不能重叠。
    /// 只在本次同步扇出期间借给 RouteSet，流式投递在 Session 中保留自己的流句柄。
    target_nodes: std.DynamicBitSetUnmanaged,
    accepted_nodes: std.DynamicBitSetUnmanaged,
    /// 进行中的流式推送会话（设计文档 §5.3）。
    sessions: push_session.Table,

    pub fn init(allocator: std.mem.Allocator, worker_id: u8, max_nodes: u16) !Egress {
        const report_buf = try allocator.alloc(u8, frame.DATA_HEADER_SIZE + frame.MAX_BODY_SIZE);
        errdefer allocator.free(report_buf);
        var targets = try std.DynamicBitSetUnmanaged.initEmpty(allocator, max_nodes);
        errdefer targets.deinit(allocator);
        var accepted = try std.DynamicBitSetUnmanaged.initEmpty(allocator, max_nodes);
        errdefer accepted.deinit(allocator);
        return .{
            .allocator = allocator,
            .pushes = .{ .allocator = allocator },
            .report_buf = report_buf,
            .target_nodes = targets,
            .accepted_nodes = accepted,
            .sessions = try push_session.Table.init(allocator, worker_id),
        };
    }

    /// 先保留标记，再交付尾帧。表满时拒绝这条流，不影响 EOF 与 FIN 对齐的流。
    pub fn awaitFin(self: *Egress, key: StreamKey, now: u64) !void {
        if (self.waiting_fin.count() >= max_waiting_fin) return error.TooManyPendingFin;
        try self.waiting_fin.putNoClobber(self.allocator, key, now);
    }

    pub fn deinit(self: *Egress) void {
        self.pushes.deinit();
        self.waiting_fin.deinit(self.allocator);
        self.allocator.free(self.report_buf);
        self.target_nodes.deinit(self.allocator);
        self.accepted_nodes.deinit(self.allocator);
        self.sessions.deinit();
    }
};

test "egress rolls back partially allocated routing and stream storage" {
    const Case = struct {
        fn run(allocator: std.mem.Allocator) !void {
            var egress = try Egress.init(allocator, 0, 2048);
            defer egress.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
