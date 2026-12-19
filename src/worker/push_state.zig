//! Worker-local storage for backend-initiated streams. Dispatch code lives in egress.
const std = @import("std");
const protocol = @import("../protocol/mod.zig");
const frame = protocol.frame;
const framing = protocol.framing;
const inflight = @import("inflight.zig");
const push_session = @import("push_session.zig");

/// 单个 Worker 允许的并发后端推送流数量。
///
/// 每条正在重组的推送流都占着一份残帧缓冲（最坏一帧 64KB）。没有上限的话，
/// 一个只发半帧就不管了的后端能把 Worker 的内存吃干。
pub const max_push_streams: usize = 256;

/// 下行出口状态：推送流的重组缓冲 + 投递回报的复用编码缓冲。
///
/// 线程私有，每个 Worker 一份。
pub const Egress = struct {
    allocator: std.mem.Allocator,
    /// 后端主动流的跨轮残帧，按后端流的复合键存。
    ///
    /// 后端接收池按固定大小的槽位切片，一个 64KB 的推送帧会分成几十个分片到达，
    /// 因此下行也需要一份分帧状态——上行那套按客户端流存，这套按后端流存。
    ///
    /// 键里带 transport 实例身份：句柄只在单个实例内唯一，只用句柄做键会让两个后端的
    /// 推送分片被拼进同一份重组缓冲，解出来的是一帧谁都没发过的垃圾。
    pushes: std.AutoHashMap(inflight.StreamKey, framing.Spill),
    /// 投递回报的编码缓冲。
    ///
    /// 启动期一次分配、之后复用：回报最坏是一整帧（8191 个不可达目标），放栈上
    /// 会炸栈，每次现分配又违背运行期零分配。回报是逐个目标增量写进来的，
    /// 因此直接在这块缓冲上就地拼，不需要第二块缓冲和一次拷贝。
    report_buf: []u8,
    /// 进行中的流式推送会话（设计文档 §5.3）。
    sessions: push_session.Table,

    pub fn init(allocator: std.mem.Allocator, worker_id: u8) !Egress {
        const report_buf = try allocator.alloc(u8, frame.DATA_HEADER_SIZE + frame.MAX_BODY_SIZE);
        errdefer allocator.free(report_buf);
        return .{
            .allocator = allocator,
            .pushes = std.AutoHashMap(inflight.StreamKey, framing.Spill).init(allocator),
            .report_buf = report_buf,
            .sessions = try push_session.Table.init(allocator, worker_id),
        };
    }

    pub fn deinit(self: *Egress) void {
        var it = self.pushes.valueIterator();
        while (it.next()) |spill| spill.deinit(self.allocator);
        self.pushes.deinit();
        self.allocator.free(self.report_buf);
        self.sessions.deinit();
    }

    /// 丢弃一条推送流的重组状态。
    pub fn dropPush(self: *Egress, key: inflight.StreamKey) void {
        if (self.pushes.fetchRemove(key)) |removed| {
            var spill = removed.value;
            spill.deinit(self.allocator);
        }
    }
};
