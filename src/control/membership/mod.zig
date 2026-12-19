//! 集群成员组件的公开入口。数据面只读取 Table。
//! SWIM 负责状态迁移，Runner 负责时钟与 I/O，Sim 提供确定性测试环境。
const table = @import("table.zig");

pub const NodeId = table.NodeId;
pub const invalid_node_id = table.invalid_node_id;
pub const NodeStatus = table.NodeStatus;
pub const Member = table.Member;
pub const EventListener = table.EventListener;
pub const Table = table.Table;
pub const Params = @import("params.zig").Params;

pub const crypto = @import("crypto.zig");
pub const codec = @import("codec.zig");
pub const swim = @import("swim.zig");
pub const transport = @import("transport.zig");
pub const runner = @import("runner.zig");
pub const sim = @import("sim.zig");

pub const Swim = swim.Swim;
pub const Transport = transport.Transport;

test {
    _ = @import("swim_test.zig");
    @import("std").testing.refAllDecls(@This());
}
