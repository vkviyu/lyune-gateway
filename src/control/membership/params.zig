//! Protocol timing and bounded fan-out. Validate once before starting SWIM.
const codec = @import("codec.zig");

/// SWIM 状态机参数。默认值面向数十个节点的网关集群。
pub const Params = struct {
    pub const max_confirmations = 8;
    pub const max_indirect_probes = 8;

    /// 协议周期：每周期随机探测一个成员。
    protocol_period_ms: u64 = 1000,
    /// 直接 ping 的等待超时；超时后转入间接探测（ping-req）。必须小于协议周期。
    probe_timeout_ms: u64 = 500,
    /// 间接探测时委托的成员数量（SWIM 论文的 k）。
    indirect_probes: u8 = 3,
    /// suspicion 超时倍率：超时 = suspicion_mult × log2ceil(N+1) × protocol_period。
    suspicion_mult: u32 = 4,
    /// gossip 事件重传倍率：每条事件最多搭载 retransmit_mult × log2ceil(N+1) 次。
    retransmit_mult: u32 = 4,
    /// 单条消息最多搭载的 gossip 事件数（约束消息体积在单个 UDP 包内）。
    max_piggyback: u8 = 6,
    /// Lifeguard 本地健康倍率上限；超时会在 1..上限之间动态放大。
    lhm_max_multiplier: u8 = 8,
    /// anti-entropy 全量同步周期；为 0 时关闭定期同步。
    sync_interval_ms: u64 = 30_000,
    /// 动态 suspicion 最多使用多少个独立确认来源缩短超时。
    suspicion_confirmations: u8 = 4,

    /// 参数合法性检查，init 时调用。
    pub fn validate(self: Params) error{InvalidParams}!void {
        if (self.protocol_period_ms == 0) return error.InvalidParams;
        if (self.probe_timeout_ms == 0 or self.probe_timeout_ms >= self.protocol_period_ms) return error.InvalidParams;
        if (self.indirect_probes > max_indirect_probes) return error.InvalidParams;
        if (self.suspicion_mult == 0 or self.retransmit_mult == 0) return error.InvalidParams;
        if (self.max_piggyback == 0 or self.max_piggyback > codec.max_events) return error.InvalidParams;
        if (self.lhm_max_multiplier == 0) return error.InvalidParams;
        if (self.suspicion_confirmations == 0 or self.suspicion_confirmations > max_confirmations) return error.InvalidParams;
    }
};
