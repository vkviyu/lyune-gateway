//! 协议层模块
//!
//! 定义帧格式、消息类型和编解码逻辑。

// 帧格式
pub const codec = @import("codec.zig");
pub const frame = @import("frame.zig");
pub const framing = @import("framing.zig");

// 不可靠通路（QUIC DATAGRAM）
pub const datagram = @import("datagram.zig");

/// WSS 线格式的固定开销，供配置校验和编解码共享。解析与连接状态留在 wss/。
pub const wss = struct {
    pub const envelope_header_size: usize = 20;
    pub const max_server_header_size: usize = 2 + @sizeOf(u64);
};

// 网关会解析的 Body 结构（准入结果、目标列表）
pub const body = @import("body.zig");

test {
    @import("std").testing.refAllDecls(@This());
}
