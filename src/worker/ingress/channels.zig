//! 检查通道绑定权限，沿已绑定的通道投递临时消息。

const std = @import("std");

const protocol = @import("../../protocol/mod.zig");
const codec = protocol.codec;
const connection = @import("../connection.zig");
const ConnectionContext = connection.ConnectionContext;
const client_session = @import("../../session/mod.zig");
const SessionHandle = client_session.SessionHandle;
const egress = @import("../egress.zig");
const DataPlane = @import("../data_plane.zig").DataPlane;

/// 收到一个 datagram。
///
/// ## 热路径上没有授权查找
///
/// 组授权在 `bind_channel` 那一刻查过一次（§6.1），之后就塌缩成一次数组下标读取。
/// 剩下的只有一次**准入有效性**判定（`isAdmitted`）——它不是授权查找，而是"这条连接
/// 此刻还算不算在线"，两次加载加一次比较。**不能省**：省了它，一条 token 已过期的
/// 连接就能继续往房间里灌状态包，而它已经开不出任何交换了。
///
/// 吊销准入的路径还必须顺手 `clearChannels`（见 lifecycle.revokeAdmission），否则被踢的连接在
/// 断开前的那段时间里仍然持有通道。
///
/// ## 一切异常都是丢弃 + 计数，绝不关连接
///
/// 不可靠通路上一个坏包不代表对端的编码器坏了（它可能是被中间设备截断的），而关连接
/// 会把一次丢包放大成一次掉线。逐包记日志会在 60Hz × N 个玩家下把磁盘写满，所以
/// 可观测性靠计数器而不是日志。
/// 传输无关的临时消息入口。payload 仍是现有 Lyune datagram frame（channel + bytes）。
pub fn handleEphemeral(self: *DataPlane, session: SessionHandle, data: []const u8) void {
    self.datagrams_in +%= 1;

    const ctx = self.conn_manager.getByHandle(session) orelse {
        self.datagrams_dropped +%= 1;
        return;
    };
    if (ctx.auth_policy.required and !ctx.isAdmitted(self.nowUs())) {
        self.datagrams_dropped +%= 1;
        return;
    }

    const parsed = protocol.datagram.decode(data) catch {
        self.datagrams_dropped +%= 1;
        return;
    };

    // 通道没绑有两种情形：客户端抢跑（绑定请求还在路上），或者绑定已经被吊销。
    // 两者都只该丢这一包。
    const group_id = ctx.channelGroup(parsed.channel) orelse {
        self.datagrams_dropped +%= 1;
        return;
    };

    egress.fanOutUnreliable(self, ctx, group_id, parsed.payload);
}

/// 一次绑定请求的判定结果。
///
/// 把"决定"与"回执"分开是为了让判定可测：回执要往一条真实的 QUIC 连接上写，而绑定
/// **授权**这件事恰恰是最需要用例钉住的部分（放开它就是一次越权）。
pub const BindOutcome = enum {
    bound,
    malformed,
    not_admitted,
    not_a_member,
};

/// `bind_channel`：把一个 datagram 通道绑到一个组播组（设计文档 §6.1）。
///
/// ## 授权判据是"已经是该组的成员"
///
/// 而成员关系只能由后端的 `join_group` 建立（§7.2）。所以网关在这里做的是一次真实的
/// 本地判断，而不是采信客户端的自述——这与 §5.4「客户端无权直接寻址其他客户端」是
/// 一致的：客户端能不可靠地发给这个组，前提是**后端已经把它放进了这个组**。
///
/// 设计文档原先在 §6.1 里还列了绑到 `.peer` 的形态，那一半过不了这道判据：网关对
/// "这个客户端能不能不可靠地寻址那个账号"没有任何本地依据，临时发明一个就正好是
/// §5.4 要防的越权。需要 1:1 不可靠通路时让后端建一个两人组。
///
/// ## 成功的回执是把同一个控制类型回一遍
///
/// 不新增"绑定成功"控制类型：客户端发 `bind_channel`、网关回 `bind_channel`，含义就是
/// "按你说的办了"，而失败走 `gateway_error`。多一个类型就多一处两边都要实现的分支。
pub fn bindChannel(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) void {
    switch (resolveBind(self, ctx, parsed)) {
        .bound => self.replyControl(ctx.session_handle, stream_id, .bind_channel, parsed.body),
        .malformed => {
            std.log.warn("[CHAN] malformed channel binding on stream {}", .{stream_id});
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "malformed channel binding");
        },
        .not_admitted => self.replyControl(ctx.session_handle, stream_id, .gateway_error, "authentication required"),
        .not_a_member => {
            std.log.warn("[CHAN] bind refused, not a member: realm={} stream={}", .{ ctx.realm, stream_id });
            self.replyControl(ctx.session_handle, stream_id, .gateway_error, "not a member of that group");
        },
    }
}

/// 判定并（在通过时）落实一次绑定。
pub fn resolveBind(self: *DataPlane, ctx: *ConnectionContext, parsed: codec.Frame) BindOutcome {
    // 门禁与 `.service` 交换同一道：未认证的连接不该拿到任何投递能力。
    if (ctx.auth_policy.required and !ctx.isAdmitted(self.nowUs())) return .not_admitted;

    const binding = protocol.body.ChannelBinding.decode(parsed.body) catch return .malformed;
    if (!self.conn_manager.isGroupMember(ctx.session_handle, binding.group_id)) return .not_a_member;

    ctx.bindChannel(binding.channel, binding.group_id);
    return .bound;
}

/// `unbind_channel`：解除一个通道的绑定。
///
/// 不校验成员关系，也不校验这个通道当初绑过什么：解绑只会收窄能力，任何时候都安全。
pub fn unbindChannel(self: *DataPlane, ctx: *ConnectionContext, stream_id: u64, parsed: codec.Frame) void {
    const channel = protocol.body.decodeChannel(parsed.body) catch |err| {
        std.log.warn("[CHAN] malformed unbind on stream {}: {}", .{ stream_id, err });
        self.replyControl(ctx.session_handle, stream_id, .gateway_error, "malformed channel number");
        return;
    };
    ctx.unbindChannel(channel);
    self.replyControl(ctx.session_handle, stream_id, .unbind_channel, parsed.body);
}
