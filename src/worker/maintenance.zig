//! Bounded, worker-local housekeeping. Independent cursors prevent a busy
//! admission scan from starving lease refreshes or redirecting a whole node at once.
const std = @import("std");
const DataPlane = @import("data_plane.zig").DataPlane;
const auth = @import("auth.zig");
const lifecycle = @import("lifecycle.zig");

const scan_budget = 16;
pub const Maintenance = struct {
    rehome_cursor: usize = 0,
    admission_cursor: usize = 0,
    lifecycle_cursor: usize = 0,

    pub fn tick(self: *Maintenance, plane: *DataPlane, now: u64) void {
        const nodes = plane.coordinator.nodeSnapshot(plane.placement.scratch);
        plane.placement.update(nodes, now);
        self.expireAdmissions(plane, now);
        self.refreshLifecycleLeases(plane, now);
        self.rehomeDrifted(plane);
    }

    /// 把漂移到错位置的连接赶回它的 home（设计文档 §8.5 的第三道）。
    ///
    /// 认证时判一次不够：连接是长寿的（IM 客户端挂几小时很正常），而它的 home 会因为
    /// **别人**扩容而漂走。有时限的双查覆盖不了这种情况——窗口一过，这条连接就永久
    /// 收不到推送，而且没有任何报错提示。所以必须让函数与现实重新对齐。
    ///
    /// 三条前置判断都不是可选的：
    /// - 广播策略下人人都是 home，"漂移"这个概念不存在；
    /// - 双查窗口内新旧两个位置都合法，此时赶人只会让客户端在两个节点之间来回弹；
    /// - 每轮限额，否则加一个节点会让 1/N 的连接同时重连，那是自己造的雪崩。
    fn rehomeDrifted(self: *Maintenance, plane: *DataPlane) void {
        if (plane.placement.view.strategy != .affinity) return;
        if (plane.placement.view.prev_nodes.len != 0) return;

        var checked: usize = 0;
        var moved: usize = 0;
        while (checked < scan_budget) : (checked += 1) {
            const live = plane.conn_manager.nextLive(self.rehome_cursor) orelse {
                // 扫完一圈，下一轮从头再来。
                self.rehome_cursor = 0;
                break;
            };
            self.rehome_cursor = live.index + 1;

            const ctx = live.ctx;
            // 对等节点的连接不参与选址：它是集群内部链路，没有 dest_id 也没有 home。
            if (ctx.peer_node) continue;
            // 还没绑定标识的连接无从判断该在哪——它也还收不到推送。
            if (ctx.dest_id == 0) continue;
            if (plane.placement.view.isHomeNode(ctx.realm, ctx.dest_id)) continue;
            if (auth.redirectToHome(plane, ctx, ctx.dest_id, null)) moved += 1;
        }

        if (moved != 0) {
            std.log.info("[PLACE] re-homed {} drifted connection(s)", .{moved});
        }
    }

    /// 分批吊销已经超过认证 TTL 的连接。QUIC 连接保持打开，客户端可以原地重新认证；
    /// 但过期以后不再可寻址，也不能继续发送业务流或 datagram。
    fn expireAdmissions(self: *Maintenance, plane: *DataPlane, now: u64) void {
        var checked: usize = 0;
        while (checked < scan_budget) : (checked += 1) {
            const live = plane.conn_manager.nextLive(self.admission_cursor) orelse {
                self.admission_cursor = 0;
                return;
            };
            self.admission_cursor = live.index + 1;
            const ctx = live.ctx;
            if (ctx.peer_node or !ctx.authenticated or ctx.auth_expires_at == 0) continue;
            if (now < ctx.auth_expires_at) continue;
            lifecycle.revokeAdmission(plane, ctx, .admission_expired);
        }
    }

    /// 分批刷新连接级在线租约。与 TTL 巡检使用独立游标，避免连接数很大时两类扫描
    /// 互相改变进度；每 tick 固定预算，刷新成本不会形成事件循环长尾。
    fn refreshLifecycleLeases(self: *Maintenance, plane: *DataPlane, now: u64) void {
        var checked: usize = 0;
        while (checked < scan_budget) : (checked += 1) {
            const live = plane.conn_manager.nextLive(self.lifecycle_cursor) orelse {
                self.lifecycle_cursor = 0;
                return;
            };
            self.lifecycle_cursor = live.index + 1;
            if (live.ctx.peer_node) continue;
            lifecycle.refreshOnline(plane, live.ctx, now);
        }
    }
};
