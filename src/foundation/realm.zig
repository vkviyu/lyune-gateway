//! 隔离域（Realm）
//!
//! realm 回答一个问题：**这条连接上的标识属于谁的命名空间。** `dest_id`、路由键
//! `(group, route_key)`、组播组标识都只在一个 realm 内部有意义，跨 realm 同名的两个
//! 标识必须互不可见（设计文档 §12.2）。
//!
//! ## 为什么叫 realm 而不是 tenant
//!
//! tenant 是计费与商务视角的词，而网关不关心谁付钱、谁是客户。realm 取自 Kerberos 与
//! HTTP 认证里的同名概念，含义正是"标识只在其内部唯一的管理边界"——这恰好是网关需要
//! 的语义，且对所有权保持中立：自用部署就是"一个 realm"，不带 SaaS 味道。
//!
//! ## 从哪来
//!
//! 网关在连接准入时按 SNI 选择已配置的 realm，此后应用帧无法改选。
//! SNI 是客户端请求的域名。该域的认证服务决定连接能否绑定业务身份（§12.3）。
//! ## 为什么不直接哈希 SNI 当 id
//!
//! 哈希会在一条安全边界上引入碰撞可能：两个不同域名撞到同一个 id 就是跨 realm 消息
//! 泄露，而且是静默的。显式分配的 id 碰撞概率为零，代价只是多一段配置。

const std = @import("std");

/// 隔离域编号。
///
/// 宽度取 u16（与 `node_id` 一致）：它的基数是"接入方数量"，几百到几千量级。
pub const RealmId = u16;

/// 自用部署（整个网关只有一个隔离域）时的取值。
pub const default_realm: RealmId = 0;

pub const Policy = struct {
    /// true 时未认证连接的数据帧一律拒绝，只放行控制帧。
    required: bool = false,
    /// 认证服务的完整路由键（Group + RouteKey）；null 表示未配置认证服务。
    route: ?@import("../protocol/mod.zig").frame.RouteId = null,
    /// 认证后连接级 online/offline 事件的后端路由；null 表示不发布。
    lifecycle_route: ?@import("../protocol/mod.zig").frame.RouteId = null,
};

/// SNI 和路由目录共用一个发布点。只有写者能追加条目，两个长度都只增不减。
/// 读者看见新域名时，该域名引用的路由已经可见。这里不表示网络连接已就绪。
pub const RoutingPublication = struct {
    pub const Counts = packed struct(u64) { names: u32 = 0, routes: u32 = 0 };

    counts: std.atomic.Value(u64) = .init(0),

    pub fn read(self: ?*const RoutingPublication) Counts {
        const state = self orelse return .{};
        return @bitCast(state.counts.load(.acquire));
    }

    pub fn publish(self: *RoutingPublication, next: Counts) void {
        self.counts.store(@bitCast(next), .release);
    }
};

/// SNI -> realm 与准入策略的只读视图。启动和热加载均由 app/config.zig 批量发布。
///
/// 每条连接只解析一次（握手完成时），不在收包热路径上，因此线性扫描足够——realm 的
/// 数量级是配置规模，不是流量规模。
///
/// ## 为什么是定容 slab + 原子长度
///
/// 新增接入方必须不重启（设计文档 §12.5），所以表要能在运行期追加，而读它的是全部
/// Worker 线程。做法是启动期按容量一次分配好槽位，运行期只填后面的空位：
///
/// - **已登记的部分只读、永不移动、永不释放**，所以正在扫表的读者不可能踩到搬迁或悬垂；
/// - 写者先填好两张表，再用 release 序一起发布长度；读者用 acquire
///   序读长度，因此**读到的长度所覆盖的槽位内容必定已经写完**。
///
/// 这样就不需要锁、不需要 RCU、也不需要回收宽限期——代价是不支持删除。删除也不该支持：
/// 一个还有连接和路由挂着的 realm 没有安全的移除时机，而"上线一个新接入方"只需要追加。
///
/// 只有一个写者（处理 SIGHUP 的那条线程，见 app/reload.zig），所以追加不需要 CAS。
/// `sni` 借用登记簿的字节，那块内存进程生命周期内不释放。
pub const Table = struct {
    /// 定容槽位。已发布的前缀只读。
    slots: []Entry = &.{},
    publication: ?*const RoutingPublication = null,
    /// 仅默认域部署持有策略，固定使用 default_realm，无需分配 SNI 表。
    /// 命名域缺少或未匹配 SNI 时拒绝连接。部署模式在启动后不可更改。
    default_policy: ?Policy = null,

    pub const Entry = struct {
        sni: []const u8 = &.{},
        realm: RealmId = default_realm,
        policy: Policy = .{},
    };

    /// 已登记的条目（只读视图）。
    pub fn entries(self: *const Table) []const Entry {
        return self.slots[0..RoutingPublication.read(self.publication).names];
    }

    /// 客户端只在连接准入时查表，域名按 ASCII 大小写无关精确匹配。
    pub fn match(self: *const Table, sni: ?[]const u8) ?Entry {
        if (self.default_policy) |policy| return .{ .realm = default_realm, .policy = policy };
        const name = sni orelse return null;
        for (self.entries()) |entry| {
            if (std.ascii.eqlIgnoreCase(entry.sni, name)) return entry;
        }
        return null;
    }
};

// ============================================================================
// 测试
// ============================================================================

test "a single-realm deployment needs no SNI entries" {
    const empty = Table{};
    try std.testing.expect(empty.match(null) == null);
    try std.testing.expect(empty.match("unknown") == null);
    const table = Table{ .default_policy = .{} };
    try std.testing.expectEqual(default_realm, table.match("anything.example.com").?.realm);
    // 客户端不发 SNI 也归入默认域。
    try std.testing.expectEqual(default_realm, table.match(null).?.realm);
}

test "registered SNI maps to its own realm" {
    var slots = [_]Table.Entry{
        .{ .sni = "a.gw.example.com", .realm = 7 },
        .{ .sni = "b.gw.example.com", .realm = 9 },
    };
    var publication: RoutingPublication = .{};
    publication.publish(.{ .names = slots.len });
    const table = Table{ .slots = &slots, .publication = &publication };

    try std.testing.expectEqual(@as(RealmId, 7), table.match("a.gw.example.com").?.realm);
    try std.testing.expectEqual(@as(RealmId, 9), table.match("b.gw.example.com").?.realm);
    // 主机名大小写无关：客户端发大写是合法的，不能落进 fallback。
    try std.testing.expectEqual(@as(RealmId, 7), table.match("A.GW.Example.COM").?.realm);
}

test "an unregistered SNI is rejected when there is no fallback" {
    // 失败关闭：多 realm 部署下，来源不明的 SNI 不能静默落进任何人的命名空间。
    var slots = [_]Table.Entry{.{ .sni = "a.gw.example.com", .realm = 7 }};
    var publication: RoutingPublication = .{};
    publication.publish(.{ .names = slots.len });
    const table = Table{ .slots = &slots, .publication = &publication };

    try std.testing.expect(table.match("typo.gw.example.com") == null);
    try std.testing.expect(table.match(null) == null);
    // 子串不算命中：必须整体相等。
    try std.testing.expect(table.match("a.gw.example.co") == null);
    try std.testing.expect(table.match("xa.gw.example.com") == null);
}
