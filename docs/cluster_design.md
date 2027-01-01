# Lyune Gateway 分布式集群设计文档

> 状态：核心代码闭环已完成。§10.2 第 1–7 步均已落地：SWIM + anti-entropy +
> Lifeguard、HMAC 双密钥、真实 UDP runner，以及 membership、CID、forward tunnel 三套 v1
> 线路格式和 reuseport 分类、Coordinator/start-drain-stop 运行时装配。现有测试覆盖确定性分区愈合、
> 真实双节点 gossip 和真实 UDP 隧道注入。[Linux 实机验证](validation.md#linux-实机验证)覆盖了四 Worker cBPF 分流与同机多进程恢复。跨主机故障注入和长期运行仍待执行。
>
> 本文档是多节点集群能力的设计与实现说明，覆盖架构决策、协议细节、故障模型、测试策略与实施状态。

## 1. 目标与非目标

### 1.1 目标

- **不依赖任何外部中间件**（etcd / ZooKeeper / Redis / Consul）实现多节点分布式：集群能力全部内嵌进网关二进制。
- **数据面零共享状态**：正常流量的性能上界等于单机性能上界，分布式不付常态代价。
- **故障域隔离**：任何集群组件故障（gossip 分区、节点宕机）只影响局部路径，不产生集群级雪崩。
- 支持 **direct（DNS/客户端侧分流）**、**anycast/ECMP** 与 **L4 LB 后置** 三种部署模型，默认按 direct 设计。

### 1.2 非目标（明确不做）

| 不做的事                             | 理由                                                                                                                                    |
| ------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------- |
| 内嵌 Raft / 任何强一致共识           | 本架构中不存在需要强一致的状态：连接归属被 CID 编码消灭，node_id 静态配置，路由元数据允许最终一致                                       |
| 连接级状态复制                       | 节点宕机时其连接直接断开、客户端重连即可；复制 QUIC 连接状态（TLS 密钥、拥塞状态、流状态）的成本远超收益，Cloudflare 等生产系统同样不做 |
| 中心注册表 / 每连接查询外部存储      | 每包/每连接一次网络 RTT，是数量级的性能退化，也违背零外部依赖目标                                                                       |
| 跨节点复制/透明迁移存量连接状态       | 需要迁移 TLS 密钥、包号、ACK、流控与拥塞状态，收益远低于复杂度；使用 redirect + 客户端重连完成重新归位，见 §11                          |

## 2. 设计原则：把分布式问题压缩到只剩成员发现

第一性原理拆解：一个 QUIC 网关集群到底需要共享什么状态？

| 状态                                 | 一致性需求 | 本设计的处理方式                                                       |
| ------------------------------------ | ---------- | ---------------------------------------------------------------------- |
| 连接归属（哪个节点/Worker 拥有连接） | —          | **CID 编码消灭**：归属信息编进 CID，任何节点 O(1) 本地判定，无共享状态 |
| 成员与故障检测                       | 最终一致   | SWIM gossip（§5），去中心、无单点                                      |
| 路由/配置元数据                      | 最终一致   | 版本号 + 随 gossip 传播（后续演进项）                                  |
| 连接级会话状态                       | —          | **不复制**（见 §1.2）                                                  |

这是整个设计的核心：**唯一需要协调的只有"成员视图"这一件最终一致的小状态**。
它与单机 Thread-per-Core 模型的哲学一脉相承——单机上 CID 编码 worker_id 实现零锁分发，
集群上 CID 编码 node_id 实现零协调路由；`io/handoff.zig` 的本地交接器处理内核误分流，
节点间转发隧道处理集群误分流，是同一抽象在两个层级的实例。

## 3. 总体架构

```
                        客户端（连接 VIP / anycast 地址）
                                     │
                    ECMP / anycast 路由（可能重哈希漂移）
                     ┌───────────────┼───────────────┐
                     ▼               ▼               ▼
               ┌──────────┐    ┌──────────┐    ┌──────────┐
               │  Node A  │    │  Node B  │    │  Node C  │
               │          │    │          │    │          │
               │ 解析 CID ├───►│ 解析 CID │    │          │
               │ node=B?  │转发│ node=B ✓ │    │          │
               │ 查成员表 │隧道│ 交给     │    │          │
               │          │    │ Worker n │    │          │
               └────┬─────┘    └────┬─────┘    └────┬─────┘
                    │               │               │
                    └───── SWIM gossip 全互联 ──────┘
                    （成员发现 / 故障检测 / 最终一致）
```

三个新组件：

1. **成员管理**（`src/control/membership/`）：SWIM 协议维护 `node_id → (gossip 地址, 状态)` 的最终一致视图；
2. **CID v1**（`src/io/cid.zig`）：在 CID 中编码 node_id，包到达任意节点即可 O(1) 判定归属；
3. **节点间转发隧道**（`src/io/forward.zig`）：使用成员地址的 IP 与集群统一的 `forward_port` 组合目标，封装原始客户端地址后转发给归属节点。

## 4. CID v1 布局

### 4.1 布局

CID v1 的当前候选格式固定为 12 字节。项目尚未发布，因此这里不是对外兼容承诺。QUIC 允许 0–20 字节 CID；短头包不携带 CID 长度，
因此整个集群必须统一使用该长度和版本：

```
┌───────┬───────┬─────────┬──────────────┬─────────┬───────────────────┐
│ 'L'   │ 'Y'   │ version │ node_id (2B) │ worker  │ entropy (6 bytes) │
│ byte0 │ byte1 │ byte2=1 │ byte 3..4    │ byte 5  │ byte 6..11        │
└───────┴───────┴─────────┴──────────────┴─────────┴───────────────────┘
```

- `node_id`：u16 大端，静态配置分配（见 §4.2），0 保留为非法值；
- `worker`：供 reuseport BPF 与本地分发使用，固定在 byte 5；
- `entropy`：6 字节随机熵，用于降低同一 Worker 高连接数下的 CID 碰撞概率。

解码逻辑分层：

```
workerId(cid)   —— 本地路径：魔数/版本/长度校验后取 worker 字节（BPF 与用户态共用语义）
nodeId(cid)     —— 集群路径：同上校验后取 node_id；非本节点签发 → 查成员表决定转发或回退
```

任何校验不通过（外部 CID、握手期 Initial 包、未知版本或错误长度）→ 返回 null，回退到本地处理。

### 4.2 node_id 分配

**静态配置**，即 `runtime.node_id`（当前实现为 u16，见 §9 配置）。
理由：网关节点是运维显式部署的（不是弹性容器随意伸缩到数千个），静态分配即可；
这是本设计能砍掉 Raft 的前提之一——不引入"动态 id 分配"这个唯一需要强一致的需求。
节点启动时通过 gossip 广播自己的 `node_id → advertise_address` 绑定；
若从已通过 HMAC 认证的消息中发现本节点 ID 来自其他地址，或已有成员 ID 被绑定到不同地址，进程立即 fail-fast 退出并记录冲突。静态 node_id 绑定不允许运行期漂移。

### 4.3 版本策略

当前 12 字节布局是候选首发格式，线路标识为 `version = 1`，不存在需要兼容的旧 CID。
解码器和 reuseport 分类器都严格拒绝其他版本；正式发布前仍可破坏性调整，届时同步更新版本、实现与文档。发布后若出现不兼容布局，再递增版本并单独设计升级策略。

## 5. 成员管理：SWIM 协议

### 5.1 对上接口：MembershipView

上层（转发隧道、drain 逻辑、未来的路由元数据传播）只依赖 `membership.Table` 的读侧 API，不感知 SWIM 协议细节：

```zig
pub const Member = struct {
    node_id: u16,
    address: net.Address, // advertise gossip 地址；转发时保留 IP 并替换为 forward_port
    status: NodeStatus,
    incarnation: u32,
};

pub const Table = struct {
    /// 转发热路径按 node_id 获取一致性快照；未知节点返回 null。
    pub fn lookup(self: *const Table, node_id: u16) ?Member
    /// 诊断/管理路径生成全量快照；调用方释放返回切片。
    pub fn snapshot(self: *const Table, allocator) ![]Member
};
```

SWIM 将成员变化写入成员表，Worker 从表中刷新选址快照。[Table](../src/control/membership/table.zig) 按 `node_id` 直接索引固定容量槽位。SWIM 线程是唯一写者，`get` 与 `iterator` 仅供它使用。数据面用 `lookup` 并发读取，版本号 0 表示未使用，奇数表示更新中。各载荷字和版本号都以原子操作读写。只有前后两次读到同一个非零偶数版本，读者才用本地副本重建地址和状态。`snapshot` 逐槽读取，不保证所有节点来自同一时刻。

### 5.2 协议核心（SWIM 2002 论文状态机）

**探测循环**（每个协议周期 `protocol_period`，默认 1s）：

1. 随机选一个成员 M，发 `ping`，等待 `ack`（超时 `probe_timeout`，默认 500ms × LHM，见 §5.3）；
2. 超时未收到 → 随机选 `indirect_probes`（默认 3）个其他成员发 `ping-req(M)`，请它们代为探测；
3. 全部失败 → 将 M 标记为 `suspect`，随 gossip 传播；
4. `suspect` 状态持续 `suspicion_timeout`（默认 `protocol_period × log(N) × 倍率`）后仍无反驳 → 标记 `dead`。

**代次与反驳**。静态种子的 `incarnation` 为 0。启用认证的节点每次启动时从 2 到 2³¹ − 1 随机选取初值。收到同代的怀疑、判死或退出声明后，仍在运行的节点递增一次并广播 `alive`。若其他成员保留的旧值更高，重新加入的节点采用该值加二。加法在 32 位上限饱和。合并时先比较代次，同代再比较状态，优先级为
`left > dead > suspect > alive`。主动离开优先于同一代次的超时判死。新的 suspect 代次独立计算超时和确认来源，同一来源不能重复缩短超时。实现见 [events.zig](../src/control/membership/events.zig) 和 [状态机测试](../src/control/membership/swim_test.zig)。

**信息传播（piggyback gossip）**。常规成员变更搭载在 ping/ack 消息尾部，
每条事件最多重传 `retransmit_mult × log(N)` 次。消息编码复用 `protocol/codec.zig` 的风格，
定长头 + TLV 事件列表，单包不超过 1400 字节（避免分片）。

**anti-entropy 全量同步**：每 `sync_interval`（默认 30s）随机选一个成员，通过带游标和
`more` 标志的多片 UDP 响应交换全量状态，兜底 gossip 丢消息导致的视图永久分叉。同步对象
可包含 dead 成员，使网络分区愈合后双方能够重新接触并通过更高 incarnation 收敛。

**加入与退出**：

- 加入：新节点向 `config.cluster.seeds` 静态种子列表逐个发 join，任一成功即拿到全量视图；
- 优雅退出：drain 开始时广播 `left`（区别于 `dead`，不触发 suspicion 流程），见 §7。

### 5.3 Lifeguard 扩展（生产级必需）

直接采纳 HashiCorp Lifeguard 论文的三个机制，解决"自己卡顿却怀疑别人"的误判风暴：

1. **Local Health Multiplier (LHM)**：本地探测失败/被人怀疑时增加自身健康计数，
   按计数放大自己的探测超时与 suspicion 超时（最大 8 倍），卡顿节点自动"少说话、多等待"；
2. **Buddy System**：探测 M 时优先把"M 被怀疑"的消息直接告诉 M，加速反驳；
3. **Dynamic Suspicion Timeout**：收到越多独立来源的 suspect 确认，suspicion 超时越短。

### 5.4 传输与安全

- membership v1 跑在独立 UDP socket（`advertise_address` 端口），不与 QUIC 数据面混用；
- 所有 gossip 消息带 **HMAC-SHA256 认证**（集群预共享密钥 `config.cluster.secret`），
  防止外部伪造成员消息把流量引向恶意节点；发送只使用 current secret，接收依次验证
  current/previous secret，支持不中断轮换；
- 协议线程按逻辑发送节点分别记录最近 128 个已接收报文标签。窗口按需分配，每个节点约 4 KiB。启动时探测序号取自进程随机种子，ACK 仍复用请求序号。窗口不跨接收进程重启保存；
- 不加密消息体（成员列表不是机密），只认证完整性；共享密钥不提供集群内部节点之间的隔离。

### 5.5 运行位置

gossip 协议线程独立于 Worker（协议状态机单线程执行，负载与数据面无关），
归 `Coordinator` 持有与生命周期管理，与现有 `NodeState` 状态机集成：
停机时第一个 Worker 向 SWIM 线程请求一次 `left` 广播。SWIM 向每个尚未标记为 `left` 的已知成员直接发送带退出事件的报文。直接通知独立于后续 gossip 的重传次数。其他 Worker 轮询同一结果，等待期间仍处理 I/O。首次发送结束后，全节点进入 `draining`。发送失败或 2 秒内未完成时记录警告并继续本地排空，此时其他节点可能需要通过故障检测收敛。

## 6. 迷路包转发隧道

### 6.1 何时发生

正常情况下客户端的包经 ECMP/anycast 到达签发 CID 的节点，零转发。迷路只发生在：

- ECMP 重哈希（路由器增删下一跳、链路抖动）；
- 客户端网络迁移（WiFi ↔ 蜂窝，QUIC connection migration，源五元组变化）；
- 节点扩缩容导致的 anycast 收敛期。

这些都是**低频事件**，转发路径只需正确，不在关键性能预算内（但实现仍是 O(1) 查表 + 一次 sendmsg）。

### 6.2 隧道协议

节点间使用独立的非阻塞 UDP socket（`forward_port`，与 gossip 端口隔离），forward tunnel v1 封装格式：

```
magic(2) | version(1) | target_worker_id(1) | address_family(1) | client_port(2)
| payload_len(2) | source_node_id(2) | target_node_id(2) | session_id(8)
| sequence(8) | kind(1) | source_worker_id(1) | reserved(1)
| client_ip(4/16) | 原始 QUIC 包 | HMAC-SHA256(32)
```

- `kind=request`：入口节点把误投递的客户端包注入 CID owner Worker；
- `kind=response`：owner 把响应注入原入口 Worker，由其服务 socket 发往客户端/LB；
- HMAC 覆盖方向、节点/Worker 身份、会话、序号、客户端地址和原始负载，接收同样支持 current/previous 双密钥；
- `target_node_id` 必须等于本节点，避免合法报文被反射到错误节点；
- 每个发送进程使用随机 `session_id` 和原子递增 `sequence`，接收端按源节点/会话维护
  固定容量的 64 包滑动窗口，允许 UDP 小范围乱序并拒绝重复与过旧数据报；
- 不做可靠传输：丢失交给 QUIC 自身的丢包恢复处理。

### 6.3 回包路径与部署模型

通过 `cluster.deployment_mode` 选择三种部署模型。模式本身回答两个能力问题——
是否可能收到不属于本节点的报文、响应是否必须经原入口回流——由 `DeploymentMode`
的穷尽 switch 统一给出，避免散落的模式判断漏改：

- **`direct`（默认）**：客户端直连特定节点，来自 DNS 多 A 记录、客户端侧负载均衡或单节点部署。
  客户端记住的是节点自身地址，迁移后目的地址不变，报文永远到同一节点，因此不会错投；
  这种模式下连 forward 隧道的 socket 与接收线程都不会创建；
- **`anycast`**：所有节点绑定同一 VIP（BGP anycast 或机房内 ECMP），归属节点直接以 VIP 为源回包；
  需要跨节点转发纠正错投，但不分配回程表，单向转发、回程直达；
- **`l4_lb`**：入口 Worker 转发请求前记录 `(client address → owner node/Worker)` 授权；owner Worker
  记录 `(client address → ingress node/Worker)` 回程路径。picoquic 的响应命中该路径后封装为 `response`
  回到入口 Worker，再由原 QUIC 服务 socket 发给客户端/LB。

`cluster.enabled=false` 时不创建 forward 隧道，只能搭配 `direct`；配成 `anycast` 或 `l4_lb`
会在 `validate()` 中被拒绝，而不是静默忽略 —— 否则运维会以为回程已启用。

`l4_lb` 的两张表均为 Worker 本地、有界且启动时预分配，默认每 Worker 4096 项；每个已认证 request 刷新时间，
response 不延长授权。查询时立即删除并拒绝超过 `listeners.quic.idle_timeout_ms` 的记录，恰好到达超时时间仍然有效。
更新已有地址和有空位时插入新地址都无需扫描。满表插入新地址时最多遍历一次，优先回收最多 64 条过期记录。没有过期项时才淘汰最旧项。
每张表累计删除达到本表容量时原地整理一次哈希表，避免持续切换地址令未命中查询退化成全表探测。入口只接受与已有授权中
owner 节点和 Worker 完全匹配的响应，未建立路径的 response 不会被当作任意 UDP 发包请求。实现见
`src/reactor/return_path.zig`。

### 6.4 决策表

包到达节点 X，解析 CID 后：

| CID 解析结果             | 成员表状态       | 动作                                                            |
| ------------------------ | ---------------- | --------------------------------------------------------------- |
| 本节点签发               | —                | 现有路径（BPF/worker 分发），零变化                             |
| 他节点 N 签发            | N alive/suspect  | 封装转发给 N                                                    |
| 他节点 N 签发            | N dead/left/未知 | 按无效连接处理：丢弃，或有条件回 Stateless Reset 加速客户端重连 |
| 非本集群 CID（校验失败） | —                | 回退本地处理（握手 Initial 包等），现行为                       |

suspect 状态仍然转发（宁可多转一跳，不误杀活节点的连接）。

### Peer 容量与预热

启用 Peer 监听时，每个 Worker 的入站和出站各有 [64 条链路](../src/foundation/config.zig) 的预算。客户端的 `listeners.quic.max_connections` 只限制业务接入。Peer 不占客户端槽位或默认 realm 会话配额，不签发业务令牌。对端被强制终止时，旧入站连接可能保留到 QUIC 空闲超时。槽位耗尽时拒绝新连接，等待释放后重试，不驱逐在用链路。

[出站 Peer](../src/worker/peer_link.zig) 在 Initial 的目标 CID 中写入对端节点号、本机 Worker 编号和随机尾部，优先与对端同编号的 Worker 建连。[Peer 监听器](../src/reactor/server.zig) 收到长包头时，仅在 CID 指向本节点且 Worker 编号有效时按提示在本机交接。越界或没有提示时由收包 Worker 处理。提示不参与身份认证、跨节点转发和回程授权。两端 Worker 数量不同时，接收侧可能分布不均。

出站链路由维护任务按成员视图轮转，每轮最多预热一个新节点。已有链路和退避中的槽位达到有效容量的一半时停止主动预热，保留按需建连的空间。停机请求后停止新增拨号。未就绪时仍拒绝当前消息，业务层可按投递回报决定补偿。

出站端在 mTLS 握手后读取服务端签发的 CID，核对实际节点号与目标节点号。无法识别或不一致时关闭连接并按原退避策略重试，可避免错误路由将广播送回本机。此检查只用于发现连错节点，集群准入仍由双向证书验证决定。

出站 Peer 确认目标后按协商的 QUIC 空闲超时保活。节点不再可转发时停止保活，已有流仍可排空。代次增加一次时保留连接，跳过一个或多个代次时主动重拨。此规则也适用于代次仍为 0 的旧版节点，以便逐台升级。旧流不能写入新连接，也不会自动重放。

代次跳变只能提示重启。错过多次反驳也可能触发重拨，随机初值也不能保证两次启动必然可区分。业务仍需处理连接尚未就绪和传输中断。

## 7. 优雅下线（drain）与故障模型

### 7.1 drain 流程

1. 各 Worker 在维护到期的那一轮事件循环返回后通过 `pollShutdown` 轮询 [Coordinator.pollDrain](../src/control/coordinator.zig)。启用 SWIM 时，所有 Worker 共用一次 `left` 广播请求。等待期间继续处理 I/O。
2. 首轮发送完成、失败或 2 秒超时后，节点进入排空状态并停止新连接准入。发送失败或超时会记录警告。广播完成也不保证其他节点的成员视图已收敛。
3. 每个 [Worker](../src/worker/worker.zig) 继续处理存量连接，包括转发到达的包。按预算扫描一轮连接，在其他 `alive` 节点中通过 HRW 选出目标，按接入类型发送一次 `redirect` 提示。未绑定用户、没有可用目标或端口时跳过。发送提示不会主动关闭连接。客户端清空或经过 `min(idle_timeout_ms, 60000)` 毫秒后，该 Worker 停止事件循环。
4. Worker 退出后，进程收尾路径可用 `beginDrain()` 补做尚未启动的排空，再调用 `stop()` 停止集群服务。

### 7.2 故障爆炸半径分析

本设计的每种故障模式与影响范围（这是"非玩具"的核心论证）：

| 故障                     | 影响                                                                    | 不影响                       |
| ------------------------ | ----------------------------------------------------------------------- | ---------------------------- |
| 节点宕机                 | 该节点的连接断开，客户端重连落到活节点                                  | 其他节点的所有连接           |
| gossip 误判（误标 dead） | 该节点的迷路包被丢弃 → 个别连接退化为重连；Lifeguard + 反驳机制使其自愈 | 该节点自身持有的连接照常服务 |
| gossip 分区              | 分区两侧互相标 dead，跨区迷路包丢失 → 退化为重连                        | 各节点本地连接照常服务       |
| 转发隧道丢包             | 单个包丢失，QUIC 重传恢复                                               | 一切                         |
| 种子节点全挂             | 新节点无法加入集群（存量集群照常运行）                                  | 存量一切                     |

**所有故障的最坏后果都是"某些连接退化为重连"，不存在数据损坏、脑裂、级联失败。**
这是选择最终一致成员协议而非共识协议的结构性收益：协议实现的 bug 爆炸半径同样被限制在这个等级。

## 8. 测试策略：确定性模拟测试

这是从"能跑"到"生产可用"的分界线，与协议实现同步开发，不允许事后补。

### 8.1 网络抽象

SWIM 状态机不做 I/O：输入是消息和单调时钟，输出是待发送数据报。生产 runner 使用真实
非阻塞 UDP socket；测试网络是**内存模拟器**：单线程、虚拟时钟、固定随机种子，可注入
丢包率、延迟分布、消息乱序和双向分区。

转发隧道分为纯 codec 与 UDP `Tunnel`：codec 单测覆盖 IPv4/IPv6、HMAC、篡改和边界；
运行时测试使用真实 loopback UDP socket，验证解封后确实进入 owner Worker 的有界队列。

### 8.2 不变量检查（每轮模拟后断言）

1. **不误杀**：始终响应探测的节点，最终不会停留在 dead 状态（允许瞬时 suspect）；
2. **最终发现**：真正死掉的节点，在分区愈合后 `suspicion_timeout + 传播时间` 内被全员标记 dead；
3. **incarnation 单调**：任何成员视图中同一节点的 incarnation 不回退；
4. **视图收敛**：注入停止后，所有存活节点的成员视图在有限周期内逐项一致；
5. **无幽灵**：left 的节点不会被复活为 alive（除非真的重新 join）。

当前固定种子模拟覆盖分区、愈合、anti-entropy、Lifeguard 和 incarnation 反驳；后续发布验证应
增加 1 万+ 轮随机场景，任一失败可用种子精确复现。转发隧道则已通过真实 loopback 测试
验证“认证包最终到达归属 Worker 或被有据可查地丢弃”。

### 8.3 其他测试

- 消息编解码 fuzz（畸形包不崩溃、不越界）；
- HMAC 认证失败路径（篡改包被静默丢弃并计数）;
- 多进程真实网络 soak 测试（tests/ 下集成测试，3–5 节点跑数小时,配合 tc netem 注入真实丢包）。

## 9. 配置变更

`config.cluster` 段扩展（对应 `foundation/config.zig` 与 `app/config.zig` 的装配）：

配置文件使用 JSON；集群段的最小形状如下：

```json
{
  "runtime": { "node_id": 1 },
  "cluster": {
    "enabled": true,
    "advertise_host": "10.0.0.1",
    "advertise_port": 7946,
    "forward_port": 7947,
    "deployment_mode": "anycast",
    "return_path_capacity": 4096,
    "handoff_queue_capacity": 256,
    "secret": "<至少 16 字节的 PSK>",
    "previous_secret": "",
    "max_nodes": 1024,
    "seeds": [{ "node_id": 2, "host": "10.0.0.2", "port": 7946 }]
  }
}
```

`enabled=false` 时不会创建 gossip/forward socket 或线程，CID 仍使用本机 node_id；
membership、CID 与 forward tunnel 的 v1
标识是源码中的线路格式常量，不是运行时配置字段。启用集群时 `secret` 至少 16 字节，
`forward_port` 必须与 `advertise_port` 不同。`deployment_mode` 可取 `direct`、`anycast`
或 `l4_lb`；`enabled=false` 只能搭配 `direct`，其余组合在启动校验时被拒绝。
`l4_lb` 按每 Worker 的 `return_path_capacity` 预分配两张回程表。`previous_secret` 只用于入站轮换窗口。
每个 seed 的 `node_id` 必须唯一且不同于本节点。所有节点编号都满足 `1 ≤ node_id < cluster.max_nodes`。默认容量为 1,024，使用编号 1,500 时可将各节点的 `max_nodes` 统一设为 2,048。

`cluster.max_nodes` 同时决定成员表、选址快照和[跨节点投递位图](../src/worker/delivery/routes.zig)的容量。每个 Worker 在启动时分配两张位图，一张记录候选节点，一张记录实际接受 OPEN 的节点。握手未完成的节点不会出现在受理结果里。投递结束后位图可以复用，流式推送另存已经打开的流句柄。

节点编号范围与并发限制独立。[PeerLinks](../src/worker/peer_link.zig) 每个 Worker 默认最多保留 64 条对等链路，[单次流式推送](../src/worker/push_session.zig) 最多保留 8 个远端节点的流。调大 `max_nodes` 不会增加这两个上限。

Peer 收到 STOP 后立即重置该流的发送方向。迟到的 DATA 写入失败只淘汰这条流，连接仍就绪时其他推送可以继续。接收端对静默满 60 秒的流式推送回收输入、残帧及下游会话。一次性投递若与传输 FIN 同批到达，无需登记。若单独等待 FIN，就与流式推送共用每连接 64 个输入位置，位置不足时在投递前拒绝。维护回调结束后，Worker 检查 Peer 监听器是否有待发送的终止信号。

## 10. 模块划分与实施顺序

### 10.1 代码布局

```
src/control/
  coordinator.zig          # 现有；新增持有 Membership，drain 集成 left 广播
  membership/
    mod.zig                # MembershipView 接口 + 事件定义
    swim.zig               # SWIM 状态机（纯逻辑，不含 I/O）
    crypto.zig             # HMAC-SHA256 原语与 constant-time 验证
    codec.zig              # gossip 消息编解码 + 认证标签
    transport.zig          # 非阻塞 UDP socket
    runner.zig             # 独立协议线程、单调时钟、join/leave 命令
    sim.zig                # 内存网络模拟器（test-only）
src/io/
  cid.zig                  # v1 布局（node_id 字段），version 判别
  forward.zig              # 迷路包转发隧道（封装/解封/注入 LocalPacketRouter）
  reuseport.c              # worker 字节偏移 3 → 5
```

关键分层：`swim.zig` 是**不做任何 I/O 的纯状态机**（输入：消息 + 时钟嘀嗒；输出：待发消息 + 视图变更），
I/O 在 transport 层。这是模拟测试可行的前提，也是协议逻辑可单测到分支级的前提。

### 10.2 实施顺序（按依赖关系）

1. [已完成] `MembershipView`、UDP transport 与内存模拟器；
2. [已完成] SWIM 核心状态机与确定性模拟测试；
3. [已完成] anti-entropy 分片同步与 Lifeguard 三扩展；
4. [已完成] HMAC 双密钥、重放缓存、join/left 与身份冲突检测；
5. [已完成] CID v1 布局、picoquic CID 签发长度与 BPF 偏移更新；
6. [已完成] 带 HMAC/目标绑定/滑动窗口防重放的转发隧道及 Worker 注入；
7. [已完成] `Coordinator` start/drain/stop、配置装配与单机零 socket/线程退化；
8. [部分完成] 已完成 Linux cBPF 实机测试、UDP 回环和多进程 Peer 投递。跨主机 QUIC 转发、网络故障注入和长期运行仍待验证。

## 11. 后续演进

- **加密 CID**：明文 node_id 可被路径观测者用于连接关联，也暴露集群拓扑。
  IETF QUIC-LB（draft-ietf-quic-load-balancers）为此定义了 4 轮 Feistel 加密的 CID 编码。
  若未来采用不兼容布局，再分配新的版本号并设计明确的升级策略；架构本身不变。
- **路由元数据随 gossip 传播**：直连路由表版本化后搭 gossip 下发，实现集群级配置热更新。
- **drain 定向重连**：不迁移 TLS/QUIC 状态；在排除本节点后的成员视图上为已认证连接选择
  新落点，发送 redirect 后由客户端重连。它需要 affinity/broadcast 两种策略下不同的目标
  选择规则，当前尚未实现，详细约束见 `protocol_design.md` §13。

## 12. 设计取舍备忘（为什么不是别的方案）

| 备选方案                                  | 否决理由                                                                                                                                                                            |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 外部中间件（etcd/Redis）记录连接归属      | 每连接/每包一次网络查询，数量级性能退化；引入外部依赖与新故障域                                                                                                                     |
| 内嵌 Raft 做成员管理                      | 成员发现只需最终一致；Raft 实现正确性极难（成员变更/快照/日志截断边界），bug 爆炸半径是数据损坏级，与收益不匹配                                                                     |
| 全网状心跳（每节点 ping 所有节点）        | 曾作为早期候选（N<50 时开销可忽略、实现极简）。项目无存量兼容负担，直接实现 SWIM，省掉一份过渡代码；接口层 `MembershipView` 保留了随时替换实现的自由                                |
| Erlang 式全量状态复制（Mnesia/Mria 路线） | 连接状态复制成本远超收益（§1.2）;网关的正确做法是让状态可丢弃                                                                                                                       |
| C 生态现成 SWIM 库                        | 不存在可直接引入的成熟独立库：memberlist 是 Go；Tarantool 的 C 实现耦合其 fiber/事件循环，剥离后等于维护私有 fork。自研时以 memberlist 为协议行为参考、Tarantool swim 为 C 实现参考 |
