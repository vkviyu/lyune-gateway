# 网关配置

网关从 `--config PATH` 指定的 JSON 启动。客户端握手选择 realm，realm 定义本域的准入策略和路由，路由通过名称引用后端。改 Reactor 副本地址只需编辑一处。同一个 Reactor 也可以被多个 realm 或多条路由引用。后端若共用业务数据库，用户、组和消息的数据隔离仍由后端负责。

## 两个 realm 的例子

[双域部署模板](../config/production.example.json) 展示两个要求认证的域，分别路由到 alpha 和 beta。模板没有附带私钥，也没有引用仓库中的开发证书。部署前替换示例域名、监听地址、Origin 白名单、端点、端口和证书路径。每个服务应实现配置中声明的认证与生命周期路由。监听证书需覆盖两个客户端域名。相对路径按配置文件所在目录解析。

**多域升级**。从单命名域扩到两个或更多 realm 时，所有被路由引用的 Direct 和 NATS 后端都必须开启 TLS、校验证书，并提供 CA、客户端证书和配对私钥。启动和 SIGHUP 走同一校验。仍在使用开发参数的旧路由会导致整批追加失败。先替换原有后端的 TLS 配置并重启，再追加第二个域。使用 NATS 用户凭据仍需满足这些配置条件。网关只能检查本端配置，Reactor 或代理也要独立要求并核验客户端证书。

**轮换**。先在信任端同时部署新旧 CA，分批重启使信任集合生效，再更换证书和私钥，逐节点检查新连接及所有路由就绪状态。确认旧连接已排空、旧凭据不再使用后，移除旧 CA 并再次验证。SIGHUP 不会重新载入已有连接的 TLS 上下文。Peer 的集群证书和信任根独立轮换。SWIM/转发密钥更换时，先让所有节点同时接受新旧密钥，切换全部发送方后再移除旧值。密钥与私钥由部署环境提供，限制文件读取权限。

客户端始终发送同一种 `auth_request` 控制帧。上例中，网关把 A 的请求交给 `(7, 1, 1)`，把 B 的交给 `(9, 9, 17)`。两端业务帧都可以使用 `(1, 2)`。连接保存握手选中的策略，每次请求无需解析 JSON 或查找 backend 名称。

## 认证与命名

| realm.auth | 未认证连接的业务流量 | 显式登录 | 带 auth 角色的路由数 |
| --- | --- | --- | --- |
| `required` | 需要有效准入 | 交给本域后端 | 1 |
| `optional` | 放行，后端继续做业务授权 | 交给本域后端 | 1 |
| `disabled` | 放行，后端继续做业务授权 | 网关返回 `auth_failure` | 0 |

`handles` 可省略，也可同时包含 `auth` 和 `lifecycle`。后者指定接收已认证连接上线、续租和下线事件的路由。每个角色在一个 realm 内最多声明一次。无认证服务时请显式写 `"auth": "disabled"`。域内重复的路由键、未声明的后端名称和无效的角色组合都会阻止启动或热加载。

单域接收任意 SNI 时，显式声明唯一的 `{"id":0,"default":true,"auth":…,"routes":[…]}`。按域名接入时，每个 realm 使用唯一的 `id` 和非空 `server_names`。名称按 ASCII 大小写无关精确匹配，可以给同一 realm 配多个别名。未发送 SNI 或名称未登记的连接会被拒绝。默认域与命名域不能混用。

## 监听、后端与容量

- `listeners.tls` 供 Raw QUIC 和 WSS 共用。省略 `listeners.wss` 即关闭 TCP 入口，启用时应配置浏览器 Origin 白名单。当前 QUIC 监听和出站 UDP 使用 IPv4。
- `listeners.quic.max_connections` 默认 10,000，限制每个 Worker 的 Raw QUIC 连接和 Raw QUIC、WSS 共用的客户端会话池。`listeners.wss.max_connections_per_worker` 默认 64，另行限制 WSS 接入。`listeners.wss.handshake_timeout_ms` 同时用于握手和[关闭帧排空](wss_transport.md)，两个阶段分别计时。
- `transport: "quic"` 的 `endpoints` 声明服务副本。`alpn` 默认 `lyune/2`，`congestion_control` 默认 `bbr`。默认校验证书，需要提供 `tls.root_certificate_file`。mTLS 需成对填写 `client_certificate_file` 和 `client_private_key_file`。只有单域开发配置可以显式关闭证书验证。
- 每个 Worker 的 Direct 连接池上限为 512。单条路由按 `host:port` 去重并保留首次出现的顺序。两条路由即使引用同一个具名后端，也分别占用连接。例如同一组 3 个副本供 4 条路由使用，共计 12 条连接。启动和 SIGHUP 都会在发布前检查总量，超限返回 `TooManyBackendConnections`。NATS 代理地址不占用 Direct 连接池。
- `transport: "nats"` 的 `endpoints` 声明代理地址。该模式必须指定 `nats.subject_prefix`，默认验证 CA 和主机名，支持 mTLS 与 `nats.credentials_file` 组合。单域明文回环测试需要显式设置 `tls.enabled = false`。网关根据实际路由生成主题，客户端的 group 与 route_key 保持原样。[混合配置与全部默认值](nats_transport.md#路由和配置)
- `runtime.workers` 默认 1，范围 1–256。`runtime.backend_receive_slots_per_worker` 默认 1,024。该 Worker 的 Direct 连接共享这些 2 KiB 数据槽，每条连接最多排队 256 个，且受池总量和 realm 份额限制。Direct 回复和主动推送的初始接收窗口最多为单连接可用槽数乘以 2 KiB。该上限不为单条流预留容量，多流仍共享接收池。同一流连续到达的数据可合用一个槽。数据超限优先取消对应流。每 Worker 另有 4,096 个无载荷控制槽，每个副本最多借用 256 个。只有终止事件也无处登记时才回退到连接故障。每个具名 NATS 后端另有独立的队列与在途限额。
- `runtime.backend_poll_interval_ms` 沿用原配置名，默认 10 毫秒且必须大于 0。维护定时器实际间隔最多 5 秒，准入与租约扫描按槽位容量和实际间隔计算每轮预算。它控制停机检查、租约、超时回收、重连检查等维护工作的调度频率。后端应答、认证和推送在本轮 I/O 回调结束时立即处理。调低该值会增加维护唤醒次数，正常收发无需设为 1 毫秒。
- `runtime.realm_capacity` 默认 256，限制 SNI 登记数，每个别名占一项，配置校验为默认域计一项，运行时默认域直接保存策略，无需分配域名表。`runtime.route_capacity` 默认 256，限制所有域的路由总数。realm ID 可以稀疏分配到 65535。
- 单机可省略 `cluster`。`runtime.node_id` 默认 1。本机与 seed 都必须满足 `1 ≤ node_id < cluster.max_nodes`。默认 `max_nodes` 为 1,024。成员表、选址和投递按相同范围寻址，详见[集群设计](cluster_design.md)。
- 启用[节点间 Peer 链路](cluster_design.md#peer-容量与预热)后，每个 Worker 的入站和出站各限 64 条，独立于客户端容量。对端地址由成员 IP 与统一的 `cluster.peer_port` 组成。只给同一 IP 上的节点配置不同的 gossip 端口无法区分 Peer。请为各节点设置可独立访问的 IP。

`cluster.return_path_capacity` 默认 4,096，取值范围为 1 至 1,717,986,918。上限来自 Zig 0.16 的哈希表桶数限制。使用 `l4_lb` 时，每个 Worker 按这个容量分别预分配回程路由表和回包授权表。配置时应计入两张表的内存开销。记录的空闲期限取自 `listeners.quic.idle_timeout_ms`，详见[集群设计](cluster_design.md)。

`cluster.handoff_queue_capacity` 和 `cluster.message_queue_capacity` 分别限制每个 Worker 的原始包和应用消息积压数。每条队列在配置容量之外保留一个出队槽，供消费者在锁外读取。两个额外槽位每个 Worker 合计预留 2,048 + 65,543 字节载荷空间。默认容量分别为 1,024 和 16。包含队列结构和所有槽位元数据的测量见[路由和传输契约复验](validation.md#路由和传输契约复验)。

即使未启用多节点集群，多个 Worker 之间也使用应用消息队列。后端批量提交会集中产生推送。双 Worker 部署模板将 `cluster.message_queue_capacity` 设为 256，每个 Worker 额外预留约 15 MiB 载荷空间。按实际突发量和最慢 Worker 的排空间隔调整，压测时检查 `messages_dropped` 是否增长。队列满会拒绝交接，发送确认只证明后端接受请求，接收方仍需按业务游标补收。

旧配置省略 `cluster.message_queue_capacity` 时仍使用 16 槽。[五万在线测试](validation.md#linux-单机五万在线)还把每个 Worker 的共享连接上限设为 27,000，WSS 子上限设为 256。为了容纳 90 秒的心跳间隔，测试将 `listeners.quic.idle_timeout_ms` 从默认的 30,000 调到 120,000。部署模板沿用常规连接上限和空闲超时。上线前核对客户端心跳、实际分流偏差和内存预算，变更容量后需重启。

## SIGHUP

网关重新解析整个文件，校验通过后用一次原子写发布路由和 SNI 两个可见长度。可以追加 backend、命名 realm、域名别名和普通路由。已有 realm 的认证模式、控制路由、已有路由的 backend 引用和既有 backend 的 TLS、超时、副本列表等变更需要重启。监听、Worker 数、容量和集群参数的变更也需要重启。无效加载保留上一次成功配置。

[增量比对](../src/app/routing_plan.zig) 以最近一次成功加载的配置为基线。调整 realm、路由或域名的声明顺序，以及只改变域名的 ASCII 大小写，都不会增加目录条目。删除域名、将其迁到其他 realm 或用一条新路由替换旧路由会拒绝整个批次。只有新增的路由和域名需要长期保存一批编译结果。连续重读同一文件时，日志中的新增数均为 0。

发布完成表示路由已经可以查到。每个 Worker 每轮维护最多检查 8 条新增声明并主动安装，失败项在后续扫描中重试。先到的请求也可触发安装。若引用已就绪的 NATS 后端，可以直接复用连接。需要新建 Direct 或 NATS 连接时，握手或订阅完成前的请求会收到后端暂不可用。启动时已声明的路由由各 Worker 提前建连。
