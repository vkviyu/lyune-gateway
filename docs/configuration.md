# 网关配置

网关从 `--config PATH` 指定的 JSON 启动。客户端握手选择 realm，realm 定义本域的准入策略和路由，路由通过名称引用后端。改 Reactor 副本地址只需编辑一处。同一个 Reactor 也可以被多个 realm 或多条路由引用。后端若共用业务数据库，用户、组和消息的数据隔离仍由后端负责。

## 两个 realm 的例子

下面的配置供两个本地 Reactor 使用，分别监听 UDP 9443、9444。监听证书应覆盖两个域名。路径按网关配置文件所在目录解析。

```json
{
  "runtime": { "workers": 2, "node_id": 1 },
  "listeners": {
    "tls": { "certificate_file": "../server.crt", "private_key_file": "../server.key" },
    "quic": { "host": "127.0.0.1", "port": 8443 },
    "wss": { "host": "127.0.0.1", "port": 8444, "allowed_origins": ["http://localhost:5173"] }
  },
  "backends": {
    "alpha": { "transport": "quic", "endpoints": [{"host": "127.0.0.1", "port": 9443}], "tls": {"verify_certificate": false} },
    "beta":  { "transport": "quic", "endpoints": [{"host": "127.0.0.1", "port": 9444}], "tls": {"verify_certificate": false} }
  },
  "realms": [
    {
      "id": 7, "server_names": ["a.example.test"], "auth": "required",
      "routes": [
        { "group": 1, "route_key": 1, "backend": "alpha", "handles": ["auth"] },
        { "group": 1, "route_key": 2, "backend": "alpha" },
        { "group": 1, "route_key": 3, "backend": "alpha", "handles": ["lifecycle"] }
      ]
    },
    {
      "id": 9, "server_names": ["b.example.test"], "auth": "optional",
      "routes": [
        { "group": 9, "route_key": 17, "backend": "beta", "handles": ["auth"] },
        { "group": 1, "route_key": 2, "backend": "beta" }
      ]
    }
  ]
}
```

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
- `transport: "quic"` 的 `endpoints` 声明服务副本。`alpn` 默认 `lyune/2`，`congestion_control` 默认 `bbr`。默认校验证书，需要提供 `tls.root_certificate_file`。mTLS 需成对填写 `client_certificate_file` 和 `client_private_key_file`。上例关闭证书验证，仅供本地开发。
- 每个 Worker 的 Direct 连接池上限为 512。单条路由按 `host:port` 去重并保留首次出现的顺序。两条路由即使引用同一个具名后端，也分别占用连接。例如同一组 3 个副本供 4 条路由使用，共计 12 条连接。启动和 SIGHUP 都会在发布前检查总量，超限返回 `TooManyBackendConnections`。NATS 代理地址不占用 Direct 连接池。
- `transport: "nats"` 的 `endpoints` 声明代理地址。该模式必须指定 `nats.subject_prefix`，默认验证 CA 和主机名，可使用 mTLS 或 `nats.credentials_file`。明文回环测试需要显式设置 `tls.enabled = false`。网关根据实际路由生成主题，客户端的 group 与 route_key 保持原样。[混合配置与全部默认值](nats_transport.md#路由和配置)
- `runtime.workers` 默认 1，范围 1–256。`runtime.backend_receive_slots_per_worker` 默认 1024，由该 Worker 的 Direct 连接共享。每个具名 NATS 后端另有独立的队列与在途限额。
- `runtime.backend_poll_interval_ms` 沿用原配置名，默认 10 毫秒且必须大于 0。维护定时器实际间隔最多 5 秒，准入与租约扫描按槽位容量和实际间隔计算每轮预算。它控制停机检查、租约、超时回收、重连检查等维护工作的调度频率。后端应答、认证和推送在本轮 I/O 回调结束时立即处理。调低该值会增加维护唤醒次数，正常收发无需设为 1 毫秒。
- `runtime.realm_capacity` 默认 256，限制 SNI 登记数，每个别名占一项，配置校验为默认域计一项，运行时默认域直接保存策略，无需分配域名表。`runtime.route_capacity` 默认 256，限制所有域的路由总数。realm ID 可以稀疏分配到 65535。
- 单机可省略 `cluster`。`runtime.node_id` 默认 1。本机与 seed 都必须满足 `1 ≤ node_id < cluster.max_nodes`。默认 `max_nodes` 为 1,024。成员表、选址和投递按相同范围寻址，详见[集群设计](cluster_design.md)。

`cluster.handoff_queue_capacity` 和 `cluster.message_queue_capacity` 分别限制每个 Worker 的原始包和应用消息积压数。每条队列在配置容量之外保留一个出队槽，供消费者在锁外读取。两个额外槽位每个 Worker 合计预留 2,048 + 65,543 字节载荷空间。默认容量分别为 1,024 和 16。包含队列结构和所有槽位元数据的测量见[路由和传输契约复验](validation.md#路由和传输契约复验)。

## SIGHUP

网关重新解析整个文件，校验通过后先发布新路由，再发布新 SNI。可以追加 backend、命名 realm、域名别名和普通路由。已有 realm 的认证模式、控制路由、已有路由的 backend 引用和既有 backend 的 TLS、超时、副本列表等变更需要重启。监听、Worker 数、容量和集群参数的变更也需要重启。无效加载保留上一次成功配置。

发布完成表示路由已经可以查到。每个 Worker 在第一次访问新增路由时才创建 transport。若引用已就绪的 NATS 后端，可以直接复用连接。需要新建 Direct 或 NATS 连接时，握手或订阅完成前的请求会收到后端暂不可用。启动时已声明的路由由各 Worker 提前建连。
