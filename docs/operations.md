# 本地健康检查与指标

网关每分钟向标准错误输出各 Worker 的资源和就绪快照。遇到 SIGUSR1 时，各 Worker 在下一轮维护中额外采样。启用 SWIM 的节点也会通知成员线程采样。无需开启管理端口。

常规服务请求的逐流路由、一次性推送和 Peer 转发明细使用 `debug` 级别。发布构建保留 `[METRICS]`、`[HEALTH]`、路由安装结果和警告。统计业务消息时，以服务端提交和接收端确认计数为准。

Linux 上，共享 QUIC 监听套接字在默认接收缓冲小于 4 MiB 时请求 4 MiB。实际生效值受内核 `rmem_max` 和 Linux 缓冲记账方式影响。低负载时可在对应网络命名空间用 `ss -ulm` 核实监听器的 `rb`。高连接数时优先采集 `/proc/net/snmp` 的 UDP 汇总计数，避免周期性遍历全部套接字干扰测量。网关不会改动主机内核参数。独立出站套接字沿用系统默认值。

[健康检查脚本](../tools/gateway-health.mjs)只使用 Node.js 内置模块。它读取单个网关的日志文件或标准输入，写入标准输出，不连接网关，也不发送信号。以下命令在仓库根目录运行。示例中的 `gateway_log` 指向当前网关的原始标准错误日志，保留 `info:` 级别和原始行序。

```bash
node tools/gateway-health.mjs "$gateway_log"
node tools/gateway-health.mjs --format json "$gateway_log"
node tools/gateway-health.mjs --format prometheus "$gateway_log"
tail -n 5000 "$gateway_log" | node tools/gateway-health.mjs --max-age 90 -
```

省略路径或使用 `-` 时，脚本读取到 EOF 后再输出一次结果。大日志可以只截取尾部，但需要覆盖全部 Worker 的最新一轮采样。

## 按需请求新快照

先从进程管理器确认目标是支持 SIGUSR1 的当前网关，并将其正整数 PID 和对应日志路径分别放入 `gateway_pid`、`gateway_log`。向未安装此信号处理器的旧版本发送 SIGUSR1 可能导致退出。下面的信号命令只用于已核对的进程。

```bash
ps -p "$gateway_pid" -o pid=,command=
offset=$(wc -c < "$gateway_log")
kill -USR1 "$gateway_pid"
```

待本轮所有 Worker 打印 `[HEALTH]` 后，只检查请求后的新增内容。采样由各自事件循环完成，信号返回时日志可能还未写完。若期间日志轮转，重新获取偏移量并请求快照。

```bash
tail -c "+$((offset + 1))" "$gateway_log" |
  node tools/gateway-health.mjs --pid "$gateway_pid" --max-age 10 --format json
```

`request` 是网关进程内的采样请求计数。定期采样沿用上次的编号，启动时为 0。连续信号可能合并。已知目标编号时可加 `--request 7` 要求结果严格匹配。`--pid` 与 `--request` 都只校验最新一轮，不回退到旧记录。

## 判定与退出码

| 退出码 | 含义 |
| --- | --- |
| 0 | 最新快照完整且所有 Worker 均已就绪 |
| 1 | 网关未就绪，或缺少足够新且一致的观测数据 |
| 2 | 参数错误或日志读取失败 |

- 所有 `[HEALTH]` 必须来自同一节点、PID、请求编号和 Worker 总数。Worker 编号从 0 到 `workers - 1`，所有 Worker 的已发布路由数必须一致。
- 默认允许 90 秒内的样本。`--max-age` 接受正整数秒。时间以网关记录的 Unix 秒为准，未来时间无效。同一批次的时间和微秒采样值相对首条记录的偏差最多 10 秒。重复的 Worker 开始新一轮采样。
- 启动、进入排空、Worker 停止和成功热加载的日志会使旧快照失效。新一轮只写出部分 Worker，或已出现新的 `[METRICS]` 但还没有对应的 `[HEALTH]` 时，健康检查失败。
- 每个 Worker 必须为 `running` 且 `ready=true`，并满足 `routes == installed == ready_routes`。Direct 路由至少需要一个就绪副本。NATS 路由需要就绪的代理连接并完成旧流清理。路由数为零时仍检查网关是否接纳连接。新增路由的异步建连过程见[配置说明](configuration.md)。

检查结果描述采样时刻。进程异常退出且没有停机日志时，旧样本在有效期内仍可能显示就绪。部署时应同时检查进程管理器报告的存活状态。路由就绪也无法保证每次请求的负载、响应时延或业务结果。

## 诊断与采集

`--format json` 保留 `issues` 和各 Worker 的记录。`usable` 表示快照完整、新鲜且匹配筛选条件，`ready` 还要求所有 Worker 就绪。超过 JavaScript 安全整数范围的计数器在 JSON 中以十进制字符串保留。

`--format prometheus` 输出 Prometheus 文本。进程级 `lyune_gateway_ready` 与 `lyune_gateway_snapshot_usable` 始终输出。快照无效时不导出过期或不完整的业务样本。快照有效但尚未就绪时仍输出诊断指标，退出码为 1。将结果交给本地采集器时，应按退出码区分未就绪与读取失败，避免反复使用上一次成功采样的文件。

| 指标前缀 | 来源和用途 |
| --- | --- |
| `lyune_gateway_worker_` | `[HEALTH]` 与 `[METRICS]`。检查连接数、在途交换、收发队列、路由就绪、流控暂停和过载拒绝 |
| `lyune_gateway_peer_` | `[PEER_METRICS]`。检查入站 Peer、就绪链路、预热、投递和拒绝 |
| `lyune_gateway_nats_` | `[NATS_METRICS]`。检查就绪连接、排队、拒绝、无响应者和重连 |
| `lyune_gateway_swim_` | 同节点、同 PID 且时间相近的 `[SWIM_METRICS]`。检查成员视图和探测状态 |

Worker 相关指标使用 `node`、`worker` 标签，SWIM 只使用 `node`。累计计数以 `_total` 结尾，进程重启后重新计数。没有启用的可选组件不输出对应指标。

```bash
node --test tools/gateway-health.test.mjs
```

## 高负载时的排查顺序

1. **按同一次采样合并 Worker。** 在节点和进程不变时，核对每个 Worker 的 `ready_routes`、`clients` 和 `inflight_routes`。保留每个 Worker 的峰值，避免总连接数掩盖单个 Worker 已接近上限。
2. **区分未发、在途和漏投。** 对比计划发送、实际发送、提交确认、对方收到和收件端保存。到时先停止发新消息，单列在途排空时间，再按消息 ID 和收件人对账。群聊分别计消息数、收件份数和发送人回推。
3. **分开看队列和内核。** 检查 `messages_dropped`、`packets_dropped`、`push_refused` 与 `Udp:RcvbufErrors` 的增量。若提交成批完成后仅应用消息交接溢出，检查各 Worker 的 `cluster.message_queue_capacity`。容量调整会增加预留内存，配置变更需要重启，见[配置说明](configuration.md)。
4. **对齐资源和延迟的时间轴。** 将积压、业务库写等待、检查点、主机写 IOPS 与 `memory.events` 的 `high`、`oom_kill` 一起看。分别记录进程 RSS 和 `memory.stat` 的 `anon`、`file`。磁盘累计写入量用于评估 I/O 负载，库文件净增长用于估算保留空间。

[单机五万在线记录](validation.md#linux-单机五万在线)包含交接溢出、云盘积压和客户端内存受限三类情况，以及调整后的复测结果。
