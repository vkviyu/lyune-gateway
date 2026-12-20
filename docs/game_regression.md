# QUIC 调度、游戏 DATAGRAM 与群聊延迟回归

2026-12-20 在同一台 Apple Silicon Mac 上对照 `f64405b` 和本次修改。网关为 Zig 0.16.0 ReleaseSafe，性能测试用单 Worker，冷启动另测四个 Worker。客户端与 Go 后端使用仓库内的 SDK。结果包含客户端、回环网络和进程调度开销。公网时延、实际游戏渲染和 Linux 实机性能需要单独测量。

## 在仓库根目录复现

需要 Zig、Perl、Make、Go、`openssl` 命令和已初始化的子模块。测试使用临时证书、临时端口和临时配置。请单独运行，避免编译任务和其他压测争用 CPU。

```bash
./validation/run-game-regression.sh
./validation/run-game-regression.sh -test.run=TestRoom -test.count=5
./validation/run-game-regression.sh -test.run=TestRoom -observe-clock
./validation/run-game-regression.sh -test.run='^Test(Concurrent|MultiWorker)Admission$' -test.count=250
./validation/run-game-regression.sh -test.run=TestBackendWakeup
```

[启动脚本](../validation/run-game-regression.sh) 默认构建本机 ReleaseSafe 网关。对照其他版本时显式指定可执行文件的绝对路径，使用同一套客户端、负载和判据。

```bash
LYUNE_GATEWAY_BIN=/absolute/path/to/lyune_gateway ./validation/run-game-regression.sh -test.run=TestRoom
GOMAXPROCS=4 ./validation/run-game-regression.sh -test.run=TestRoom
./validation/run-game-regression.sh -test.run=TestRoom/burst -players=8 -ticks=1200
```

默认 `GOMAXPROCS=2` 限定同进程的 Go 负载发生器和测试后端，不改变网关的线程配置。脚本保留显式设置。比较时记录这个值、网关构建模式、玩家数、帧数及机器负载。

## 负载与通过条件

[房间启动](../validation/client-agent/game/room_test.go) 等待每个 Worker 的三条路由就绪。20 个独立连接同时发起 QUIC 握手，各自有 4 秒握手期限，只拨号一次。Go 后端解析网关注入的 realm 和连接令牌，返回授权并经 `Peer.JoinGroup` 下发成员列表。随后每个客户端绑定自己的本地频道。加组控制流异步到达，只有每个 Worker 的首个绑定收到明确的“尚未入组”结果时才会在期限内重试。结束时先关闭客户端，按连接令牌和用户核对后端收到的离线事件，再依次停止网关和后端。

[计时与断言](../validation/client-agent/game/game_test.go) 使用同一进程的单调时钟，从发送端调用前计时到接收端取到 DATAGRAM。20 人每人每秒发送 60 次，业务负载 128 字节，另有 2 字节 Lyune 头。预热 60 帧后每人测 600 帧。每种模式预期 `20 × 19 × 600 = 228,000` 次投递。

- `burst` 在每帧集中发送，轮换首个玩家。`staggered` 把更新均摊到同一帧里。
- 按接收者、发送者、序号核对，校验频道、长度和内容标记。重复、串台、回送自身或异常断连会失败，乱序单独报告。
- 超过一帧（约 16.67 ms）记为 `late`。发完后再观察 1.5 秒，仍未收到的记为 `missing`。`expired = (late + missing) / expected`，每种模式必须 ≤ 1%。P50、P95 和 P99 只统计已收到的唯一投递。
- 发送进程错过一整帧时顺延时钟，保留全部待测样本，避免把陈旧帧挤在一起。实际速率低于 57 Hz 会失败。`sender_max_slip` 记录发起发送前相对计划的最大迟滞，它和消息送达用时分别报告。
- `TestConcurrentAdmission` 和 `TestMultiWorkerAdmission` 每轮各启动独立进程，分别使用 1 个和 4 个 Worker。除核对每个玩家的认证、频道和离线令牌，还检查网关日志。事件队列异常、生命周期投递失败和进程崩溃均判为失败。
- `TestBackendWakeup` 将维护周期设为 250 ms，两个客户端交替完成 24 次后端回显，P95 必须低于 50 ms。它可以单独捕获回程重新等待维护定时器的问题。

### 怎样看一次超期

每个房间会输出 `gateway_user_cpu` 和 `gateway_system_cpu`。它们来自网关子进程退出时的资源统计，覆盖启动、握手、预热、收发和退出，不包括 Go 负载端。CPU 时间不能直接换算成一次投递的墙钟延迟。

`-observe-clock` 可选。它另起一个[采样进程](../validation/client-agent/game/clock_test.go)，每 1 ms 读取一次真实时刻。对每次发送都观察从发出开始的一帧，按与这个固定窗口相交的最长采样间隔分为 `[0,3)`、`[3,8)` 和 `[8,+inf)` 毫秒。每档记录预期投递和超期或缺失的次数。固定窗口避免给慢消息更长的观察时间。跨进程关联使用本机墙钟，回归判定始终使用 Go 单调时钟，任何一档的失败都算入总数。

采样只能表示同一时段另一个进程也没能如期运行。可先检查 `offered_hz` 和 `sender_max_slip`，再看各档的超期分布。若采样间隔平稳但网关持续超期，重点核查 UDP 队列、发送预算及连接唤醒时间。默认回归不启动额外进程。

## 调度审计

| 位置 | 问题和修复 |
| --- | --- |
| [QUIC 发包](../src/reactor/packet_pump.zig) | picoquic 一次准备的数据只面向一个目的地。旧逻辑遇到未填满 64 KiB 的批次就退出，其他已就绪连接留到下一次唤醒。服务端和异步客户端现在共用发送循环，每轮预算 64 个分段或空唤醒。最后一批完整发送，保留短尾段和 L4 回程。 |
| [UDP 读写](../src/io/loop.zig) | 一次读取就绪后，最多处理 32 个已经到达的数据报，再驱动一次协议栈。没有后续数据就立刻发送。定时器保留更早的唤醒，避免持续收包把截止时间推迟。 |
| [背压](../src/io/send_queue.zig) | 写阻塞时复制未发送的分段，按 FIFO 等待写完成，暂停向 picoquic 取包。每个套接字最多保留 1,024 个数据报，溢出显式报错。完成最后一次写后恢复取包。 |
| [事件注册](../src/foundation/readiness.zig) | 固定的 libxev `9ce8e8e` 在提交时就绪的 kqueue 路径上可能使 `.rearm` 后的用户态和内核状态不一致。UDP、WSS accept 和 Worker 通知在 kqueue 上显式提交下一次监听，结束本次注册。其他后端继续使用 `.rearm`。单测在进入 loop 前发送通知，逐次核对回调次数和 active 状态。 |
| [TLS 初始化](../src/quic/tls_init.c) | picoquic 的首次初始化会写全局表。网关、SDK 与内置客户端都在创建 QUIC 上下文前通过同一个 `pthread_once` 入口。初始化完成后才允许其他线程继续。 |
| [Go 拨号](../validation/sdk/client/dial.go) | Mac 上双栈通配套接字可能获得已被 IPv4 监听占用的端口。曾观测到网关反复发送握手响应，但客户端收不到。按目的地址族绑定 udp4 或 udp6，保留原主机名校验证书，拨号失败或连接结束后释放套接字。 |
| [Worker 回程](../src/worker/worker.zig) | 每轮 I/O 回调结束后消费就绪的后端事件，空闲 Direct 池跳过路由遍历。同轮先处理应答再过期交换，重新阻塞前检查客户端待发送数据。维护周期继续默认 10 ms，用于停机、超时、租约和重连检查。 |
| [跨节点投递](../src/worker/peer_link.zig) | 节点间连接有独立的 QUIC 客户端。发送数据、重置流及主动关闭连接后驱动该客户端。重连时重置发起流编号，旧句柄由连接代次隔离。 |
| [空闲恢复](../src/backend/integration_test.zig) | 模拟休眠 500 ms，超过后端协商的 150 ms 空闲时间。分配流前处理已到期的连接，确认失效则避免复用。没有可用副本时明确失败，已发过的字节不自动重放。 |

## Mac 实测

两种发包模式分别启动独立进程。首轮调度对照中，基线每种模式测一轮，修复后各测五轮。固定客户端和 Go 后端为 `GOMAXPROCS=2`，同时采用新的客户端拨号方式，尽量排除端口冲突对发送对照的干扰。

| 网关与模式 | 已发送后应投递 | 观察结束时缺失 | 已到但超期 | 单轮超期或缺失率 | 单轮 P50 | 单轮 P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `f64405b` 同帧 | 228,000 | 0 | 102,803 | 45.089% | 9.75 ms | 1,911 ms |
| 修复后同帧，五轮合计 | 1,140,000 | 0 | 1,624 | 0–0.325% | 1.12–1.62 ms | 3.71–6.56 ms |
| `f64405b` 错开 | 228,000 | 152,685 | 22,588 | 76.874% | 2.78 ms | 11,356 ms |
| 修复后错开，五轮合计 | 1,140,000 | 0 | 3,319 | 0.047–0.637% | 0.20–0.25 ms | 0.93–7.16 ms |

五轮共 2,280,000 次预期投递，全部收到，重复和乱序均为 0。4,943 次超过一帧，占约 0.217%。实际速率为 58.54–60.00 Hz。超过一帧仍会影响实时游戏，不能将“全部收到”等同于“全部按时收到”。对照包含调度、接收批次及 TLS 迁移的综合影响，无法用这张表单独估计加密库的成本。

调试期间保留两次超过 1% 的结果。`GOMAXPROCS=4` 时，三轮六组中的一个同帧组超期 3,627 次（1.591%），最大计划迟滞约 93 ms。初次控制 TLS 变量的对照中，`GOMAXPROCS=2` 的一个 OpenSSL 错开组超期 2,624 次（1.151%），最大计划迟滞约 136 ms。两组均无缺失。单机回环时负载进程和网关共享 CPU，仅凭这个现象无法将抖动归因于任一方。脚本保留失败退出码，不自动重跑。

- 原拨号路径 50 轮并发建连中有一轮只成功 19 人。最终单 Worker、四 Worker 各 250 轮，共 10,000 次建连、认证、绑定和后端离线确认全部通过。每轮并发 20 人。
- 维护周期 250 ms 时，旧网关回显 P50 约 251 ms。最终三轮回显 P50 为 0.208–0.241 ms，P95 为 0.268–1.138 ms。

### 最终默认回归

共享 TLS 初始化合并后执行 `./validation/run-game-regression.sh -test.count=3`，不启用额外采样。下表按模式合并投递次数，延迟显示三轮的最小值和最大值。

| 模式 | 应投递 | 超过一帧 | 各轮超期率 | 各轮 P50 | 各轮 P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 同帧 | 684,000 | 1,520 | 0.167–0.333% | 1.296–1.455 ms | 3.575–12.659 ms |
| 错开 | 684,000 | 552 | 0.008–0.154% | 0.219–0.238 ms | 2.016–3.817 ms |

共 1,368,000 次投递，丢失、重复、乱序均为 0，总超期率 0.151%。实际速率 59.44–60.00 Hz。最慢一轮同帧 P99 为 12.659 ms，该轮负载端最大发送迟滞为 69.646 ms。全部六组独立通过 1% 和 57 Hz 两项门槛。

### 主机调度的独立诊断

另用临时计时构建在合成载荷中记录网关入口时间，并在 UDP 写出时记录端口与时间，负载端记录收发时刻。诊断只用于定位，正式网关保留原帧格式，没有逐包日志。九轮错开和五轮同帧共 3,192,000 次投递。用跨进程墙钟按固定一帧重新对齐后，观察到下表的分布。

| 一帧内相交的最长独立采样间隔 | 投递次数 | 超过一帧 |
| --- | ---: | ---: |
| 小于 3 ms | 3,083,795 | 0 |
| 3 ms 至小于 8 ms | 81,757 | 289 |
| 至少 8 ms | 26,448 | 6,046 |

若改用发送到实际收到的完整时间段，6,335 次超期中有 6,118 次与至少 8 ms 的停顿重叠。两种关联口径不可混用。上述数据说明同机调度对尾延迟影响显著，不能据此排除网关自身的开销。仓库内的 `-observe-clock` 可直接复查固定窗口分组，无需修改网关或业务负载。

### 真实 IM 的独立对照

本机临时 SQLite、Go Raw SDK 与 Node WSS 各一位在线用户。先各建连并关闭 600 次，再交替发送 2,500 条群消息。每条计时到发送回执和两端推送全部到齐，核对 ID、文本及 SQLite 行数。两组都使用默认 10 ms 维护周期。

| 方向 | 原 P50 | 新 P50 | 原 P99 | 新 P99 |
| --- | ---: | ---: | ---: | ---: |
| Raw → WSS | 10.42 ms | 0.41 ms | 12.10 ms | 0.77 ms |
| WSS → Raw | 10.45 ms | 0.42 ms | 11.92 ms | 0.76 ms |

旧版记录了 5 次 `invalid state in submission queue state=.active`，新版为 0。两组均落库 2,500 条。另用 1 ms 和 250 ms 维护周期各发 1,000 条，不做连接压力预热，两个方向的 P50 分别约 0.44 ms 和 0.48 ms。

加入共享 TLS 初始化保护后再次测量。下表每个方向的列均为 P50 / P95 / P99，单位为毫秒。10 ms 一组沿用各 600 次连接预热，其他组直接发消息。

| 维护周期 | SQLite 实存 | Raw → WSS | WSS → Raw |
| --- | ---: | ---: | ---: |
| 1 ms | 1,000 | 0.565 / 2.645 / 4.331 | 0.556 / 2.477 / 3.647 |
| 10 ms | 2,500 | 0.468 / 1.566 / 3.084 | 0.469 / 1.462 / 2.950 |
| 250 ms | 1,000 | 0.520 / 1.954 / 3.354 | 0.516 / 1.810 / 2.719 |

三组均未记录 libxev 队列异常或生命周期事件发送错误。回程时延没有随维护周期线性增长。各组样本数、预热和主机负载有差异，不能据此给三个配置做性能排名。正常收发保留默认 10 ms 即可。

仓库保留了更贴近日常演示的[三人群回归](../validation/wss-mixed-im.mjs)。运行 `./validation/run-im-regression.sh --full` 时，单、双 Worker 各测两个方向，每个方向 100 条，要求各方向 P50 低于 8 ms。它还计入 Go client-agent 的 HTTP 桥和第三位成员的接收时间。真实界面操作另由两个 Chromium 渲染器验证，详见[验证记录](validation.md)。

### 两种 TLS 的单独对照

仅在临时目录用原版 BoringSSL 另行构建对照网关。仓库内的构建只使用 OpenSSL。两个构建使用相同的 `src/`、picoquic、picotls、ReleaseSafe 模式、Go 测试程序和负载，每轮启动新进程并打开 `-observe-clock`。在加入共享初始化前，执行顺序为 OpenSSL、BoringSSL、BoringSSL、OpenSSL、OpenSSL、BoringSSL。两套库各自完成 1,368,000 次投递，均未缺失、重复或乱序。

| 初始化保护合并前 | 三轮 P50 中位数 | 三轮 P99 中位数 | 各轮超期率 | 每个网关进程的 CPU 时间中位数 |
| --- | ---: | ---: | ---: | ---: |
| 同帧 · BoringSSL | 0.969 ms | 7.290 ms | 0.328–0.773% | 1,117 ms |
| 同帧 · OpenSSL | 1.301 ms | 3.488 ms | 0–0.243% | 1,209 ms |
| 错开 · BoringSSL | 0.228 ms | 2.420 ms | 0.003–0.017% | 4,214 ms |
| 错开 · OpenSSL | 0.233 ms | 2.836 ms | 0–0.273% | 4,153 ms |

共享初始化合并后，反转两套库的执行次序，重建两个可执行文件并重新对照。以下每格延迟都是三轮各自分位数的中位数。

| 最终版本 | 三轮 P50 中位数 | 三轮 P99 中位数 | 各轮超期率 | 每个网关进程的 CPU 时间中位数 |
| --- | ---: | ---: | ---: | ---: |
| 同帧 · BoringSSL | 1.121 ms | 8.059 ms | 0.000–0.667% | 1,198 ms |
| 同帧 · OpenSSL | 1.358 ms | 3.877 ms | 0.000–0.308% | 1,246 ms |
| 错开 · BoringSSL | 0.235 ms | 2.231 ms | 0.008–0.026% | 4,120 ms |
| 错开 · OpenSSL | 0.228 ms | 3.294 ms | 0.025–0.460% | 4,135 ms |

最终两套库各完成 1,368,000 次投递，均无缺失、重复或乱序，十二组均通过。BoringSSL 有 2,806 次超期，OpenSSL 有 2,482 次。独立采样间隔小于 3 ms 的窗口分别覆盖 1,322,742 和 1,303,989 次投递，都在一帧内到达。其他窗口的超期同样计入门槛。

本机两次对照中，OpenSSL 的同帧 P50 分别高约 0.33 ms 和 0.24 ms，错开时相差均小于 0.01 ms。最终同帧 CPU 时间中位数高约 4%，错开时高约 0.4%。同帧 P99 较低，错开 P99 较高。样本量、负载形态和同机调度会影响尾部，无法从这两次回环实验推出通用的性能差距。

### TLS 与导出边界

网关的 QUIC、WSS 和原生 SDK 的 Raw QUIC 共用 [OpenSSL 3.5.10 正式源码](https://github.com/openssl/openssl/releases/tag/openssl-3.5.10)。[构建脚本](../build/openssl.sh) 按目标生成静态库，使用汇编优化，构建目录位于 Zig 缓存。WSS 调用握手、读和写之前清理当前线程的 TLS 错误队列。Go 客户端和宿主 WSS 仍使用各自的 TLS 实现。演示证书、`lyune/2`、`lyune.v2`、C ABI v1 均保持不变。

```bash
zig build install client-sdk -Doptimize=ReleaseSafe
./validation/check-client-abi.sh
zig build install client-sdk -Dtarget=x86_64-linux-musl -Doptimize=ReleaseSafe --prefix zig-out/linux-musl
./validation/check-client-abi.sh zig-out/linux-musl
file zig-out/linux-musl/bin/lyune_gateway
```

交叉构建时可把上述目标与输出目录换成 `aarch64-linux-musl`、`zig-out/linux-arm64-musl`。在 Apple Silicon 上构建 Intel Mac 版本使用 `x86_64-macos.13.0` 和独立输出目录。需要本机 macOS SDK 为 c-ares 提供 SystemConfiguration 头文件。

[导出检查](../validation/check-client-abi.sh) 逐项比对安装后的头文件和动态库，拒绝额外导出或动态依赖 libssl、libcrypto。Linux 的网关可执行文件静态链接，SDK 是供宿主加载的动态库。
