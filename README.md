# exchange-simulator-cpp

`exchange-simulator-rs` 的独立 C++20 迁移项目。CMake 工程、C++ 源码和测试均在本目录，Rust 仓库保持独立。项目复用原始配置、账户/标的数据和 gt-auto 场景文件。

## 当前迁移内容

- SSE 与 SZSE 独立市场实例，沿用默认 HTTP 8080/8081 和二进制 TCP 9010/9011。
- 命令通道（容量 1024，背压点）、Disruptor 环形缓冲区（可配置，预分配槽位）与结果通道（容量 4096，单生产者单消费者环），分别由单发布线程、有序撮合线程和结果路由线程处理；提交背压、5 秒结果等待和排空顺序对应 Rust 的 CoreBridge → Disruptor → ResultConsumer 路径。
- 风控与撮合按配置建立 uid/symbol 分片，订单结果经过撮合结算后回写余额、注册表和交易网关。
- 整数价格/数量的限价订单簿、价格优先与同价 FIFO、账户资金冻结、成交手续费结算、IOC/FOK_BUDGET、撤单解冻。
- HTTP 下单、撤单、订单/余额/成交流水查询、运行汇总和健康探针。
- SSE/SZSE 固定宽度二进制帧、登录/心跳/登出、新单/撤单、确认/成交报告和拒绝回报。
- JSONL 审计日志和**原生二进制 WAL**（定长记录 + FNV-1a 校验 + 纯追加），崩溃后全量重放恢复。

撮合核心按 `matching-core v0.2.2` 的 R1→matching→R2 结构实现，但**不再复刻上游的账务缺陷**：拒绝/撤单一律按冻结口径**全额解冻**（买方退剩余本金 + 手续费），不支持的订单类型（FOK/POST_ONLY/DAY/GTD 等）直接拒绝并解冻，不会"受理成功但资金被永久扣住"。撮合与风控分片数量必须为 2 的幂，启动配置会拒绝其他值。HTTP 撤单账户不匹配会返回撮合业务结果码。接入层用有界入口队列 + 独立单发布线程形成背压级联，撮合线程只运行核心命令，结果线程再更新订单/余额和审计日志。

## 订单簿：价位内 O(1) 摘单

订单簿结构与 Rust 参考实现对齐（`direct.rs` 的 Slab + 桶内双向链表），而不是用 `vector` 管同价位队列：

- 每个价位是一个**侵入式双向链表**（`PriceLevel{head, tail, volume, orders}`），挂单存放在预分配槽位的**订单池**里，池内下标分配后不再移动（`OrderIndex`，0 为哨兵）。
- 摘单/部分成交/整档吃完都是 O(1) 链表手术，**成本与同价位档深无关**；`std::map` 只负责按价取最优档与价位有序遍历，`unordered_map<OrderId, OrderIndex>` 负责撤单定位。
- 吃单方的余额映射在整条撮合循环里只解析一次，成交结算复用指针，省掉每笔两次哈希查找。

实测（同一场景、同机、`-O3`，与 Rust 参考实现对照）：同价位档深从 100 涨到 100,000 时，单笔摘单从 76 ns 变成约 160–450 ns（此前用 `vector::erase` 是 **2.15–2.38 ms**，差约 1 万倍），Rust 参考实现同场景为 41–142 ns。压测脚本见 `scripts/benchmark_http.py`。

## HTTP 接入层：worker 数与并发对齐

`cpp-httplib` 的 worker 数是编译期常量 `max(8, 核数-1)`，而 handler 是"一请求一线程"同步阻塞等待撮合结果，**连接数一旦超过 worker 数，请求就会排队到读超时**——实测 24/32 并发时吞吐从 3.8k 掉到 440 左右，而 Rust 的 axum 单线程事件循环不会塌。`CMakeLists.txt` 因此把 worker 上限抬到 64（可用 `-DEXCHANGE_SIM_THREAD_POOL_COUNT=NN` 覆盖）并关闭 Nagle。改后 8/12/16/24/32 并发稳定在 3.4k–3.8k 请求/秒，与 Rust 参考实现同量级。


## 流水线：Disruptor 还原说明

`native/src/pipeline.cpp` 按 `disruptor` crate 3.x（Rust 版 matching-core 使用的那个 crate）逐项还原，而不是手写近似物：

| crate 里的概念 | 本项目的对应实现 |
| --- | --- |
| `Sequence` / `Cursor` | `Sequence = int64_t`、`Cursor`（`CachePadded<atomic<Sequence>>`，写入 Release、读取 Relaxed） |
| `Barrier` trait | `Barrier` 虚基类 + `SingleProducerBarrier` / `MultiProducerBarrier` / `SingleConsumerBarrier` |
| `RingBuffer<E>` | `RingBuffer`：预分配 `Event` 数组，发布时原地覆盖，**提交路径零堆分配** |
| `Producer::publish` / `batch_publish` | 单生产者按批认领序号、整批一次发布；消费者按批推进游标 |
| `sequence_clear_of_consumers` | `clear_of_consumers_`（单生产者）/ `multi_clear_of_consumers_`（多生产者），避免每个事件都去读消费者缓存行 |
| `MultiProducer`（CAS + 可用性位图） | `MultiProducerBarrier`：CAS 抢序号 + 每槽位一比特的发布位图 |
| `shutdown_at_sequence` | `shutdown_sequence_`，析构时写入发布结束位置 |
| `WaitStrategy` | 见下 |

三处每请求开销被消除：

1. `std::shared_ptr<Request>` → 环形缓冲预分配 `Event`，原地覆盖（原先每笔一次 `make_shared` + 一次引用计数释放）。
2. `std::promise / std::future` → 池化 `ResultSlot` + 代数号 CAS + 自旋等待（原先每笔至少两次 futex 往返）。槽位号与状态打包在一个 64 位字里，用代数号排除槽位复用后的迟到写入。
3. 序号通信从"每事件一次"回到"每批一次"，与上游语义一致。

等待策略：`wait_strategy` 配置字段现在真正生效。`busy_spin` 与 `busy_spin_hint` 对应上游仅有的 `BusySpin` / `BusySpinWithSpinLoopHint`（Rust 版把核心等待方式固定为 `BusySpin`，因为 crate 3.x 只提供这两种）；`yielding` / `sleeping` / `blocking` 是让既有配置字段可用的扩展实现。生产者等空位、消费者等事件、发布线程等入口队列都按同一策略等待，停靠前先自旋，空闲时才进内核。

`producer_type` 字段同样真正生效：`Single` 走"有界入口队列 + 单发布线程"（复刻 Rust 版 tokio 命令通道 + 单个 core task）；`Multi` 由提交线程直接 CAS 抢序号写入环形缓冲，此时入口队列不参与。多生产者模式下 WAL 追加会按序号保序（`wal_next_`），确保落盘顺序与撮合顺序一致，重放结果不漂移。

流水线微基准（独立于 HTTP，测量提交→撮合桩→结果回填的完整内核往返）：

```powershell
cmake --build build --config Release --target exchange_simulator_pipeline_bench
.\build\exchange_simulator_pipeline_bench.exe 200000
```

8 逻辑核上的实测（每笔平均耗时，数值来自本机单次运行，仅供量级参考）：单生产者 BusySpin 约 1.2 µs（旧实现 64 µs），4 生产者 BusySpinHint 约 0.28 µs（旧实现 13.7 µs）。

HTTP 服务使用 vendored cpp-httplib 处理 HTTP/1.1、Content-Length、chunked body、keep-alive 与连接超时：请求体上限 2 MiB，读写超时与 keep-alive 上限沿用 httplib 默认值（5 秒 / 100 次请求）。配置使用 vendored toml++ 解析完整 TOML 语法，并额外检查字段类型和必填项。两项依赖的版本和许可证分别见 `third_party/cpp-httplib` 与 `third_party/tomlplusplus`。

## WAL：原生二进制格式

WAL 不再依赖任何 Rust 产物，格式由本项目定义（`native/src/wal.cpp`，16 字节定长记录）：

```
magic u32('EXSG') | version u16 | kind u16 | payload int64[9] | checksum u32(FNV-1a)
```

- `kind`：`add_user` / `balance` / `place` / `cancel`，字段含义见 `native/include/sim/wal.hpp` 注释；
- 定长记录让重放无需长度前缀，读到**残缺尾部**即停止（崩溃时最后一条可能只写了一半），损坏记录之后的内容一律不再采信；
- `Wal::append` 内部加锁，多生产者模式下多个提交线程可并发追加；落盘顺序由 `CommandPipeline` 的序号保序门保证与撮合顺序一致；
- 重放时同步重建撮合簿、余额、订单注册表、成交流水与审计，因此重启后对外接口状态与崩溃前一致。

> 与 Rust 版的关系：本项目的 WAL **不再与 Rust 版字节兼容**，跨实现重放（C++ 读 Rust 的 WAL）这一能力已随格式切换一并移除。若需要迁移旧数据，只能在新格式下重新回放业务场景。

日志级别由 `[logging] level` 指定，可用环境变量 `SIM_LOG` 覆盖，支持 `warn` / `sim.pipeline=debug` 这类按目标前缀过滤的写法（目标名形如 `sim.http`、`sim.pipeline`、`sim.gateway.sse`）。

## Build

```powershell
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
.\build\exchange-simulator.exe --config conf/config.toml
```

## HTTP 接口与性能测试

默认配置启用 SSE 和 SZSE 两个市场，HTTP 端口分别是 8080 和 8081。基础接口如下，以下命令使用 SSE 市场：

```powershell
Invoke-RestMethod http://127.0.0.1:8080/health

$order = @{
  order_id = 990001
  user_id = 10001
  symbol = 600000
  price = 100
  size = 1
  action = "1"
  order_type = "GTC"
  reserve_price = 100
} | ConvertTo-Json
Invoke-RestMethod http://127.0.0.1:8080/place -Method Post -ContentType application/json -Body $order

Invoke-RestMethod http://127.0.0.1:8080/orders/990001
Invoke-RestMethod http://127.0.0.1:8080/accounts/10001/balances
Invoke-RestMethod "http://127.0.0.1:8080/trades?symbol=600000&limit=100"
Invoke-RestMethod http://127.0.0.1:8080/admin/state
```

`/admin/state` 提供订单数、成交数、注册表大小和各币种余额汇总。订单与成交详细记录可通过对应查询接口读取，也可查看配置中的 `orders_log_path` JSONL 审计文件。取消订单使用 `POST /cancel`，请求体为 `{"order_id":990001,"user_id":10001}`。

运行隔离的 HTTP 基准测试：

```powershell
python scripts/benchmark_http.py --requests 5000 --concurrency 8
```

脚本使用临时端口和临时配置，不启用 WAL，也不会写入默认运行数据目录。输出包括请求/秒、p50/p95/p99 往返延迟、HTTP 失败数和运行汇总。基准订单使用没有对手盘的 IOC，用于观察 HTTP→命令队列→撮合→结果回传路径。若要测试真实成交或协议网关场景，请使用 `scripts/test.ps1`，它会运行 SSE/SZSE 的 gt-auto 场景和完整回归。

Windows 上可运行 `scripts\test.ps1`。脚本会构建 C++ 服务、跑 C++ 单测、跑 HTTP 契约与原生 WAL 自恢复测试、验证 TOML/HTTP/1.1（含 chunked 和 keep-alive）、执行 SSE/SZSE 的 `gt-auto` 全量场景、强杀进程后重启重放 WAL 对账，并测试 Ctrl-Break 停机。测试配置全部使用临时目录，不改动 `data/` 下的运行状态。

`gt-auto` 以**预编译可执行文件**的形式随仓库附带（`tools/gt-auto/bin/gt-auto.exe`），跑场景测试不需要 Go 工具链；只有在需要重建 gt-auto 时，才把 Go 放到 `tools/go` 再执行 `tools/build-gt-auto.ps1`。

## HTTP 错误码契约

失败响应统一为 `{"error": <码>}`，字段级错误额外带 `field` / `rule`：

| 状态 | `error` | 触发条件 |
| --- | --- | --- |
| 400 | `invalid_json` | 请求体不是合法 JSON 对象 |
| 400 | `invalid_path` / `invalid_query` / `duplicate_query_field` | 路径或查询参数非法 |
| 404 | `not_found` / `order_not_found` | 路由不存在 / 订单不存在 |
| 405 | `method_not_allowed` | 路径存在但方法不对 |
| 409 | `duplicate_order_id` / `cancel_in_flight` | 订单号重复 / 同一订单撤单在途 |
| 415 | `unsupported_media_type` | 缺少 `Content-Type: application/json` |
| 422 | `invalid_field`（带 `field`/`rule`） | 字段缺失、类型不符、越界或枚举值非法 |
| 503 | `core_unavailable` | 核心停机中（`/health` 同样返回 503） |
| 504 | `core_timeout` | 等待撮合结果超过 `execute_timeout` |

字段取值约定：`action` 接受字符串 `"1"`/`"2"`（协议惯例）或数字 `1`/`2`；`order_type` **严格匹配大写枚举**（`GTC`/`IOC`/`FOK`/`FOK_BUDGET`/`IOC_BUDGET`/`POST_ONLY`/`DAY`/`GTD:<unix 秒>`），不做去空白/大小写归一；`reserve_price` 允许缺省或 `null`（按委托价冻结），显式给值时必须落在 `int64` 范围内。

单独启动时从本目录运行，默认配置为 `conf/config.toml`。WAL 无需额外构建步骤：启用 `wal_path` 后服务启动时自行创建并追加。格式与重放规则见上文「WAL：原生二进制格式」。

`docs/reference/` 下保留的是 **Rust 项目的原始设计文档**，仅作历史参考；它描述的行为与本项目当前实现已不一致（尤其是撤单退款口径、WAL 格式与 HTTP 错误码）。本项目当前的设计以本 README 与源码注释为准。
