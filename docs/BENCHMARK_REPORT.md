# FluxGate 全链路性能实测与慢 SQL 调优报告 (Benchmark & SQL Audit Report)

> **权威数据来源声明（对应 `DEV_SPEC.md` 第 6.12.3、9 章真实性铁律）**：
> 本报告中的所有吞吐量（QPS）、分位延迟（Min / Avg / P50 / P95 / P99 / Max）、SSE 首包时间（`chat_sse_ttft`）、多维限流计数、紧预算在途余额采样与三方对账结果、熔断状态机探测指标，以及 MySQL 8.0 `EXPLAIN` / `EXPLAIN ANALYZE` 扫描行数与耗时对比，**100% 源自本机无竞争负载下串行实测生成的机器可读原始产物**：
> - 全链路压测产物：[`benchmarks/results/latest_benchmark.json`](../benchmarks/results/latest_benchmark.json)（`run_id`: `5ff087b3-d118-49ff-b284-a2d825ecb75a`，生成于 `2026-11-30T12:19:11.709052+00:00`，标准档全套耗时 `86.487s`）
> - 慢 SQL 审计产物：[`benchmarks/results/explain_audit.json`](../benchmarks/results/explain_audit.json)（生成于 `2026-11-30T12:10:49.551096+00:00`，60,000+ 行多租户倾斜数据集）

---

## 目录

1. [测试环境与配置基准](#1-测试环境与配置基准)
2. [数据面并发阶梯吞吐与尾延迟实测（Locust 混合负载）](#2-数据面并发阶梯吞吐与尾延迟实测locust-混合负载)
3. [多维原子限流准确率实测](#3-多维原子限流准确率实测)
4. [高并发紧预算“零超扣”与第 1.3 节不变式数学与实测证明](#4-高并发紧预算零超扣与第-13-节不变式数学与实测证明)
5. [上游故障注入无感切换与分布式三态熔断恢复实测](#5-上游故障注入无感切换与分布式三态熔断恢复实测)
6. [慢 SQL `EXPLAIN` / `EXPLAIN ANALYZE` 复合索引调优实测对比](#6-慢-sql-explain--explain-analyze-复合索引调优实测对比)

---

## 1. 测试环境与配置基准

### 1.1 宿主机硬件、操作系统与进程拓扑

| 维度 | 实测配置详情 |
| :--- | :--- |
| **处理器 (CPU)** | `13th Gen Intel(R) Core(TM) i7-13700H`（14 物理核 / 20 逻辑线程） |
| **物理内存 (RAM)** | 16 GB（可用物理内存约 `16,395,012 KB`） |
| **宿主机操作系统** | `Windows 11 家庭中文版`（`Windows-11-10.0.26300-SP0`） |
| **容器运行时** | `Docker Desktop 29.9.3`（WSL2 Linux Engine，独立 Compose 项目 `fluxgate_m6_bench`） |
| **Python 运行时** | `Python 3.12.16`（Windows 原生 `ProactorEventLoop` / IOCP，未使用仅支持 Linux/macOS 的 `uvloop`） |
| **核心组件版本** | `FastAPI 0.165.0` · `Uvicorn 0.54.0` · `SQLAlchemy 2.1.9 (asyncmy)` · `redis-py 8.2.0` · `HTTPX 0.29.0` · `tiktoken 0.14.0` · `Locust 2.47.0` |
| **持久化存储版本** | `MySQL 8.0.46`（`InnoDB`，`utf8mb4`） · `Redis 7.4.12`（`--appendonly yes --appendfsync everysec`） |
| **本地受测进程拓扑** | **单机同环回（`127.0.0.1`）共驻**：`1x` 单进程 `uvicorn fluxgate.main:app`（`--no-access-log --log-level warning`） + `1x` 独立后台进程 `python -m fluxgate.workers`（并发运行 `BillingConsumer`、`LogBatchWriter`、`Reconciler`） + `2x` 独立 `mock_upstream` 进程（Primary `priority=0`、Backup `priority=1`） + `1x` `locust --headless` 压测施压进程 |

### 1.2 网关与后台 Worker 关键运行参数

实测运行器 [`scripts/run_benchmark.py`](../scripts/run_benchmark.py) 使用如下受控参数拉起完整本地栈：

| 参数项 | 实测设定值 | 说明 |
| :--- | :--- | :--- |
| `MYSQL_POOL_SIZE` / `MYSQL_MAX_OVERFLOW` | `20` / `30` | 网关与 Worker 各自上限 `50` 条异步 MySQL 连接 |
| `REDIS_MAX_CONNECTIONS` | `200` | 异步 Redis 连接池上限 |
| `CB_WINDOW_SECONDS` / `CB_FAILURE_THRESHOLD` | `60s` / `5` | 60s 滑动窗口内连续 5 次可重试上游错误触发熔断 `OPEN` |
| `CB_OPEN_COOLDOWN_SECONDS` | `3s` | 缩短 `OPEN` 冷却窗口至 `3s` 以便在标准档套件 4 中实测完整冷却自愈闭环（生产默认 `30s`） |
| `ROUTER_MAX_RETRIES` / `ROUTER_FAILOVER_TIMEOUT_SECONDS` | `2` / `30.0s` | 首包前最多 3 次真实上游尝试，总超时预算 `30s` |
| `BILLING_BLOCK_MS` / `LOG_WRITER_FLUSH_INTERVAL_MS` | `200ms` / `200ms` | 账务消费阻塞轮询与审计日志最大攒批刷盘周期（批量阈值仍为 `200` 条） |

### 1.3 Mock 上游延迟模型设计说明

在套件 1（Locust 阶梯吞吐压测）中，上游 `mock_upstream` 统一配置为：

```json
{
  "first_token_delay_ms": 5,
  "first_token_jitter_ms": 0,
  "tokens_per_second": 0.0,
  "output_tokens": 16,
  "include_usage": true
}
```

**为什么将 `first_token_delay_ms` 设为极低的 `5ms` 且不限制吐字速率（`tokens_per_second=0.0`）？**
真实云端大模型推理通常自带 `300ms ~ 2000ms` 的 GPU 首字排队延迟与 `30 ~ 100 tok/s` 的生成耗时。若在网关基准压测中混入数百毫秒的人工睡眠，客户端测得的延迟将有 95% 以上被上游 `asyncio.sleep` 掩盖，无法暴露网关自身的热路径瓶颈。将上游首包固定为 `5ms` 并连续吐出完整的 `18` 帧标准 OpenAI SSE 事件（`role` 首帧 + `16` 个内容 Token 帧 + `finish_reason` 帧 + `usage` 帧 + `[DONE]`），能够**剥离外部模型推理等待，纯粹压测 FluxGate 网关自身的鉴权缓存、`tiktoken` 分词、Fernet 解密、SSRF 守卫连接池、4 次 Redis Lua `EVALSHA` 原子调用、SSE 逐块解析透传与双 Stream 异步落库开销**。

### 1.4 一键可复现命令

> **安全门禁提示**：`scripts/explain_audit.py` 与 `scripts/run_benchmark.py` 在入口处均内置了非空存储保护门禁（核验 MySQL 7 张业务表存在且行数为空，`run_benchmark.py` 同时核验 Redis `auth:`/`quota:`/`stream:`/`rl:`/`conc:`/`cb:` 等业务前缀无残留）。请像下方示例一样使用独立的空测试容器运行；若复用已有数据的本地测试库并确认允许清空，需显式传入 `--force-clean`。

```powershell
conda activate fluxgate

# 1. 启动隔离的空 MySQL 8.0 与 Redis 7 容器并完成 Alembic 迁移
$env:MYSQL_HOST_PORT = "23376"
$env:REDIS_HOST_PORT = "26449"
docker compose -p fluxgate_m6_bench up -d --wait mysql redis

$env:MYSQL_DSN = "mysql+asyncmy://fluxgate:fluxgate@127.0.0.1:23376/fluxgate?charset=utf8mb4"
$env:REDIS_URL = "redis://127.0.0.1:26449/0"
$env:PYTHONPATH = "$PWD\src;$PWD"
python -m alembic upgrade head

try {
    # 2. 串行执行实测 A：60,000+ 行倾斜数据集 EXPLAIN / EXPLAIN ANALYZE 前后对比审计
    python scripts/explain_audit.py `
        --rows 60000 --output benchmarks/results/explain_audit.json

    # 3. 串行执行实测 B：标准档全链路 Locust 阶梯压测 + 限流 + 零超扣 + 故障转移熔断套件
    python scripts/run_benchmark.py `
        --output benchmarks/results/latest_benchmark.json
} finally {
    # 4. 完整销毁压测隔离容器、网络与数据卷
    docker compose -p fluxgate_m6_bench down -v
}
```

---

## 2. 数据面并发阶梯吞吐与尾延迟实测（Locust 混合负载）

### 2.1 负载模型与阶梯总览

压测采用 4 个已注资租户轮询签发的 `API Key`、零思考间隔（`wait_time = between(0.0, 0.0)`），按 **70% `POST /v1/chat/completions [stream]`（SSE 流式） : 25% `POST /v1/chat/completions [sync]`（非流式 JSON） : 5% `GET /v1/models`** 混合施压，依次运行 `20`、`50`、`100` 并发用户三个阶梯（每档持续 `12s`）。自定义 `SSE / chat_sse_ttft` 事件在解析器捕获首个合法 SSE JSON 数据块瞬间独立上报，并通过 [`parse_locust_stats_csv`](../benchmarks/__init__.py) 与真实 HTTP 请求数严格分离（杜绝 `Aggregated` 行双重计数）。

#### 表 2-1：混合负载阶梯总吞吐、整体响应时间与独立 `chat_sse_ttft` 分布

| 并发用户 (`users`) | 持续时长 | 真实 HTTP 总请求数 | 失败数 / 错误率 | 实际吞吐 (`QPS`) | 整体延迟 Avg (`ms`) | 整体 P50 (`ms`) | 整体 P95 (`ms`) | 整体 P99 (`ms`) | 整体 Max (`ms`) | `chat_sse_ttft` 样本数 | `TTFT` Avg (`ms`) | `TTFT` P50 (`ms`) | `TTFT` P95 (`ms`) | `TTFT` P99 (`ms`) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **20** | `12s` | `1,389` | `0` (`0.00%`) | **`125.697`** | `157.752` | `158.169` | `197.341` | `216.661` | `263.354` | `920` | `162.815` | `160.000` | `200.000` | `210.000` |
| **50** | `12s` | `1,226` | `0` (`0.00%`) | **`111.237`** | `438.960` | `423.076` | `644.813` | `787.827` | `1,157.887` | `870` | `453.988` | `430.000` | `650.000` | `800.000` |
| **100** | `12s` | `1,135` | `0` (`0.00%`) | **`94.220`** | `998.286` | `868.062` | `1,882.665` | `2,655.468` | `3,388.849` | `766` | `1,034.059` | `880.000` | `1,900.000` | `2,800.000` |

#### 表 2-2：各端点分项吞吐与延迟明细

| 并发档位 | 端点名称 | 请求数 | 失败数 | 分项 QPS | Min (`ms`) | Avg (`ms`) | P50 (`ms`) | P95 (`ms`) | P99 (`ms`) | Max (`ms`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **20u** | `POST /v1/chat/completions [stream]` | `920` | `0` | `83.255` | `122.443` | `163.242` | `160.0` | `200.0` | `210.0` | `257.700` |
| **20u** | `POST /v1/chat/completions [sync]` | `401` | `0` | `36.288` | `128.288` | `162.755` | `160.0` | `190.0` | `230.0` | `263.354` |
| **20u** | `GET /v1/models` | `68` | `0` | `6.154` | `42.199` | `53.966` | `53.0` | `65.0` | `75.0` | `74.748` |
| **50u** | `POST /v1/chat/completions [stream]` | `870` | `0` | `78.937` | `212.279` | `454.271` | `430.0` | `650.0` | `800.0` | `1,157.887` |
| **50u** | `POST /v1/chat/completions [sync]` | `298` | `0` | `27.038` | `273.715` | `455.920` | `440.0` | `640.0` | `760.0` | `838.388` |
| **50u** | `GET /v1/models` | `58` | `0` | `5.262` | `62.644` | `122.143` | `120.0` | `150.0` | `160.0` | `159.614` |
| **100u** | `POST /v1/chat/completions [stream]` | `766` | `0` | `63.588` | `298.948` | `1,034.329` | `880.0` | `1,900.0` | `2,800.0` | `3,388.849` |
| **100u** | `POST /v1/chat/completions [sync]` | `307` | `0` | `25.485` | `349.895` | `1,066.999` | `960.0` | `1,900.0` | `2,500.0` | `2,739.191` |
| **100u** | `GET /v1/models` | `62` | `0` | `5.147` | `100.169` | `212.737` | `210.0` | `280.0` | `480.0` | `479.609` |

#### 表 2-3：`/metrics` 实时可观测快照与双 Stream 削峰排空核验

| 采样节点 | `fluxgate_http_requests_total` | `fluxgate_proxy_requests_total` | `stream:billing_ledger` 待消费积压 (`XLEN`) | `billing_dlq` 死信条数 | 套件结束后异步排空对账结果 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **20u 结束瞬间** | `1,497.0` | `1,404.0` | `810`（PEL `47`） | `0` | — |
| **50u 结束瞬间** | `2,845.0` | `2,692.0` | `1,598`（PEL `48`） | `0` | — |
| **100u 结束瞬间** | `4,044.0` | `3,829.0` | `1,935`（PEL `14`） | `0` | **耗时 `34.893s` 100% 排空：`CONSUME` 流水 `3,829` 条 == `request_logs` `3,829` 条 == 代理总请求数 `3,829`** |

> 注：`fluxgate_proxy_requests_total = 3,829` 包含压测前的 `4` 次预热对话、三档正式采样期完成的 `3,562` 次对话（`1,321 + 1,168 + 1,073`）以及三轮 Locust `--stop-timeout 5` 优雅停机收尾期间正常完结的在途请求；`LogBatchWriter` 在压测全程将 `request_logs` 的 PEL Pending 控制在 `0 ~ 36` 条，体现了单条 200 值 `Bulk Insert` 相对逐笔 ACID 账务事务约两个数量级的落库吞吐优势。

### 2.2 吞吐曲线与尾延迟成因深度工程解读

1. **闭环零等待模型下的 Little's Law 饱和拐点（`20u` 即达单进程峰值 `125.697 QPS`）**：
   Locust 配置为 `wait_time = 0.0s` 的严格闭环模型，由利特尔法则 $L = \lambda \cdot W$ 可知：当单进程 Uvicorn 事件循环在 `20` 并发即触及处理能力上限 $\lambda_{\max} \approx 125.7\text{ req/s}$ 时（验算：$20 / 0.1578\text{s} \approx 126.7\text{ req/s}$），继续把并发用户翻倍至 `50u` 与 `100u` 并不会增加单核 Python 解释器的指令吞吐，反而使协程就绪队列长度按比例线性拉长（`157.8ms` $\to$ `439.0ms` $\to$ `998.3ms`）。
2. **单次对话请求在网关热路径上的真实操作拆解**：
   每次 `POST /v1/chat/completions` 在单进程 Python `asyncio` 事件循环中需串行协同完成：
   - L1 `TTLCache` 鉴权与 `PricingCache` 命中 + `tiktoken` (`cl100k_base`) Prompt 编码估算；
   - **4 次跨宿主机↔WSL2 容器网络边界的 Redis Lua `EVALSHA` 原子调用**（`rate_limit.lua` 限流准入、`quota_prefreeze.lua` 预冻结、`cb_acquire.lua` 熔断准入、`cb_record.lua` + `quota_settle.lua` 盾牌结算与双 Stream `XADD`）；
   - **1 次短会话 MySQL `JOIN` 查询**（`load_candidates` 读取启用渠道与模型映射后立即归还连接）+ `Fernet`（AES-128-CBC + HMAC-SHA256）渠道密钥解密；
   - 自定义 SSRF 防护 `httpcore` 出站传输层建连/复用 + `18` 帧 SSE 字节流增量解析与零重序列化转发。
   对比无需限流、预冻结、Fernet 与上游转发的 `GET /v1/models`（`20u` 下 Avg 仅 `53.966ms`、P99 `75.0ms`），清晰印证了数据面重治理路径与轻量只读路径的开销分层。
3. **Windows 平台与单机共驻压测的三重外部放大因子**：
   - **Windows `ProactorEventLoop` 与无 `uvloop`**：Windows 下 Python 标准库 IOCP 事件循环与 `socket` 调度的单协程切换开销显著高于 Linux `epoll + uvloop`；
   - **Docker Desktop WSL2 端口转发损耗**：网关运行在 Windows 宿主机，而 MySQL `23376` 与 Redis `26449` 运行在 WSL2 Linux VM 内，每次 SQL/Lua 网络往返均需穿越 Windows Host ↔ Hyper-V 虚拟交换机代理；同时在 `100u` 并发下，瞬时在途选路协程对 `max_connections = 50`（`20 + 30`）的 MySQL 连接池形成二次排队，推高了 P99 尾延迟（`2,655.468ms`）；
   - **同机 5 进程 CPU 与环回栈竞争**：Locust（`gevent` 协程池逐帧解析 SSE）、网关、双 Mock 上游及持续向 MySQL 提交 `fsync` 事务的 `BillingConsumer` 共享同一台笔记本的环回接口。即便在 `100` 并发饱和施压下，**全阶梯 `3,750` 次 HTTP 请求依然保持 `0` 失败、无连接泄漏、无账单丢失**。在生产 Linux 环境采用多进程 `uvicorn --workers 8 --loop uvloop` 部署并为 `load_candidates` 增设 5s 短 TTL L1 缓存后，网关层吞吐可随 CPU 核心数近似线性水平扩展。

---

## 3. 多维原子限流准确率实测

套件 2（`suite_2_rate_limit_accuracy`）针对 [`rate_limit.lua`](../src/fluxgate/storage/redis/lua/rate_limit.lua) 的三个正交治理维度分别注入突发超额流量，实测结果如下：

| 限流维度与 Redis 数据结构 | 策略阈值配置 | 突发并发请求数 | 实测放行数 (`HTTP 200`) | 实测拦截数 (`HTTP 429`) | 错误体 `error.param` | 拦截准确率 / 资源归零核验 |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **API Key RPM 滑动窗口**<br/>`rl:rpm:{key_id}` (`ZSET`) | `rpm_limit = 20` | `50` 并发同步请求 | **`20`** | **`30`** | `"requests"` | **准确率 `100.0%` (`1.0`)**；严格放行前 20 个，零超放 |
| **API Key TPM 令牌桶**<br/>`rl:tpm:{key_id}` (`Hash`) | 单请求预估 `113` Token<br/>`tpm_limit = 339`（恰好 3 倍） | `10` 并发同步请求<br/>（`max_tokens = 100`） | **`3`** | **`7`** | `"tokens"` | **准确率 `100.0%` (`1.0`)**；桶耗尽瞬间精准拒绝其余 7 个 |
| **租户并发活跃流租约**<br/>`conc:tenant:7` (`ZSET`) | `concurrency_limit = 4`<br/>上游流持续约 `600ms` | `16` 并发 SSE 流式请求 | **`4`** | **`12`** | `"concurrency"` | **准确率 `100.0%`**；流结束后实测 `ZCARD conc:tenant:7 == 0`（`zero_lease_leak = true`） |

**核心机制验证结论**：
- 三维判定在单次 `EVALSHA` 内具备严格的**全有或全无（All-or-Nothing）原子性**：被任一维度 `429` 拦截的请求均未污染其余两个维度的配额，且未发起任何上游连接。
- 流式请求移交结算权（`lease.handoff_to_settlement()`）后，由 `asyncio.shield` 保护的 `quota_settle.lua` 原子执行 `ZREM conc:tenant:{tid}`，实测全部活跃流结束后并发槽 `ZCARD` 精确归零，零租约泄漏。

---

## 4. 高并发紧预算“零超扣”与第 1.3 节不变式数学与实测证明

### 4.1 资金一致性不变式数学表达

依据 [`DEV_SPEC.md`](../DEV_SPEC.md) 第 1.3 节，在任意时刻 $t$，对任意租户 $i$ 恒满足：

$$\text{MySQL.balance}_i(t) - \sum_{e \in \text{UnpersistedStream}_i(t)} \text{amount}(e) = \text{Redis.balance}_i(t) + \sum_{r \in \text{Inflight}_i(t)} \text{max\_freeze}(r)$$

当在途流式请求全部结束（$\text{Inflight}_i = \emptyset$）且 `BillingConsumer` / `LogBatchWriter` 排空队列（$\text{UnpersistedStream}_i = \emptyset$）后，上式严格收敛为**三方闭环守恒恒等式**：

$$\text{Redis.balance}_i = \text{MySQL.balance}_i \ge 0$$

$$\text{InitialBalance}_i - \text{MySQL.balance}_i = \sum \text{QuotaLedgers}_{\text{CONSUME}, i} = \sum \text{RequestLogs}_{\text{cost\_micros}, i}$$

### 4.2 紧预算并发冲击参数与高频在途余额采样结果

套件 3（`suite_3_zero_overdraft_invariant`）创建 **5 个独立紧预算租户**（`tenant_id = 8..12`），在 10ms 高频协程持续监控 `MGET quota:balance:*` 的同时，瞬时并发轰击 **150 个混合请求**（每租户 30 个：`15` 条 SSE 流式 + `15` 条非流式 JSON）：

- **计费参数与紧预算水位**：`input_micros_per_1m = 2,000,000`、`output_micros_per_1m = 8,000,000`；请求 `prompt_tokens_estimated = 17`、`max_tokens = 32`，由纯整数向上取整公式 `calc_token_cost_micros` 得单次最大预冻结额 **`max_freeze_micros = 290` 微元**；每租户初始充值 **`initial_balance = 4 × 290 + 17 = 1,177` 微元**（初始最多仅允许同时冻结 4 笔请求，余 `17` 微元不足第 5 笔）。
- **网关响应分布**：`150` 个并发请求中，**`30` 个返回 `HTTP 200`**（每租户恰好 `6` 个），**`120` 个返回 `HTTP 402` (`code = "insufficient_quota"`)**，非预期状态码数 **`0`**。
- **高频在途 `Redis.balance` 采样证明**：以 `10ms` 间隔共执行 `123` 轮采样（累计 `383` 个租户余额样本），实测**在途最小热余额 `min_sampled_redis_balance_micros = 7` 微元（`>= 0`），负值出现次数严格为 `0`！**
- **为什么初始仅够预冻结 4 次（`1,177` 微元），最终每租户能安全完成 `6` 次调用且最低采样余额恰好为 `7` 微元？**
  这正是“预冻结防透支 + 多退少补实时回笼额度”闭环的实测铁证：上游实际返回 `11` Prompt Token + `16` Completion Token，实际净消费 `actual_cost = 11×2 + 16×8 = 150` 微元。首波 `4` 个并发请求原子冻结 `4 × 290 = 1,160` 微元后，热余额降至 `17` 微元并精准拦截超额并发；约十余毫秒后前 `2` 笔请求率先完成并经 `quota_settle.lua` 退回差额 `2 × (290 - 150) = 280` 微元，热余额回升至 `17 + 280 = 297` 微元，使第 5 笔在途到达请求成功预冻结 `290` 微元——**此刻热余额瞬时触达全局最低点 `297 - 290 = 7` 微元（被 10ms 采样器精确捕获！）**；随后其余请求陆续退回差额使第 6 笔请求完成结算，最终余额停留在 `1,177 - 6 × 150 = 277` 微元（`< 290`，无法再发起第 7 笔预冻结）。既实现了 **100% 零透支**，又避免了预估值长期锁死可用资金。

### 4.3 五租户异步落库三方核对与 `Reconciler` 审计明细

| 租户 ID (`tenant_id`) | 初始充值 (`micros`) | 最终 `MySQL.balance` (`micros`) | 最终 `Redis.balance` (`micros`) | MySQL 实际扣减额 (`micros`) | `CONSUME` 流水笔数 / 总额 (`micros`) | `request_logs` 笔数 / 总额 (`micros`) | 三方最大账实偏差 (`discrepancy_micros`) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`8`** | `1,177` | `277` | `277` | `900` | `6` 笔 / `900` | `6` 条 / `900` | **`0`** |
| **`9`** | `1,177` | `277` | `277` | `900` | `6` 笔 / `900` | `6` 条 / `900` | **`0`** |
| **`10`** | `1,177` | `277` | `277` | `900` | `6` 笔 / `900` | `6` 条 / `900` | **`0`** |
| **`11`** | `1,177` | `277` | `277` | `900` | `6` 笔 / `900` | `6` 条 / `900` | **`0`** |
| **`12`** | `1,177` | `277` | `277` | `900` | `6` 笔 / `900` | `6` 条 / `900` | **`0`** |

显式触发一轮分布式锁单实例 `Reconciler.run_once()` 全局巡检：
- 扫描活跃已注资租户总数（含套件 1~3 累计创建的全部租户）：**`12` 个**；
- 检测到账实漂移租户数（`drift_detected_count`）：**`0`**；
- 触发修复租户数（`tenants_repaired`）：**`0`**；
- 全局最大绝对偏差微元（`max_abs_drift_micros`）：**`0` 微元**。

---

## 5. 上游故障注入无感切换与分布式三态熔断恢复实测

套件 4（`suite_4_failover_and_circuit_breaker`）配置主渠道 `channel_id = 6`（`priority = 0`）与备用渠道 `channel_id = 7`（`priority = 1`），熔断阈值 `CB_FAILURE_THRESHOLD = 5`、冷却时间 `CB_OPEN_COOLDOWN_SECONDS = 3s`，分三阶段验证高可用路由与 [`cb_acquire.lua`](../src/fluxgate/storage/redis/lua/cb_acquire.lua) / [`cb_record.lua`](../src/fluxgate/storage/redis/lua/cb_record.lua) 状态机：

### 5.1 全阶段实测指标汇总

| 实测阶段 | 注入条件与并发规模 | 客户端成功数 / 成功率 | 主渠道 (`id=6`) 实际收到请求数 | 备渠道 (`id=7`) 实际接管请求数 | 阶段结束熔断状态 (`cb:channel:6`) | `request_logs` 落库 `fallback_count` 核验 |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **阶段 A-1：首包前容错触发熔断** | 主渠道注入 `100% HTTP 500`，发送前 `5` 个流式/同步请求 | **`5 / 5` (`100.0%`)** | **`5`**（全部返回 500） | **`5`**（首包前无感重试接管） | `"closed"` $\to$ **`"open"`** | **`5` 条记录 `fallback_count = 1`**（真实发生跨渠道重试） |
| **阶段 A-2：`OPEN` 态快速跳过** | 熔断已 `OPEN`，并发发送后续 `20` 个混合请求 | **`20 / 20` (`100.0%`)** | **`0`**（`primary_requests_while_open = 0`） | **`20`**（零重试直达备渠道） | 保持 **`"open"`** | **`20` 条记录 `fallback_count = 0`**（熔断跳过不消耗重试配额） |
| **阶段 B：冷却到期 `HALF_OPEN` 唯一单探测自愈** | 恢复主渠道健康（设 `400ms` 首字延迟使并发重叠），等 `3s` 冷却到期后**同时发起 `20` 并发请求** | **`20 / 20` (`100.0%`)** | **严格仅 `1` 个！**（`primary_probe_requests = 1`） | **`19`**（其余 19 个见探测锁占用立即切备） | `"open"` $\to$ `"half_open"` $\to$ **`"closed"`** | `20` 条均 `fallback_count = 0`（1 条记主渠道，19 条记备渠道） |
| **阶段 C：恢复后主路回归验证** | 熔断已回 `CLOSED`，发送 `1` 个请求验证选路优先级恢复 | **`1 / 1` (`100.0%`)** | **`1`** | **`0`** | 保持 **`"closed"`** | `1` 条记主渠道 `id=6`，`fallback_count = 0` |

### 5.2 核心工程价值解读

1. **客户端 100% 零感知（`46 / 46` 请求全部 `HTTP 200`）且严守单次预冻结契约**：由于网关坚持“收到上游首个合法 SSE 数据事件后才向客户端发送 `200` 响应头”，前 5 次主渠道 `500` 错误被完全屏蔽在首包前窗口内，且共享同一个 `Reservation` 完成结算，绝无二次扣费。
2. **`OPEN` 快速跳过与 `fallback_count` 精确区分**：审计表 `request_logs` 实测共落库 `46` 条记录，其中**仅触发熔断前的 `5` 条 `fallback_count == 1`，其余 `41` 条均为 `fallback_count == 0`**（主渠道命中 `2` 条，备渠道命中 `44` 条），证明熔断 `OPEN` 后网关在纯内存/Redis 层微秒级短路主渠道，彻底消除了对故障上游的无效连接轰击。
3. **高并发 `HALF_OPEN` 唯一单探测防惊群**：在 `3s` 冷却刚到期的瞬间注入 `20` 个严格重叠的并发请求，`cb_acquire.lua` 原子授予了唯一 `probe_id`，实测主渠道仅收到 **`1`** 个探测请求，其余 **`19`** 个并发请求零等待旁路至备渠道，探测成功后原子推进 `epoch` 并恢复 `CLOSED`。

---

## 6. 慢 SQL `EXPLAIN` / `EXPLAIN ANALYZE` 复合索引调优实测对比

### 6.1 倾斜数据集构造与评测方法

实测脚本 [`scripts/explain_audit.py`](../scripts/explain_audit.py) 在 `MySQL 8.0.46` 中构造模拟真实生产数据倾斜的大规模基准集（造数耗时 `22.674s`）：
- **`quota_ledgers`（共 `60,001` 行）**：租户 `1` 在最小主键 `id` 处仅写入 **`1` 条 `RECHARGE`（充值）**，随后连续追加 **`60,000` 条 `CONSUME`（对话扣费）**——精确复现生产环境“开户充值极低频、流式调用极高频（`1 : 60,000`）”的极端偏斜分布。
- **`request_logs`（共 `60,050` 行）**：跨 `30` 天窗口写入租户 `1` 的 **`60,000` 条高频日志**，其间等距穿插低频租户 `2` 的 **`50` 条稀疏日志**（取租户 `2` 第 2 页真实游标 `id < 37231`），并在最近 `2` 天统计窗口内交替分布 `gpt-4o-mini` 与 `deepseek-chat`（命中行数 `4,004` 行）。
- **公平测量流程**：在 `0002_binary_identifier_collation`（调优前）与 `0003_m6_query_indexes`（调优后）两个迁移版本下分别执行 `ANALYZE TABLE quota_ledgers, request_logs` 刷新统计信息，每条 SQL 先跑 **3 次预热 Buffer Pool**，再连续执行 **3 次 `EXPLAIN ANALYZE` 取中位数耗时**。

### 6.2 Q1 ~ Q4 调优前后执行计划与实测耗时总表

| 查询 ID 与业务场景 | 迁移版本 | `type` | 实际命中索引 (`key`) | 优化器预估 `rows` (`filtered`) | `Extra` 关键特征 | `EXPLAIN ANALYZE` 实际最大扫描行数 | 首行耗时 `first_ms` | **中位数总耗时 `actual_ms`** | **真实加速比 (`Speedup`)** |
| :--- | :---: | :---: | :--- | :---: | :--- | :---: | :---: | :---: | :---: |
| **Q1：充值水位聚合点查**<br/>`COALESCE(MAX(id), 0)` | `0002` (前) | `ref` | `idx_tenant_id_id` | `29,830` (`10.0%`) | `Using where` | `60,001` | `28.1000` | **`28.1000 ms`** | — |
| **Q1：充值水位聚合点查**<br/>目标索引 `idx_tenant_type_id` | `0003` (后) | `ref` | **`idx_tenant_type_id`** | **`1`** (`100.0%`) | **`Using index`** | **`1`** | `0.0068` | **`0.0068 ms`** | **`4,114.20x`** |
| **Q2：租户按类型账单游标分页**<br/>`change_type='RECHARGE' ORDER BY id DESC LIMIT 21` | `0002` (前) | `range` | `PRIMARY` | `29,830` (`10.0%`) | `Using where; Backward index scan` | `60,001` | `14.1000` | **`14.1000 ms`** | — |
| **Q2：租户按类型账单游标分页**<br/>目标索引 `idx_tenant_type_id` | `0003` (后) | `range` | **`idx_tenant_type_id`** | **`1`** (`100.0%`) | **`Using index condition`** | **`1`** | `0.0089` | **`0.0102 ms`** | **`1,382.35x`** |
| **Q3：低频租户请求日志游标分页**<br/>`tenant_id=2 AND id<:cur ORDER BY id DESC LIMIT 21` | `0002` (前) | `ref` | `idx_tenant_created` | `50` (`50.0%`) | `Using index condition; Using filesort` | `30` | `0.0588` | **`0.0608 ms`** | — |
| **Q3：低频租户请求日志游标分页**<br/>目标索引 `idx_reqlog_tenant_id_id` | `0003` (后) | `range` | **`idx_reqlog_tenant_id_id`** | `30` (`100.0%`) | **`Using index condition`（零 `filesort`）** | **`21`** | `0.0143` | **`0.0335 ms`** | **`1.81x`**（首行 **`4.11x`**） |
| **Q4：全局跨租户按天按模型聚合报表**<br/>最近 2 天半开时间窗 `GROUP BY day, model` | `0002` (前) | `ALL` | `NULL`（全表扫描） | `59,606` (`11.11%`) | `Using where; Using temporary; Using filesort` | `60,050` | `12.3000` | **`12.3000 ms`** | — |
| **Q4：全局跨租户按天按模型聚合报表**<br/>目标索引 `idx_reqlog_created_model` | `0003` (后) | `range` | **`idx_reqlog_created_model`** | **`4,004`** (`100.0%`) | `Using index condition; Using temporary; Using filesort` | **`4,004`** | `3.7100` | **`3.7100 ms`** | **`3.32x`**（扫描行降 **`93.33%`**） |

> 注：表中 `Speedup`（对应 `explain_audit.json` 的 `speedup_x`）基于未四舍五入的原始 `EXPLAIN ANALYZE` 树微秒级中位数耗时计算（如 Q1 调优后原始耗时 `0.00683 ms`，`28.1 / 0.00683 = 4,114.20x`），表格中的 `first_ms` 与 `actual_ms` 展示保留 4 位小数（如 `0.0068 ms`）。

### 6.3 `EXPLAIN ANALYZE` 原始物理算子对比与 B+ 树调优原理解析

#### 1. Q1 & Q2：`idx_tenant_type_id (tenant_id ASC, change_type ASC, id DESC)` —— **4,114.20x 与 1,382.35x 加速**

```text
[Q1 Before 0002]
-> Aggregate: max(quota_ledgers.id)  (cost=909 rows=1) (actual time=28.1..28.1 rows=1 loops=1)
    -> Filter: (quota_ledgers.change_type = 'RECHARGE')  (cost=611 rows=2983) (actual time=28.1..28.1 rows=1 loops=1)
        -> Index lookup on quota_ledgers using idx_tenant_id_id (tenant_id=1)  (cost=611 rows=29830) (actual time=0.0666..26 rows=60001 loops=1)

[Q1 After 0003]
-> Aggregate: max(quota_ledgers.id)  (cost=1.2 rows=1) (actual time=0.00677..0.00683 rows=1 loops=1)
    -> Covering index lookup on quota_ledgers using idx_tenant_type_id (tenant_id=1, change_type='RECHARGE')  (cost=1.1 rows=1) (actual time=0.00465..0.00556 rows=1 loops=1)
```

```text
[Q2 Before 0002]
-> Limit: 21 row(s)  (cost=5981 rows=21) (actual time=14.1..14.1 rows=1 loops=1)
    -> Filter: ((quota_ledgers.tenant_id = 1) and (quota_ledgers.change_type = 'RECHARGE') and (quota_ledgers.id < 60002))  (cost=5981 rows=2983) (actual time=14.1..14.1 rows=1 loops=1)
        -> Index range scan on quota_ledgers using PRIMARY over (id < 60002) (reverse)  (cost=5981 rows=29830) (actual time=0.0298..11.5 rows=60001 loops=1)

[Q2 After 0003]
-> Limit: 21 row(s)  (cost=0.71 rows=1) (actual time=0.00886..0.0102 rows=1 loops=1)
    -> Index range scan on quota_ledgers using idx_tenant_type_id over (tenant_id = 1 AND change_type = 'RECHARGE' AND 60002 < id), with index condition: ((quota_ledgers.tenant_id = 1) and (quota_ledgers.change_type = 'RECHARGE') and (quota_ledgers.id < 60002))  (cost=0.71 rows=1) (actual time=0.00849..0.00978 rows=1 loops=1)
```

- **B+ 树原理剖析**：在 `0002` 中，`idx_tenant_id_id (tenant_id, id DESC)` 缺少 `change_type` 列。由于唯一一笔 `RECHARGE` 位于表底部最小 `id`，Q1 沿 `idx_tenant_id_id` 查找时被迫做 **60,001 次聚簇索引回表** 校验 `change_type = 'RECHARGE'`（耗时 `28.1ms`）；而 Q2 因优化器误判 `LIMIT 21` 很快就能凑齐，选择了沿聚簇索引 `PRIMARY` 逆序全表扫描（`Backward index scan`，同样扫满 `60,001` 行耗时 `14.1ms`）。
- 升级 `0003` 引入 `(tenant_id ASC, change_type ASC, id DESC)` 后：前两列等值条件直接将 B+ 树定位到 `(1, 'RECHARGE')` 子树，且第 3 列 `id` 按 **MySQL 8.0 原生降序（`DESC`）** 物理存储。Q1 所需三列全部包含在二级索引叶子节点中，实现 **100% 覆盖索引查找（`Covering index lookup` / `Using index`）**，零回表、仅读 `1` 行，耗时骤降至 **`6.8 微秒`（`0.0068ms`）**；Q2 直接沿降序索引顺序读取 `1` 行即止，耗时 **`10.2 微秒`（`0.0102ms`）**，复杂度从 $O(N_{\text{consume}})$ 根治为严格 $O(1)$ / $O(\text{LIMIT})$。

#### 2. Q3：`idx_reqlog_tenant_id_id (tenant_id ASC, id DESC)` —— **消除 `Using filesort` 与深水区退化**

```text
[Q3 Before 0002]
-> Limit: 21 row(s)  (cost=15 rows=21) (actual time=0.0588..0.0608 rows=21 loops=1)
    -> Sort: request_logs.id DESC, limit input to 21 row(s) per chunk  (cost=15 rows=50) (actual time=0.0585..0.0597 rows=21 loops=1)
        -> Index lookup on request_logs using idx_tenant_created (tenant_id=2), with index condition: (request_logs.id < 37231)  (cost=15 rows=50) (actual time=0.017..0.0507 rows=30 loops=1)

[Q3 After 0003]
-> Limit: 21 row(s)  (cost=13.8 rows=21) (actual time=0.0143..0.0335 rows=21 loops=1)
    -> Index range scan on request_logs using idx_reqlog_tenant_id_id over (tenant_id = 2 AND 37231 < id), with index condition: ((request_logs.tenant_id = 2) and (request_logs.id < 37231))  (cost=13.8 rows=30) (actual time=0.014..0.0324 rows=21 loops=1)
```

- **B+ 树原理剖析**：在 `0002` 下，虽然 `idx_tenant_created (tenant_id, created_at DESC)` 能过滤出低频租户 `2` 的记录，但二级索引按 `created_at` 排序而非 `id DESC` 排序，因此必须把满足 `id < 37231` 的全部 `30` 行读出后执行内存归并排序（`Sort: request_logs.id DESC` / `Extra: Using filesort`），导致首行输出延迟（`0.0588ms`）接近总耗时。若该租户历史累积至 `50,000` 行，每次翻页都将扫描并排序数万行（或被迫走 `PRIMARY` 逆序扫过其他租户百万行记录）。
- 升级 `0003` 后，`idx_reqlog_tenant_id_id (tenant_id ASC, id DESC)` 在 `tenant_id = 2` 分区内天然按 `id DESC` 物理有序，优化器彻底移除 `Sort` 算子（`using_filesort: false`），精确扫描 **`21` 行**即触发 `Limit` 短路返回，首行响应从 `0.0588ms` 降至 **`0.0143ms`（提速 `4.11x`）**，总耗时降至 **`0.0335ms`（提速 `1.81x`）**，且随租户历史行数增长永远保持 $O(\text{LIMIT})$ 常数时间。

#### 3. Q4：`idx_reqlog_created_model (created_at ASC, model ASC)` —— **消除 `type=ALL` 全表扫描，扫描行数缩减 93.33%**

```text
[Q4 Before 0002]
-> Sort: `day` DESC, request_logs.model  (actual time=12.3..12.3 rows=4 loops=1)
    -> Table scan on <temporary>  (actual time=12.3..12.3 rows=4 loops=1)
        -> Aggregate using temporary table  (actual time=12.3..12.3 rows=4 loops=1)
            -> Filter: ((request_logs.created_at >= TIMESTAMP'2026-11-28 00:00:00') and (request_logs.created_at < TIMESTAMP'2026-11-30 00:00:00'))  (cost=6113 rows=6622) (actual time=10.2..11 rows=4004 loops=1)
                -> Table scan on request_logs  (cost=6113 rows=59606) (actual time=0.0225..8.76 rows=60050 loops=1)

[Q4 After 0003]
-> Sort: `day` DESC, request_logs.model  (actual time=3.71..3.71 rows=4 loops=1)
    -> Table scan on <temporary>  (actual time=3.7..3.7 rows=4 loops=1)
        -> Aggregate using temporary table  (actual time=3.7..3.7 rows=4 loops=1)
            -> Index range scan on request_logs using idx_reqlog_created_model over ('2026-11-28 00:00:00.000000' <= created_at < '2026-11-30 00:00:00.000000'), with index condition: ((request_logs.created_at >= TIMESTAMP'2026-11-28 00:00:00') and (request_logs.created_at < TIMESTAMP'2026-11-30 00:00:00'))  (cost=1802 rows=4004) (actual time=0.0714..2.39 rows=4004 loops=1)
```

- **最左前缀与 Sargable 半开区间原理**：全局报表查询不包含 `tenant_id` 等值条件，违反 `idx_tenant_created (tenant_id, created_at)` 的最左前缀原则，导致 `0002` 退化为 `Table scan on request_logs`（`type = ALL`，全表扫描 `60,050` 行，耗时 `12.3ms`）。
- 仓储层严禁对列施加 `DATE(created_at)` 函数（保持谓词 Sargability），将日期参数转写为 `created_at >= :start_dt AND created_at < :end_dt` 半开区间；配合 `0003` 新增的 `idx_reqlog_created_model (created_at ASC, model ASC)` 与索引条件下推（`Using index condition`），精准裁剪掉 30 天内其余 28 天的冷数据，实际扫描行数从 `60,050` 行骤降至窗口内的 **`4,004` 行（减少 `93.33%`）**，中位数耗时降至 **`3.71ms`（加速 `3.32x`）**；在生产按年累积的千万行日志表上，日/周维度报表的扫描缩减比将进一步扩大至百倍以上。
