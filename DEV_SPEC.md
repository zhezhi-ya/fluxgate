# FluxGate 开发规格说明书 (DEV_SPEC)

> **项目定位**：基于 Python (`FastAPI` + `MySQL 8.0` + `Redis 7`) 构建的**高并发大模型统一 API 网关与流式计费调度系统**。
> **版本**：v1.1（在 v1.0 基础上经统筹审计修订，修订清单见 [第 10 章](#10-审计修订记录v10--v11)；带 ⚠️ 标记的条目是尚待负责人拍板的决策，见 [第 12 章](#12-待决策事项)）

---

## 目录

1. [项目背景与核心目标](#1-项目背景与核心目标)
2. [范围边界（做什么 / 不做什么）](#2-范围边界做什么--不做什么)
3. [宏观系统架构全景](#3-宏观系统架构全景)
4. [核心业务链路时序](#4-核心业务链路时序)
5. [项目目录结构设计](#5-项目目录结构设计)
6. [核心功能模块详解](#6-核心功能模块详解)
7. [存储层设计（MySQL 表结构 + Redis Key 规范）](#7-存储层设计)
8. [技术选型与工程约定](#8-技术选型与工程约定)
9. [里程碑、验收标准与测试策略](#9-里程碑验收标准与测试策略)
10. [审计修订记录（v1.0 → v1.1）](#10-审计修订记录v10--v11)
11. [多 Agent 协作与交付规范](#11-多-agent-协作与交付规范)
12. [待决策事项](#12-待决策事项)
13. [面试高频考点映射](#13-面试高频考点映射)

---

## 1. 项目背景与核心目标

### 1.1 解决的真实痛点

企业接入多个大模型供应商（DeepSeek、通义千问、OpenAI 等）时，直接裸调官方 API 会遇到四个典型的高并发后端难题：

1. **流式计费防超扣（AI 时代的“秒杀超卖”）**：大模型采用 `SSE` 流式输出，请求发起时**无法预知最终 Token 数**。同一租户瞬间并发 50 个请求，传统“先查余额 → 调模型 → 结束后扣费”会导致余额透支。
2. **传统限流失效**：1 个 32K 上下文请求的开销相当于普通请求的数百倍，必须同时控制 **RPM（请求频率）**、**TPM（每分钟 Token）**、**并发活跃流数**。
3. **上游脆弱性**：第三方接口常见超时、`429`、`5xx` 抖动，需要熔断、重试、跨渠道降级。
4. **高频鉴权与日志写放大**：每次调用都校验密钥与配额，并记录 TTFT/延迟/Token；直写 MySQL 会打满连接池。

### 1.2 项目核心目标

**FluxGate** 提供兼容 **OpenAI Chat Completions 协议** 的异步网关：

- **统一接入**：下游只需把 OpenAI SDK 的 `base_url` 指向 FluxGate。
- **零超扣流式计费闭环**：Redis + Lua 原子预冻结 → 流式计量 → 结束/断连多退少补 → Redis Stream 异步落库 MySQL → 定时对账兜底。
- **高可用流量治理**：多级缓存鉴权、多维原子限流、分布式熔断、首包前故障转移。
- **内置压测沙箱**：自带可模拟 TTFT、逐字输出、偶发 429/500 的 **Mock LLM Server**，无需真实 Key 即可压测。

### 1.3 一致性模型（v1.1 新增，全文设计的总纲）

| 数据 | 真相源（Source of Truth） | 说明 |
| :--- | :--- | :--- |
| 租户**资金余额** | **MySQL** `tenants.balance_micros` | 经 Stream 异步落库，存在秒级延迟；**最终一致** |
| 实时**可用额度** | Redis `quota:balance:{tenant_id}` | MySQL 余额的“热副本”，负责高并发原子预冻结；**以 MySQL 为准可重建** |
| 在途冻结 | Redis `quota:reservation:{req_id}` | 仅存活于请求生命周期内，超时由对账回收 |
| 资金变动事实 | MySQL `quota_ledgers`（`request_id` 唯一） | 所有资金变动的审计依据，幂等写入 |

**核心不变式（对账与压测均以此验收）**：
`MySQL.balance − Σ(Stream 中未落库的消费) = Redis.balance + Σ(在途 reservation 的冻结额)`

---

## 2. 范围边界（做什么 / 不做什么）

**In Scope（v1）**：`POST /v1/chat/completions`（同步 + SSE 流式）、`GET /v1/models`、多租户/API Key/渠道/定价管理 API、限流、计费、路由熔断、审计日志、Mock 上游、压测。

**Out of Scope（v1 明确不做，防范围蔓延）**：`/v1/embeddings` 等其他端点；多模态/图片计费；`function calling` 的深度计费语义（仅透传）；Web 管理前端；Redis Cluster 与 MySQL 主从/分库分表（⚠️ 见决策 D2）；支付对接（充值仅为管理端 API）。

---

## 3. 宏观系统架构全景

系统分为 **数据面（高频对话代理）**、**控制面（租户/密钥/渠道/账单管理）**、**异步后台面（消费队列、批量写库、对账）**：

```mermaid
flowchart TB
    subgraph Clients["下游接入方"]
        SDK["OpenAI SDK / Agent 应用 / Locust"]
        Admin["管理员 / 租户管控请求"]
    end

    subgraph FluxGate["FluxGate 服务进程 (FastAPI ASGI，可多实例)"]
        subgraph DataPlane["数据面 /v1/*"]
            Auth["1. 多级缓存鉴权"]
            Limiter["2. 多维原子限流"]
            PreFreeze["3. 额度预冻结"]
            Router["4. 路由 + 熔断 + 首包前重试"]
            StreamProxy["5. SSE 流式代理与计量"]
            Settle["6. 幂等结算 (shielded)"]
        end
        subgraph ControlPlane["控制面 /admin/* (独立管理员鉴权)"]
            TenantAPI["租户与充值"]
            KeyAPI["API Key 签发/吊销"]
            ChannelAPI["渠道/模型/定价配置"]
            StatsAPI["账单与报表"]
        end
        Ops["/healthz /readyz /metrics"]
    end

    subgraph Storage["状态与持久化层"]
        Redis[("Redis 7 (AOF everysec)<br/>缓存 / Lua / 熔断 / Stream / PubSub")]
        MySQL[("MySQL 8.0<br/>租户 / Key / 渠道 / 定价 / 流水 / 日志")]
    end

    subgraph Workers["独立 Worker 进程 (python -m fluxgate.workers)"]
        BillingWorker["账务消费 Worker<br/>(Consumer Group + XAUTOCLAIM)"]
        LogWorker["审计日志批量落库 Worker"]
        Reaper["对账与僵尸预占回收<br/>(分布式锁单实例执行)"]
    end

    subgraph Upstreams["上游"]
        DeepSeek["DeepSeek"]
        Qwen["通义千问"]
        OpenAI["OpenAI 兼容"]
        MockLLM["Mock LLM Server"]
    end

    SDK --> Auth --> Limiter --> PreFreeze --> Router --> StreamProxy --> Settle
    Admin --> ControlPlane
    Auth <--> Redis
    Auth -.->|未命中回源| MySQL
    Limiter <--> Redis
    PreFreeze <--> Redis
    Router <--> Redis
    Settle --> Redis
    ControlPlane <--> MySQL
    ControlPlane -->|Pub/Sub 失效| Redis
    StreamProxy <--> DeepSeek & Qwen & OpenAI & MockLLM
    Redis ==>|XREADGROUP| BillingWorker ==>|ACID 事务| MySQL
    Redis ==>|XREADGROUP| LogWorker ==>|Bulk Insert| MySQL
    Reaper <--> Redis
    Reaper <--> MySQL
```

---

## 4. 核心业务链路时序

```mermaid
sequenceDiagram
    autonumber
    actor Client as 客户端
    participant GW as FluxGate 数据面
    participant Redis as Redis 7
    participant Upstream as 上游 LLM
    participant Worker as 异步 Worker
    participant MySQL as MySQL 8.0

    Client->>GW: POST /v1/chat/completions (Bearer fg-xxx, stream=true)

    Note over GW,MySQL: 阶段一：多级缓存鉴权
    GW->>GW: sha256(key) 查 L1 (TTL 5s) → L2 Redis → 回源 MySQL(单飞+互斥锁，空值防穿透)

    Note over GW,Redis: 阶段二：限流 + 额度预冻结 (两个独立 Lua，见 6.2/6.3)
    GW->>GW: 估算 prompt_tokens 与 max_freeze (max_tokens 缺省取模型默认值并设上限)
    GW->>Redis: Lua① 限流 (RPM/TPM/并发租约)
    GW->>Redis: Lua② 预冻结 (余额>=max_freeze 才扣减并建 reservation)
    alt 任一失败
        GW->>Redis: 释放已占用的限流/并发资源
        GW-->>Client: 429 / 402 标准错误 JSON (此时尚未发送 SSE 头)
    end

    Note over GW,Upstream: 阶段三：首包前连接 + 容错 (关键：拿到上游首个 chunk 之后才向客户端发响应头)
    GW->>Upstream: 异步流式请求 (渠道 A)
    alt 首包到达前 超时/429/5xx/连接失败
        GW->>Redis: 记录失败指标 (达阈值熔断 OPEN)
        GW->>Upstream: 切换渠道 B 重试 (有重试上限)
    end
    GW-->>Client: 200 + text/event-stream，开始透传 (记录 TTFT)
    loop 逐块透传
        Upstream-->>GW: data: chunk
        GW-->>Client: 透传，同时累计输出文本
    end

    Note over GW,Redis: 阶段四：结算 (asyncio.shield 包裹的 finally，正常/断连/取消均执行)
    GW->>GW: 取上游 usage；缺失则 tiktoken 兜底计算 actual_cost
    GW->>Redis: Lua③ 结算 (幂等：多退少补 + 释放并发槽 + 修正 TPM + XADD 账单/日志 Stream)

    Note over Redis,MySQL: 阶段五：异步落库与对账
    Redis-->>Worker: 消费者组拉取
    Worker->>MySQL: 单事务：INSERT quota_ledgers(唯一键幂等) + UPDATE tenants 余额(原子增量)
    Worker->>MySQL: 日志攒批 Bulk Insert
```

---

## 5. 项目目录结构设计

```text
fluxgate/                              # 工作区根目录 (H:\Project\后端)
├── DEV_SPEC.md                        # 本文档
├── README.md
├── pyproject.toml                     # 依赖 / ruff / mypy / pytest 配置
├── docker-compose.yml                 # MySQL + Redis + gateway + workers + mock_upstream
├── Dockerfile
├── .env.example
├── alembic.ini
├── migrations/                        # Alembic 迁移脚本
├── scripts/                           # 初始化管理员、造数、一键压测等辅助脚本
│
├── src/fluxgate/
│   ├── main.py                        # FastAPI 入口 (lifespan 管理连接池；优雅停机 drain 活跃流)
│   ├── config.py                      # Pydantic Settings
│   ├── logging.py                     # 结构化日志 (JSON，带 request_id)
│   ├── errors.py                      # 业务异常体系 + OpenAI 兼容错误格式
│   │
│   ├── api/
│   │   ├── middlewares/               # trace(X-Request-ID) / error_handler
│   │   ├── deps.py                    # 依赖注入 (DB/Redis/鉴权)
│   │   ├── ops.py                     # /healthz /readyz /metrics
│   │   ├── v1/                        # chat.py / models.py
│   │   └── admin/                     # auth.py(管理员鉴权) / tenants / api_keys / channels / pricing / analytics
│   │
│   ├── core/
│   │   ├── auth/key_authenticator.py
│   │   ├── ratelimit/limiter.py
│   │   ├── billing/{tokenizer,pricing,quota_manager}.py
│   │   ├── router/{load_balancer,circuit_breaker,failover_executor}.py
│   │   └── proxy/
│   │       ├── stream_proxy.py
│   │       └── adapters/{base,openai_compat,mock_adapter}.py
│   │
│   ├── storage/
│   │   ├── mysql/{session,models}.py + repositories/
│   │   └── redis/
│   │       ├── client.py              # 连接池 + Lua 脚本 SCRIPT LOAD / EVALSHA 封装
│   │       └── lua/                   # rate_limit / quota_prefreeze / quota_settle / quota_reclaim / safe_unlock
│   │
│   └── workers/
│       ├── __main__.py                # 统一入口：python -m fluxgate.workers
│       ├── billing_consumer.py
│       ├── log_batch_writer.py
│       └── reconciler.py
│
├── mock_upstream/app.py               # 可配置延迟/吐字速率/故障注入的 Mock LLM
├── benchmarks/locustfile.py
└── tests/{unit,integration,e2e}/
```

---

## 6. 核心功能模块详解

### 6.1 API Key 管理与多级缓存鉴权 (`core/auth`)

- **安全存储**：库内仅存 `key_prefix`（前 8 位）与 `key_hash = SHA-256(raw_key)`；明文仅签发时展示一次。密钥为 ≥32 字节高熵随机串，故用快速哈希即可（无需 bcrypt）；比较使用常量时间比较。
- **二级缓存**：L1 `TTLCache`（5s）+ L2 Redis（30min + 0~300s 随机抖动防雪崩）。
- **防穿透**：不存在的 Key 写哨兵 `__NULL__`（TTL 60s）。
- **防击穿**：进程内 Singleflight + Redis 短租约互斥锁（锁释放用 `safe_unlock.lua`，比对 owner）。
- **一致性**：先更新 MySQL → 删 Redis → Pub/Sub 广播清 L1。**Pub/Sub 是 at-most-once，可能丢消息**，因此 L1 的 5s TTL 是一致性的兜底上界（文档明确承诺“吊销最坏 5s 内全实例生效”）。
- **渠道上游密钥**：`upstream_channels.api_key_enc` 使用 `Fernet`（主密钥来自环境变量）加密存储，日志与 API 响应中一律脱敏。

### 6.2 多维原子限流 (`core/ratelimit` + `rate_limit.lua`)

维度归属（v1.1 明确）：**RPM / TPM 按 API Key；并发活跃流数与额度按租户**。

1. **RPM**：滑动窗口（`ZSET`，score=时间戳；精度优于固定窗口计数）。
2. **TPM**：令牌桶（`Hash`：`tokens`,`ts`，Lua 内按时间差补充令牌）。请求入口按**预估 prompt_tokens + max_tokens** 扣减；**结算时按实际用量回补差额**（避免 TPM 被预估值长期高估）。
3. **并发租约**：`ZSET`（`member=request_id`，`score=过期时间戳`）。每次进入 Lua 先 `ZREMRANGEBYSCORE` 清理过期成员再 `ZCARD` 判限。**流式期间由网关每 30s 续租一次（更新 score）**，租约 TTL 默认 120s，避免长对话被误判过期，同时进程被强杀后最多 120s 自愈。
4. 被拒绝时返回标准 `429`，带 `Retry-After` 与限流维度说明。

### 6.3 流式预冻结与多退少补计费 (`core/billing`)

1. **单位**：金额统一为 `BIGINT` **微元**（1 元 = 1,000,000 微元）。**单价按“每百万 Token 的微元数”存储**（避免“每千 Token”在低价模型上的取整损失），费用计算统一**向上取整（ceil）**，规则写入 `pricing.py` 单测。
2. **预冻结 (`quota_prefreeze.lua`)**：`max_freeze = prompt_tokens×输入单价 + max_tokens×输出单价`（`max_tokens` 未传时取模型 `default_max_tokens`，且受租户/全局上限约束）。Lua 原子校验并扣减 `quota:balance`，创建 `quota:reservation:{req_id}`（Hash：tenant、max_freeze、created_at），登记 `quota:inflight_zset`。余额 Key 不存在时（冷启动/被驱逐）由**带锁的懒加载**从 MySQL 重建，禁止并发重复加载。
3. **流式计量 (`stream_proxy.py`)**：向上游注入 `stream_options.include_usage=true` 以获取官方精确用量；同时累计已透传文本。**断连/断流且无 usage 时用 `tiktoken` 兜底**——注意 tiktoken 对非 OpenAI 模型仅是近似值，文档与日志中标注 `usage_source=upstream|estimated`，估算值不得超过 `max_freeze`。
4. **结算 (`quota_settle.lua`)**：以 `reservation` 是否存在作为幂等开关（存在才结算并删除）；退还 `max_freeze − actual_cost`，释放并发租约、修正 TPM，并在**同一 Lua 内 `XADD`** 账单事件（`stream:billing_ledger`）与日志事件（`stream:request_logs`），保证“缓存结算”与“消息投递”原子。
5. **结算的可靠触发（v1.1 新增）**：Starlette 的流式响应在客户端断开时会 **cancel 生成器任务**，普通 `finally` 里的 `await` 可能被二次取消打断。必须使用 `asyncio.shield` 将结算协程与取消隔离（或投递到独立的后台 Task），并有单测覆盖“断连/取消/上游异常”三种场景。
6. **异步落库 (`billing_consumer.py`)**：消费者组读取 → **单个 MySQL 事务**内 `INSERT quota_ledgers`（`request_id` 唯一键，重复则视为已处理并 ACK）+ `UPDATE tenants SET balance_micros = balance_micros − ? WHERE id=?`（**原子增量更新**，不依赖乐观锁 version）。异常重试超过 N 次转入死信 Stream。启动与定期执行 `XAUTOCLAIM` 接管崩溃消费者遗留的 Pending 消息。
7. **僵尸预占回收 (`reconciler.py` + `quota_reclaim.lua`)**：每分钟扫描 `quota:inflight_zset` 中超期项，**经由与结算同一份幂等逻辑**（reservation 不存在则跳过）全额退还冻结额。⚠️ **回收策略：全额退款（宁可少收不可多收）**，见决策 D5。同时执行 Redis ↔ MySQL 对账（第 1.3 节不变式），偏差超阈值告警并按 MySQL 修正 Redis。
8. **充值**：MySQL 事务内（`tenants` 增加 + `quota_ledgers` 写 `RECHARGE` 流水，以客户端幂等键防重复充值）提交成功后，再对 Redis 余额 `INCRBY`；失败由对账任务补偿。
9. **Redis 持久化（v1.1 新增）**：Redis 开启 AOF `everysec`；明确“Redis 宕机最多丢失约 1s 的账务事件”这一已知风险，并由对账任务以 MySQL 为准兜底。

### 6.4 路由、负载均衡与分布式熔断 (`core/router`)

- **模型映射**：下游传逻辑模型名，网关查找可用渠道。
- **调度**：先按 `priority` 分组，同组内按 `weight` 加权随机。
- **三态熔断**：Redis 滑动窗口统计 `429/5xx/超时`；达阈值 `OPEN`（冷却 30s）→ `HALF_OPEN` 仅放行**一个**探测请求（用 Lua 抢占探测名额，防多实例同时探测）→ 成功 `CLOSED`，失败重新 `OPEN`。
- **首包前故障转移**：关键实现点——**网关必须先与上游建立连接并读取到首个 chunk，才向客户端返回 200 与 SSE 响应头**；此前任何失败仍可返回/切换渠道。首包之后中途断流则**不再重试**，安全结束流并按已生成内容结算。
- 重试有次数上限与总超时预算，防止重试风暴；`4xx`（非 429）视为客户端错误，不重试、不计入熔断。

### 6.5 可观测与日志流水线 (`workers/log_batch_writer`)

- 每次调用记录：`ttft_ms`、`total_latency_ms`、渠道、`fallback_count`、Token（`usage_source`）、费用、状态码、`request_id`。
- **日志经 `stream:request_logs` 传递**（而非进程内内存队列，避免网关崩溃/多进程丢失与不一致），Worker 按“满 200 条或 1s”`Bulk Insert`。日志属于**允许少量丢失的尽力而为数据**，不影响账务正确性（账务走独立的 `stream:billing_ledger`）。
- **运维可观测（v1.1 新增）**：`/metrics` 暴露 Prometheus 指标（请求数、延迟直方图、TTFT、限流拒绝数、熔断状态、Stream 积压长度、对账偏差）；`/healthz`（存活）与 `/readyz`（依赖 MySQL/Redis 可用）。

### 6.6 控制面 (`api/admin`)

- **管理员鉴权（v1.1 新增，v1.0 遗漏）**：`/admin/*` 使用独立的管理员 Token（环境变量/初始化脚本写入，哈希存储），与租户 API Key 完全隔离；写操作记录操作审计日志。⚠️ 见决策 D3。
- 能力：租户开户与充值、Key 签发/限额/吊销、渠道与模型映射、定价配置、账单流水（`WHERE id < last_id ORDER BY id DESC LIMIT n` **游标分页**）与按模型/按天聚合报表。

#### 6.6.1 M1 控制面接口契约（v1.2 新增，多 Agent 并行开发的唯一依据）

**通用约定**
- 路径前缀 `/admin`；所有端点必须经管理员鉴权依赖；错误一律为 OpenAI 兼容格式 `{"error":{"message","type","code","param"}}`，由 `errors.py` 的业务异常体系统一产出。
- 金额字段统一为整数微元，名称以 `_micros` 结尾；时间统一 UTC ISO8601；列表接口使用游标分页（`?limit=&cursor=<last_id>`，返回 `next_cursor`）。
- 表补充字段（相对 7.1）：所有表补 `created_at`（UTC，默认当前时间）；可变表补 `updated_at`；`api_keys` 补 `name VARCHAR(64)`。

**管理员鉴权（对 D3 的落地澄清）**：请求头 `Authorization: Bearer <admin_token>`；服务启动时对环境变量 `ADMIN_BOOTSTRAP_TOKEN` 计算 `sha256`，请求时计算 header 的 `sha256` 并用 `hmac.compare_digest` 常量时间比较。v1 **不新增管理员表**（保持 7 张表），环境变量是唯一来源。`Settings` 新增 `app_env`（`dev`/`test`/`prod`）：`prod` 下 `ADMIN_BOOTSTRAP_TOKEN` 与 `FERNET_KEY` 必须非空且合法（Fernet Key 须为 32 字节 urlsafe-base64），否则启动失败；`dev`/`test` 下若 token 为空，则**所有 `/admin/*` 请求一律 401**（不得出现“空 token 放行”）。每个写操作产出一条结构化日志 `event=admin_audit`（method、path、tenant_id、status_code、request_id，**不含任何密钥/Token/Key 明文**）。

**端点清单**

| 端点 | 说明 |
| :--- | :--- |
| `POST /admin/tenants` | 开户 `{name, concurrency_limit?}`，初始余额恒为 0，返回 201 |
| `GET /admin/tenants` · `GET /admin/tenants/{id}` | 列表（游标）/详情 |
| `PATCH /admin/tenants/{id}` | 改 `name/status/concurrency_limit`，请求体必须带 `version`，不匹配返回 409（乐观锁，仅管理端使用） |
| `POST /admin/tenants/{id}/recharges` | `{amount_micros>0}` + 请求头 **`Idempotency-Key`（必填）**。首次 201；同键同金额重放返回 200 与首次相同的结果，且**不得重复入账**；同键不同金额返回 409 `idempotency_conflict`。MySQL 事务内 `UPDATE tenants` 原子增量 + `INSERT quota_ledgers(change_type=RECHARGE, request_id=recharge:{tenant_id}:{Idempotency-Key})`；提交成功**之后**才对 Redis `quota:balance:{tenant_id}` 做 `INCRBY`（Key 不存在则跳过，由懒加载重建；Redis 失败仅告警，不回滚，由 M4 对账补偿；**重放请求不得再次 INCRBY**） |
| `POST /admin/tenants/{id}/api-keys` | 签发 `{name, rpm_limit, tpm_limit, expires_at?}`；明文 `fg-` + `secrets.token_urlsafe(32)`，**仅本次响应返回一次**；库内只存 `key_prefix`（前 8 位）与 `key_hash`(SHA-256) |
| `GET /admin/tenants/{id}/api-keys` | 列表，永不返回明文/哈希 |
| `PATCH /admin/api-keys/{id}` | 改限额/过期时间/`name` |
| `POST /admin/api-keys/{id}/revoke` | `is_active=false`；随后 best-effort 删除 Redis `auth:apikey:{key_hash}` 并向 `channel:cache_invalidate` 发布失效消息（Redis 失败仅告警，不影响吊销结果） |
| `POST/GET /admin/channels` · `GET/PATCH /admin/channels/{id}` | 渠道 CRUD；`api_key_enc` 用 Fernet 加密，响应只返回脱敏值（如 `****abcd`）；“删除”为 `is_enabled=false` 软禁用 |
| `PUT /admin/channels/{id}/models` | 整体替换该渠道的 `channel_models` 映射 `[{logical_model, upstream_model}]`（事务内先删后插，唯一键 `(channel_id, logical_model)`） |
| `PUT /admin/pricings/{model_name}` · `GET /admin/pricings` · `GET /admin/pricings/{model_name}` | 定价 upsert/查询，单价为“每百万 Token 的微元数”，`default_max_tokens>0` |

**M1 文件所有权**：
- 任务 1（存储与基础设施）：`storage/mysql/{session,models}.py`、`storage/mysql/repositories/base.py`、`migrations/`、`errors.py`、`api/deps.py`、`api/admin/__init__.py`（路由聚合器）、`api/middlewares/`、`config.py`、`storage/redis/client.py`。
- 任务 2（管理员鉴权/租户/充值）：`api/admin/{auth,tenants}.py`、`storage/mysql/repositories/{tenants,ledgers}.py`、对应 schemas 与测试。
- 任务 3（Key/渠道/定价）：`api/admin/{api_keys,channels,pricing}.py`、`core/auth/key_hasher.py`、`core/crypto.py`、`storage/mysql/repositories/{api_keys,channels,pricings}.py`、对应 schemas 与测试。
- 跨任务共享文件（`models.py`、`errors.py`、`deps.py`）只由任务 1 修改；其他任务需要变更时须向统筹者提出。

### 6.7 Mock 上游 (`mock_upstream`)

可配置：首字延迟分布、吐字速率、固定/随机输出长度、按概率注入 `429/500/超时/中途断流`、返回/不返回 `usage`。它既是压测沙箱，也是故障转移、熔断、断连结算等 e2e 测试的确定性依赖。

#### 6.7.1 Mock 上游接口契约（v1.4 新增，M2 并行开发的唯一依据）

- **协议**：`POST /v1/chat/completions` 完全兼容 OpenAI。`stream=true` 返回 SSE（每个事件 `data: {json}\n\n`，结尾 `data: [DONE]\n\n`），chunk 的 `object="chat.completion.chunk"`、`id="chatcmpl-mock-<n>"`、`model` 回显请求的 model；首块 `delta={"role":"assistant","content":""}`，随后每个 token 一块 `delta.content`，末块 `finish_reason="stop"`（若被 `max_tokens` 截断则为 `"length"`）；当请求带 `stream_options.include_usage=true`（且配置 `include_usage=true`）时，在 `[DONE]` 前追加一块 `choices=[]` 且带 `usage` 的 chunk。非流式返回 `chat.completion` JSON（`include_usage=false` 时省略 `usage`）。
- **用量可复算**：`prompt_tokens` = Σ(每条 message 的 content 按空白分词数 + 3)；`completion_tokens` = 实际发出的 token 数（含被中途中止的情形下，usage 不发）。便于 M4 精确断言。
- **运行期配置**：`GET /mock/config`、`PUT /mock/config`（整体覆盖，JSON）。字段与默认：`first_token_delay_ms=50`、`first_token_jitter_ms=0`、`tokens_per_second=200`（0 表示不限速）、`output_tokens=20`（请求带 `max_tokens` 时取较小者）、`output_text=null`（缺省生成 `tok0 tok1 …`）、`include_usage=true`、`faults={rate_limit_prob,server_error_prob,timeout_prob,midstream_abort_prob 均默认 0；abort_after_tokens=5；timeout_hold_ms=60000}`、`seed=null`。环境变量 `MOCK_*` 提供启动默认值。**单请求覆盖**：请求头 `X-Mock-Config`（同结构 JSON，优先级最高；仅 mock 自身测试使用，网关**不得**透传该头）。
- **故障注入**：`429` 带 `Retry-After: 1` 与 OpenAI 错误体；`500` 带错误体；`timeout`（接受连接后不响应，直到客户端断开或 `timeout_hold_ms`）；`midstream_abort`（发完 `abort_after_tokens` 个 token 后不发 `[DONE]` 直接断开 TCP 连接）。概率判定在 `seed` 给定时必须可复现。
- **观测**：`GET /mock/stats` → `{requests_total, active_streams, streams_completed, streams_closed_by_client, faults_injected:{rate_limit,server_error,timeout,midstream_abort}, last_request:{headers(键小写，authorization 仅保留末 4 位), body}}`；`POST /mock/reset` 清零。**客户端断开必须在 ≤1s 内被检测**（`active_streams` 回落、`streams_closed_by_client` 增加）。另有 `GET /healthz`。Mock 不校验 `Authorization`，只记录。
- **运行**：`python -m mock_upstream`（uvicorn，端口取 `MOCK_PORT`，默认 8001）；`docker-compose.yml` 的 `app` profile 中的 `mock_upstream` 服务须真正可启动。

### 6.8 M2 数据面契约（v1.4 新增）

**范围**：`POST /v1/chat/completions`（同步 + SSE 流式透传）、`GET /v1/models`；**不含**限流、计费、缓存、熔断重试（分别属 M3/M4/M5）。

- **鉴权（M2 最小实现，M3 在其上加缓存）**：`Authorization: Bearer fg-...`；`core/auth/key_authenticator.py` 提供 `authenticate(raw_key) -> AuthContext(tenant_id, api_key_id, rpm_limit, tpm_limit)`，M2 仅**直查 MySQL**（`sha256` → `uk_key_hash`，常量时间比较不适用于库查询，无需额外处理）；`is_active=false`、已过期、租户 `status!=active` 一律拒绝（401/403，OpenAI 错误体，`code` 分别为 `invalid_api_key` / `api_key_expired` / `tenant_suspended`）。缺失/格式错误同为 401，不泄露 Key 是否存在。接口签名保持稳定，M3 只替换内部实现。
- **渠道选择（M2 最小实现，M5 替换为完整路由）**：`core/router/` 提供 `select_channel(session, logical_model) -> ChannelSelection(channel, upstream_model)`：取 `is_enabled` 且存在 `(channel_id, logical_model)` 映射的渠道；**`priority` 数值越小优先级越高**，取最小 priority 组，组内按 `weight` 加权随机；无可用渠道 → 404 `model_not_found`。
- **上游请求构造**：只透传白名单字段（`model`→替换为 `upstream_model`、`messages`、`stream`、`stream_options`、`max_tokens`、`temperature`、`top_p`、`stop`、`n`、`presence_penalty`、`frequency_penalty`、`user`、`seed`、`tools`、`tool_choice`、`response_format`）；`stream=true` 时强制 `stream_options.include_usage=true`；**客户端的 `Authorization`、`Host`、`X-Mock-*` 及其他头一律不透传**，上游鉴权头由网关用解密后的渠道密钥重新构造；渠道密钥解密失败/主密钥缺失 → 503（不泄密）。
- **首包前不回头（为 M5 故障转移铺路）**：流式请求**必须先与上游建立连接并读到第一个 SSE chunk，之后才向客户端返回 200 与响应头**。首包前的失败映射：上游 429 → 429（透传 `Retry-After`，错误体改写为 `upstream_rate_limited`）、上游 401/403/407 → 502 `upstream_error`（拒绝的是网关配置的渠道密钥，不是客户端的 Key，透传会误导客户端）、上游其他 4xx → 同状态码且错误体清洗、上游 5xx/连接失败/协议错误 → 502 `upstream_error`、首包超时（`channel.timeout_ms`）→ 504 `upstream_timeout`。**错误体永不包含上游原文中的密钥或内部地址**。首包后的上游中途断流：向客户端安全结束流（不挂起，不再重试），记录 `status=upstream_aborted`。
- **透传保真**：SSE 事件按上游原样（逐 chunk 转发，不重新序列化 JSON），仅解析副本以抽取 `usage` 与累计输出文本；非流式直接返回上游 JSON（`model` 字段保持上游返回，**不改写**）。响应头含 `X-Request-ID`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`。
- **断连语义**：客户端断开 → 生成器被取消 → **上游连接必须被关闭**（Mock 的 `streams_closed_by_client` 在 ≤1s 内增加）；收尾逻辑（记录结果）用 `asyncio.shield` 保护，不得因二次取消而丢失；为 M4 预留 `StreamResult(usage, usage_source, output_text_len, ttft_ms, latency_ms, outcome ∈ {completed, client_disconnected, upstream_aborted, upstream_error})`，M2 仅结构化日志输出（`event=proxy_result`，含 `request_id`、**服务端生成的 `internal_request_id`(uuid4)**、`model`、`channel_id`、`tenant_id`、`api_key_id`、`stream`、`ttft_ms`、`latency_ms`、`status`、`outcome`，**不含任何密钥与消息内容**）。TTFT 定义为“网关发起上游请求 → 收到上游第一个 chunk”的毫秒数。
- **出站安全（SSRF，对应强约束 6）**：`httpx` 使用自定义 `httpcore` 网络后端，在**连接时**对 DNS 解析出的每个 IP 复用 `core/proxy/url_policy.py` 的策略校验（任何环境封禁链路本地/元数据网段；`allow_private_upstream_urls=false` 时再封禁回环/私网），并**直接连接已校验的 IP**（TLS SNI 与 Host 仍用原主机名），杜绝 DNS rebinding 竞态。禁止跟随重定向。
- **超时与连接池**：全局共享 `httpx.AsyncClient`（lifespan 创建/关闭，连接池上限可配）；连接超时、首包超时 = `channel.timeout_ms`，流式中相邻 chunk 的读超时可配（默认 120s）。
- **请求体上限**：数据面 `/v1/*` 使用独立的 `max_chat_body_bytes`（默认 8 MiB，Settings 项），管理端仍用 `max_request_body_bytes`（1 MiB）。
- **`GET /v1/models`**：需鉴权；返回 OpenAI 格式 `{"object":"list","data":[{"id":<logical_model>,"object":"model","created":<ts>,"owned_by":"fluxgate"}]}`，仅包含存在启用渠道映射的逻辑模型，按名称升序。
- **文件所有权**：任务 A（Mock）：`mock_upstream/**`、`Dockerfile`/`docker-compose.yml` 中 mock 相关部分、其测试；任务 B（数据面）：`src/fluxgate/api/v1/**`、`core/auth/key_authenticator.py`、`core/router/**`、`core/proxy/**`（含 `adapters/`、`stream_proxy.py`、新增网络后端）、`api/deps.py` 与 `main.py` 中数据面所需最小改动、`config.py` 新增 `max_chat_body_bytes` 等配置、请求体上限中间件按路径区分、对应测试。两任务互不修改对方文件。

### 6.9 M3 契约：鉴权缓存 + 限流（v1.5 新增，M3 并行开发的唯一依据）

**请求顺序**：`Key 鉴权（多级缓存）→ 解析请求体 → Token 估算 → Limiter.acquire（rate_limit.lua）→ select_channel → ProxyResponse`。`acquire` 之后的任何失败（选路 404、解密 503、首包前失败、断连、中途断流、正常结束）都必须释放并发租约（并按规则回补 TPM）；进程被强杀则靠租约 TTL 自愈。

#### 6.9.1 鉴权缓存（`core/auth`，对外接口 `KeyAuthenticator.authenticate(raw_key) -> AuthContext` 保持不变）

- **缓存内容是“事实”而非“结论”**：Key 事实 `{key_id, tenant_id, rpm_limit, tpm_limit, expires_at, is_active}` 与租户事实 `{status, concurrency_limit}` 分开缓存；`expires_at` 每次对当前时间判断，不缓存“是否过期”的结论。错误码语义与 M2 完全一致。
- **L1**：进程内 TTL 缓存（`auth_l1_ttl_seconds=5`，`auth_l1_max_entries=10000`），分别以 `key_hash` 与 `tenant_id` 为键。**L1 的 TTL 从写入 L1 时起算，是一致性的兜底上界。**
- **L2**：Redis JSON，`auth:apikey:{key_hash}`、`auth:tenant:{tenant_id}`；TTL = `auth_l2_ttl_seconds(1800)` + `random(0, auth_l2_jitter_seconds(300))`（防雪崩）。**防穿透**：不存在的 Key 写哨兵 `__NULL__`，TTL `auth_null_ttl_seconds(60)`；租户缺失按 Key 无效处理。
- **防击穿**：进程内 Singleflight（同一 Key 同一时刻只有一个回源协程，其余等待其结果）+ Redis 短租约互斥锁 `auth:lock:{key_hash}`（`SET NX PX auth_fill_lock_ttl`，value 为随机 owner，释放使用 `safe_unlock.lua` 比对 owner）。未抢到锁者每 ≤20ms 轮询 L2，至多等待约 1s，仍未命中则退回直查 MySQL（不允许死等）。回源结果经 `auth_cache_fill.lua` 写入 L2。
- **失效与“回填竞态”防护（关键）**：管理端失效统一走 `auth_invalidate.lua`，**一次原子调用**内完成：`DEL` 缓存 Key + `SET` 墓碑 `auth:inval:{key_hash}`（租户为 `auth:inval:tenant:{tenant_id}`），值为 Redis `TIME` 毫秒时间戳、TTL `auth_tombstone_ttl_seconds(60)` + `PUBLISH channel:cache_invalidate`。回源方在**读 MySQL 之前**先取 Redis `TIME` 得 `t0`，写 L2 时由 `auth_cache_fill.lua` 校验：若墓碑存在且其时间戳 ≥ `t0` 则**拒绝写入**。这保证“读到旧行的回源协程”不会把旧值写回 L2。所有时间戳统一取自 Redis `TIME`，避免多实例时钟漂移。
- **Pub/Sub**：每个进程一个订阅任务（由 lifespan 管理，停机时先取消）；载荷 `{"type":"api_key","key_hash":"…"}` → 删 L1 对应 Key 事实；`{"type":"tenant","tenant_id":N}` → 删 L1 对应租户事实。订阅断线自动重连（指数退避，上限 5s），**每次重连成功后清空整个 L1**（期间消息可能丢失）。Pub/Sub 是 at-most-once，仅作加速，不承担一致性。
- **管理端触发点**：`POST /admin/api-keys/{id}/revoke`、`PATCH /admin/api-keys/{id}` 改为调用 `auth_invalidate.lua`（载荷不变）；**`PATCH /admin/tenants/{id}`（status/concurrency_limit/name 变更）新增租户失效**。顺序固定为“先提交 MySQL，再失效 Redis”；Redis 失败仅告警，不影响 HTTP 结果（L1 TTL 兜底，L2 失效失败时的最坏窗口为 L2 TTL，必须在日志中以 WARNING 明确标注“cache invalidation failed”）。
- **降级**：Redis 不可用 → 仅 L1 + 直查 MySQL（限频告警，**不得因此 5xx**）；MySQL 不可用且无缓存 → 503。
- **一致性承诺（可测试）**：吊销 Key / 停用租户 / 改限额，在 **L1 TTL（5s）+ 小余量** 内于所有实例生效，即使 Pub/Sub 消息全部丢失。

#### 6.9.2 限流（`core/ratelimit/limiter.py` + `rate_limit.lua`）

- **维度归属**：RPM / TPM 按 API Key；并发活跃流按租户。时间一律取 Lua 内 `redis.call('TIME')`。
- **`rate_limit.lua`**（单次调用、**全有或全无**：任一维度拒绝则不扣任何资源）：`KEYS = [rl:rpm:{key_id}, rl:tpm:{key_id}, conc:tenant:{tenant_id}]`，`ARGV = [request_id, rpm_limit, tpm_limit, est_tokens, concurrency_limit, lease_ttl_ms, window_ms]`；返回 `{code, retry_after_ms}`，`code`：0 通过、1 RPM、2 TPM、3 并发、4 单请求超过 TPM 桶容量（永远无法通过）。
  - **RPM**：ZSET 滑动窗口（score=Redis 毫秒时间戳，member=request_id），先 `ZREMRANGEBYSCORE` 清窗口外成员再 `ZCARD`。
  - **TPM**：令牌桶（Hash：`tokens`、`ts`），容量=`tpm_limit`，补充速率=`tpm_limit/60` 每秒，初始满；按 `est_tokens` 扣减。
  - **并发**：ZSET 租约（member=request_id，score=过期毫秒时间戳），每次先清过期成员再 `ZCARD`；通过则写入 `now + lease_ttl_ms`。
  - 各 Key 必须设置合理 `PEXPIRE`，闲置后自动消失。
- **`rate_limit_release.lua`**：`KEYS=[conc:tenant:{tid}, rl:tpm:{key_id}]`，`ARGV=[request_id, refund_tokens, capacity]`：`ZREM` 租约；若 `refund_tokens>0` 且桶存在，`tokens = min(capacity, tokens + refund)`。**`rate_limit_renew.lua`**：仅当租约成员仍存在时刷新其 score 到 `now + lease_ttl_ms`（成员已被清理则不得复活）。
- **租约**：`concurrency_lease_ttl_seconds=120`，流式期间每 `concurrency_lease_renew_interval_seconds=30` 续租一次（必须 < TTL/2，Settings 校验）；续租任务在所有结束路径上被取消；强杀进程后最多 TTL 内自愈。
- **Token 估算**（`core/billing/tokenizer.py`，M4 复用）：`est_tokens = prompt_tokens_est + (max_tokens 或 rate_limit_default_max_tokens(1024))`。优先 `tiktoken`（`cl100k_base`），**加载失败（离线/无缓存）必须优雅退化**为保守的字符数启发式（按 `len/3` 向上取整并加每条消息固定开销），并只告警一次；大输入（> `tokenizer_offload_threshold_chars`）放入线程池，避免阻塞事件循环。
- **回补**：结束时 `refund = est_tokens − actual_tokens`（`actual` = 上游 `usage.total_tokens`；无 usage 则用 `prompt_tokens_est + 对 output_text 的估算`；首包前失败或未产生输出则 `actual=0`）；仅 `refund>0` 时回补，**RPM 不回补**。
- **拒绝响应**：HTTP 429，OpenAI 兼容错误体 `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","param":"requests|tokens|concurrency","message":…}}`，带整数秒 `Retry-After`（≥1）；`code=4` 返回 429 `code="request_too_large"` 且**不带** `Retry-After`。
- **Redis 故障策略**：`rate_limit_fail_open=true`（默认）时，限流后端不可用则放行并限频告警；为 `false` 时返回 503。不影响鉴权降级策略。
- **新增 Settings**：`auth_l1_ttl_seconds=5`、`auth_l1_max_entries=10000`、`auth_l2_ttl_seconds=1800`、`auth_l2_jitter_seconds=300`、`auth_null_ttl_seconds=60`、`auth_fill_lock_ttl_seconds=5`、`auth_tombstone_ttl_seconds=60`、`concurrency_lease_ttl_seconds=120`、`concurrency_lease_renew_interval_seconds=30`、`rate_limit_default_max_tokens=1024`、`rate_limit_fail_open=true`、`tokenizer_offload_threshold_chars=20000`；须同步 `.env.example`、compose、README。

#### 6.9.3 Lua 执行器（`storage/redis/lua_registry.py`，强约束 5）

`LuaScriptRegistry(redis)`：进程级缓存脚本 SHA1，`await registry.run(name, keys=[…], args=[…])` 走 `EVALSHA`，遇 `NoScriptError` 自动 `SCRIPT LOAD` 并重试一次；脚本源码来自 `storage/redis/lua/*.lua`，**禁止热路径每次 `register_script`**。`balance_sync.py` 迁移到它。新增 Redis Key（补充 7.2）：`auth:tenant:{tenant_id}`、`auth:lock:{key_hash}`、`auth:inval:{key_hash}`、`auth:inval:tenant:{tenant_id}`。

#### 6.9.4 M3 文件所有权

- **任务 0（基础设施，先行）**：`storage/redis/lua_registry.py`、`lua/safe_unlock.lua`、`balance_sync.py` 迁移、`config.py` 新增上述全部 Settings（含校验）、`.env.example`/compose/README 同步、`tests/itest_support.py` 清理新增前缀、`pyproject.toml` 新增依赖。
- **任务 A（鉴权缓存）**：`core/auth/{key_authenticator,auth_cache,invalidation_listener}.py`、`lua/{auth_cache_fill,auth_invalidate}.lua`、`api/admin/{api_keys,tenants}.py` 的失效改造、`main.py`/`api/deps.py` 中与监听任务/鉴权相关的最小改动及对应测试。
- **任务 B（限流）**：`core/ratelimit/limiter.py`、`lua/{rate_limit,rate_limit_release,rate_limit_renew}.lua`、`core/billing/tokenizer.py`、`api/v1/chat.py` 集成、`core/proxy/stream_proxy.py` 中所需的最小生命周期钩子、`main.py` 中限流器单例的最小改动及对应测试。两任务互不修改对方文件；`main.py` 的冲突由统筹者合并时解决。

### 6.10 M4 契约：预冻结计费 + 异步账务消费 + 对账回收 + 账单游标分页（v1.6 新增，M4 并行开发的唯一依据）

#### 6.10.1 数据面请求全流程与异常回滚边界

- **处理顺序**：`Key 鉴权 → 解析请求体 → 读定价缓存 PricingCache（L1 5s，未命中查库）→ Token 估算 → Limiter.acquire → select_channel（无渠道 404 model_not_found）→ 校验模型必须已配置定价（无定价 503 pricing_not_configured，绝不免费放行未定价模型）→ 解密渠道密钥 → QuotaManager.prefreeze → 同步调用 lease.handoff_to_settlement() → ProxyResponse`。
- **回滚矩阵**：
  1. `QuotaManager.prefreeze` 成功**之前**的任何异常（404、503、402 `insufficient_quota`、取消）：未产生 `reservation`，由 `chat.py` 调用 `await lease.release(est_tokens)` 释放并发槽并全额回补 TPM。
  2. `prefreeze` `EVALSHA` 在途时客户端断开取消：内部用 `asyncio.shield` 包裹并注册回调——若底层实际预冻结成功，立即在后台调用 `settle(actual_cost=0)` 退还全款、释放并发槽并回补 TPM。
  3. `prefreeze` 成功并完成 `lease.handoff_to_settlement()` **之后**：无论 `ProxyResponse` 构造期还是流式期间正常完成、客户端断连、二次取消、上游首包前失败、首包后断流，均由 `shield` 收尾统一调用 `QuotaManager.settle(...)`（内部执行 `quota_settle.lua`）。

#### 6.10.2 计费公式、冷启动懒加载与充值水位防双倍加款（强约束 3、8）

- **整数向上取整公式（`core/billing/pricing.py`，禁浮点数）**：
  `calc_token_cost_micros(prompt_tokens, completion_tokens, input_micros_per_1m, output_micros_per_1m) = (prompt_tokens * input_micros_per_1m + completion_tokens * output_micros_per_1m + 999_999) // 1_000_000`（分子为 0 时结果为 0）。
  - `effective_max_tokens = (body.max_tokens if body.max_tokens is not None else pricing.default_max_tokens) * (body.n or 1)`（与 `Limiter` 对齐）；`max_freeze = calc_token_cost_micros(prompt_est, effective_max_tokens, ...)`。
  - **结算实际费用（确保余额恒 ≥ 0）**：
    - 首包前失败（`result.ttft_ms is None and result.status != 200`）：`prompt_tokens = 0, completion_tokens = 0, actual_cost = 0, usage_source = "none"`；
    - 有上游 `result.usage`：`usage_source = "upstream"`，按官方 `prompt_tokens` / `completion_tokens` 计算，并封顶 `actual_cost = min(raw_cost, max_freeze)`；
    - 首包已到达或 `status == 200` 但无 `usage`（含客户端中途断连、上游断流、上游省略 usage）：`usage_source = "estimated"`，`prompt_tokens = prompt_est`，`completion_tokens = estimate_text_tokens(result.output_text)`（若 `output_text_len > len(output_text)` 则对截断超出部分补计 `ceil(extra_chars / 3)`），`actual_cost = min(raw_cost, max_freeze)`。
- **冷启动带锁懒加载（`QuotaManager` + `quota_init_balance.lua`）**：
  - 当 `quota_prefreeze.lua` 发现 `quota:balance:{tid}` 不存在（返回码 `-1`）时，经进程内 `Singleflight` + Redis 锁 `quota:lock:init:{tid}`（`PX` 取 `auth_fill_lock_ttl_seconds * 1000`）单飞回源：
    1. 先扫描该租户当前在途 `quota:reservation:*` 求和得 `inflight_sum`，并扫描 `stream:billing_ledger` 中属于该租户的 `(request_id, amount_micros)` 列表；
    2. 在同一个 MySQL `REPEATABLE READ` 只读事务中读取：`tenants.balance_micros`（不存在则 403/404）、`max_recharge_id = COALESCE(MAX(id), 0) FROM quota_ledgers WHERE tenant_id=:tid AND change_type='RECHARGE'`、以及上述 Stream `request_id` 中已落库 `quota_ledgers` 的集合，求未落库消费和 `unpersisted_stream_sum`；
    3. 计算 `init_balance = max(0, mysql_balance - unpersisted_stream_sum - inflight_sum)`，调 `quota_init_balance.lua`：仅当 `EXISTS(quota:balance:{tid}) == 0` 时原子写入 `quota:balance:{tid} = init_balance` 与初始化水位 `quota:recharge_watermark:{tid} = max_recharge_id`；随后重试一次 `quota_prefreeze.lua`。
- **充值同步水位去重（升级 `incrby_if_exists.lua` 与 `balance_sync.py`）**：
  - `KEYS = [quota:balance:{tid}, quota:recharge_watermark:{tid}, quota:recharge_applied:{ledger_id}]`，`ARGV = [amount_micros, ledger_id, applied_ttl_seconds(600)]`。
  - 逻辑：若 `EXISTS(KEYS[1]) == 0` 返回 `false`（留给懒加载）；若 `ledger_id <= tonumber(GET(KEYS[2]) or '0')` 返回当前余额（已包含在懒加载/对账快照中，跳过）；若 `SET KEYS[3] '1' NX EX applied_ttl` 失败返回当前余额（已应用过，跳过）；否则 `return INCRBY(KEYS[1], amount_micros)`。既防懒加载并发双倍加款，又支持多笔并发充值乱序到达 Redis！

#### 6.10.3 共享 Redis 数据结构与 Lua 脚本契约（任务 A / B 跨模块精确对齐）

1. **`quota:reservation:{internal_request_id}`**（Hash，安全兜底 `PEXPIRE = max(reservation_ttl_ms * 10, 86_400_000)` 防止早于回收器被 Redis 自动驱逐）：
   字段固定为字符串：`tenant_id`、`api_key_id`、`model`、`max_freeze`、`est_tokens`（**若 `lease.is_noop` 为真则写 `"0"`**，防止结算/回收凭空多补 TPM）、`tpm_limit`、`created_at_ms`。
2. **`quota:inflight_zset`**（ZSET，常驻无 TTL）：`member = internal_request_id`（裸 UUID4，与 `conc:tenant:{tid}` 成员一致），`score = now_ms + quota_reservation_ttl_seconds * 1000`。流式续租时同步调用 `quota_renew.lua`（仅当 `reservation` 仍存在时刷新 `inflight_zset` 的 `score`）。
3. **`quota_prefreeze.lua`**：`KEYS = [quota:balance:{tid}, quota:reservation:{req_id}, quota:inflight_zset]`，`ARGV = [req_id, tenant_id, api_key_id, model, max_freeze, est_tokens, tpm_limit, reservation_ttl_ms, hash_pexpire_ms]`。返回：`{-1, 0}` 表示 `quota:balance:{tid}` 不存在需懒加载；`{0, current_balance}` 表示余额 `< max_freeze`（402）；`{1, remaining_balance}` 表示扣减并登记成功（幂等：若 `reservation` 已存在直接返回 `{1, current_balance}`）。
4. **`quota_settle.lua`**：`KEYS = [quota:reservation:{req_id}, quota:balance:{tid}, quota:inflight_zset, conc:tenant:{tid}, rl:tpm:{key_id}, stream:billing_ledger, stream:request_logs]`。
   - **唯一幂等门控**：先读 `KEYS[1]` 的 `max_freeze` 并执行 `DEL KEYS[1]`；若 Key 不存在则立即返回 `{0, 0}`，**零副作用**！
   - 存在则同一原子脚本内：`ZREM KEYS[3] req_id`；若 `max_freeze - actual_cost > 0` 且 `EXISTS(KEYS[2]) == 1` 则 `INCRBY KEYS[2] (max_freeze - actual_cost)`；`ZREM KEYS[4] req_id`；若 `tpm_refund > 0` 且 `EXISTS(KEYS[5]) == 1` 则按 `HGET KEYS[5] 'cap'`（回退 `tpm_limit`）封顶回补 `'tokens'`；**仅当 `actual_cost > 0` 时**向 `KEYS[6]`（`stream:billing_ledger`，**严禁 `MAXLEN ~`**）`XADD` 账单消息；始终向 `KEYS[7]`（`stream:request_logs`，`MAXLEN ~ 100000`）`XADD` 请求审计消息；返回 `{1, actual_cost}`。
5. **`stream:billing_ledger` 消息字段（精确契约）**：
   - `request_id`: `f"consume:{internal_request_id}"`（强约束 1，对应 `quota_ledgers.uk_request_id`）
   - `tenant_id`: 整数字符串
   - `api_key_id`: 整数字符串
   - `model`: 逻辑模型名
   - `amount_micros`: 正整数字符串（`actual_cost > 0`，`quota_ledgers` 中 `CONSUME` 的 `amount_micros` 存正整数消费额，`balance_after_micros` 为扣减后余额）
   - `prompt_tokens`, `completion_tokens`: 非负整数字符串
   - `usage_source`: `"upstream"` | `"estimated"`
   - `created_at_ms`: Redis `TIME` 毫秒字符串
6. **`stream:request_logs` 消息字段**：`request_id`（链路 `X-Request-ID`）、`internal_request_id`、`tenant_id`、`api_key_id`、`model`、`channel_id`、`prompt_tokens`、`completion_tokens`、`usage_source`、`cost_micros`、`ttft_ms`（无则 `""`）、`latency_ms`、`is_stream`（`"1"`/`"0"`）、`fallback_count`（`"0"`）、`status_code`、`outcome`、`created_at_ms`。

#### 6.10.4 异步账务消费、对账回收与管理端账单分页

- **`workers/billing_consumer.py`**：
  - 消费者组固定为 `fluxgate_billing`（`XGROUP CREATE ... 0 MKSTREAM` 幂等初始化）；启动时及每隔 `billing_autoclaim_interval_seconds(30)` 执行 `XAUTOCLAIM`（空闲阈值 `billing_claim_idle_ms(60000)`）接管崩溃 Worker 遗留的 Pending 消息。
  - **MySQL 事务锁序（强约束 2）**：单条（或按 `tenant_id ASC` 排序的事务内）先查 `quota_ledgers.uk_request_id` 快速跳过已处理消息 → `UPDATE tenants SET balance_micros = balance_micros - :amount WHERE id = :tid`（排他行锁）→ `SELECT balance_micros` → `INSERT quota_ledgers(change_type='CONSUME', amount_micros=:amount, balance_after_micros=...)`。若撞 `uk_request_id` 唯一键冲突：**完整 `ROLLBACK`**（撤销 `UPDATE`）并直接 `XACK`！
  - **死信与安全裁剪**：字段畸形/租户不存在，或投递次数（`XPENDING` 投递计数 / 本地重试）达到 `billing_max_deliveries(5)` 时，将原始字段连同 `original_stream_id`、`deliveries`、`error_reason`、`failed_at_ms` 写入 `stream:billing_dlq` 并 `XACK` 原消息（打 `ERROR` 结构化日志 `event=billing_dlq_routed`）。定期基于 `XINFO GROUPS` / `XPENDING` 计算安全水位 `min_safe_id`（严格小于所有未 ACK Pending 消息与未投递消息），执行精确 `XTRIM stream:billing_ledger MINID <min_safe_id>`。
- **`workers/reconciler.py` + `quota_reclaim.lua` + `quota_repair_balance.lua`**：
  - 使用分布式锁 `quota:lock:reconciler`（`acquire_lock` / `release_lock`，执行期间续租）保证全局单实例运行。
  - **阶段 1（僵尸预占回收，决策 D5）**：扫描 `quota:inflight_zset` 中 `score <= now_ms` 的超期项，调用 `quota_reclaim.lua`：仅当 `reservation` 存在**且**当前 `inflight_zset` 的 `score <= now_ms`（防刚续租竞态）时，原子 `DEL reservation`、`ZREM inflight_zset`、`ZREM conc:tenant:{tid}`、`INCRBY quota:balance:{tid} max_freeze`（全额退款）、按 `est_tokens` 与桶 `'cap'` 回补 `rl:tpm:{key_id}`，记录告警日志 `event=reconciler_reclaim`。
  - **阶段 2（1.3 不变式对账与无锁乐观 CAS 修复）**：对活跃租户先采集 Redis 状态指纹 `(balance, inflight_sum, last_stream_id)` 与该租户在 `stream:billing_ledger` 中的消息列表；在单次 MySQL `REPEATABLE READ` 事务中读取 `(mysql_balance, max_recharge_id)` 及已落库的 `request_id` 集合，计算 `expected = max(0, mysql_balance - unpersisted_stream_sum - inflight_sum)`。若与 `balance` 不一致（或 `balance` Key 缺失但租户有余额/流水），调用 `quota_repair_balance.lua`：**仅当 Redis 当前指纹仍与采集时一致**（确保 `[T_a, T_c]` 间无并发预冻结/结算穿插）才原子修正 `quota:balance:{tid} = expected` 并更新 `quota:recharge_watermark:{tid} = max_recharge_id`（指纹变化则跳过本轮重试），输出告警结构化日志 `event=reconciler_drift_repaired`。
- **`workers/__main__.py`**：`python -m fluxgate.workers` 并发运行 `BillingConsumer` 与 `Reconciler`，支持 `SIGINT`/`SIGTERM` 优雅停机。
- **新增 M4 Settings（默认同步 `.env.example` / `docker-compose.yml` / `README.md`）**：`billing_stream_batch_size=50`、`billing_block_ms=2000`、`billing_claim_idle_ms=60000`、`billing_autoclaim_interval_seconds=30`、`billing_max_deliveries=5`、`reconciler_interval_seconds=60`。
- **管理端账单流水游标分页（`api/admin/analytics.py`）**：
  - 在 `api/admin/__init__.py` 的 `ADMIN_SUBMODULES` 注册 `"analytics"`（挂载 `AdminAPIRoute`）。
  - 提供 `GET /admin/tenants/{tenant_id}/ledgers`（租户不存在返 404）与 `GET /admin/ledgers`（支持可选查询参数 `tenant_id`、`change_type`、`limit=1..100`、`cursor`），走 `WHERE id < cursor ORDER BY id DESC LIMIT limit + 1`（命中 `idx_tenant_id_id`），返回 `{items, next_cursor, has_more}`。

#### 6.10.5 M4 文件所有权（零重叠并行划分）

- **任务 A（数据面预冻结/结算 + 充值水位 + 管理端账单游标分页）**：`core/billing/{__init__,pricing,quota_manager}.py`、`storage/redis/lua/{incrby_if_exists,quota_init_balance,quota_prefreeze,quota_settle,quota_renew}.lua`、`storage/redis/balance_sync.py`、`api/v1/chat.py`、`api/deps.py`、`main.py`、`api/admin/{__init__,tenants,pricing,analytics}.py`、`api/admin/schemas/analytics.py`、`storage/mysql/repositories/ledgers.py`、`tests/dataplane_support.py` 及对应单元/集成测试。
- **任务 B（异步账务 Worker + 对账回收 Worker + M4 Worker 配置）**：`workers/{__init__,__main__,billing_consumer,reconciler}.py`、`storage/mysql/repositories/billing_sink.py`、`storage/redis/lua/{quota_reclaim,quota_repair_balance}.lua`、`config.py`、`.env.example`、`docker-compose.yml`、`README.md`、`tests/unit/test_deploy_config_sync.py` 及对应单元/集成测试。两任务文件集合完全正交，互不修改对方文件。

### 6.11 M5 契约：加权路由与分布式三态熔断 + 日志批写流水线 + 统计报表与 `/metrics`（v1.7 新增，M5 并行开发的唯一依据）

#### 6.11.1 加权优先级路由与首包前跨渠道故障转移（`core/router` + `core/proxy` + `api/v1/chat.py`）

- **单次预冻结、共享 `Reservation` 原则**：
  - 请求顺序：`Key 鉴权 → 解析请求体 → PricingCache 查询 → Token 估算 → Limiter.acquire → load_candidates（查询所有 is_enabled 且映射了 logical_model 的候选渠道；为空返 404 model_not_found）→ 校验 pricing 非空（否则 503 pricing_not_configured）→ 校验存在可解密密钥的候选渠道（若 FERNET_KEY 非法或全部候选密文损坏则 fail-fast 503 service_unavailable；若仅个别渠道密文损坏则剔除该渠道并打 WARNING）→ QuotaManager.prefreeze（仅执行 1 次！）→ lease.handoff_to_settlement() → ProxyResponse（内置 FailoverExecutor 首包前容错）`。
  - **严禁在故障转移切换备用渠道时二次执行 `prefreeze` 或二次扣减限流租约**。结算时通过 `StreamResult(channel_id=final_channel_id, fallback_count=fallback_count, ...)` 将最终实际命中的 `channel_id`（全部候选被熔断器拦截未发起上游请求时为 `None`；多次尝试均失败时为最后一次尝试的 `channel_id`）与 `fallback_count` 写回 `reservation` 并调用 `quota_manager.settle_for_result(reservation, result, fallback_count=result.fallback_count)`。
- **优先级分组与组内无放回加权随机（`core/router/load_balancer.py`）**：
  - 保持 `channel_selector.py` 既有公开符号向后兼容；`load_balancer.py` 提供 `load_candidates(session, logical_model) -> list[Candidate]`（单次 JOIN 查询，选路完成后立即归还 DB 会话，流式与重试期间零 DB 连接占用）及按 `priority ASC` 分组、同组内按 `max(weight, 0)`（全 0 退化等权）无放回加权随机迭代候选序列的纯函数。
- **首包前故障转移规则（`core/router/failover_executor.py`）**：
  - **重试条件（仅限首包前，即尚未向客户端发送 HTTP 状态行/响应头）**：
    - 可重试且计入熔断失败：上游 `429`、`5xx`、`401/403/407`（渠道密钥失效，映射 `502`）、首包/连接/写超时（`504`）、网络连接错误/DNS 或 SSRF 阻断（`502`）、流式首事件前 SSE 协议错误/空流/首事件错误对象、非流式响应超限或非法 JSON（`502`）。
    - **不可重试且不计入熔断失败**：① 上游其他 `4xx`（如 `400/404/413/422`，客户端请求体语义错误，立即原样清洗返回客户端；若当前为 `HALF_OPEN` 探测请求则调用 `abort_probe` 释放探测槽）；② 客户端主动断连（`CancelledError` / `client_gone`，立即终止重试按 `499 client_disconnected` 收尾，若占用了 `HALF_OPEN` 探测槽则 `abort_probe`）；③ 全局上游连接池耗尽 `httpx.PoolTimeout`（`503 upstream_unavailable`，不归咎单渠道熔断）。
    - **首包到达后（流式已收到首个合法 SSE 数据事件并发出 `200` 头）**：任何中途断流或协议错误**绝不重试**，沿用 M2 脱敏中断事件安全结束流并按已生成内容结算。
  - **重试上限、总超时预算与 `fallback_count` 口径**：
    - 单次请求最多发起 `1 + router_max_retries`（默认 `1 + 2 = 3`）次真实上游尝试，每次尝试在剩余候选集中经熔断器 `cb_acquire` 准入；**因处于 `OPEN` 或 `HALF_OPEN` 探测占用而被熔断器直接跳过的渠道不消耗 `router_max_retries` 次数，也不递增 `fallback_count`**。
    - `fallback_count` 定义为：**单次请求在首包前发生可重试上游失败后实际切换备用渠道发起重试的次数**（首次上游请求即成功或直接失败未重试时为 `0`；第 1 渠道失败切第 2 渠道时为 `1`）。
    - 首包前故障转移总预算为 `router_failover_timeout_seconds`（默认 `30.0s`）；每次上游尝试的首包超时取 `min(channel.timeout_ms / 1000.0, remaining_budget_s)`。预算耗尽则不再发起新重试，返回最后一次 `ProxyFailure`（无历史失败则返回 `504 upstream_timeout`）。
    - 若未发起任何上游尝试且所有候选渠道均被熔断器拦截（`OPEN` 或 `HALF_OPEN` 探测在途），返回 **`503`** OpenAI 兼容错误体（`type="service_unavailable"`, `code="upstream_circuit_open"`），响应头附带整数秒 `Retry-After = max(1, ceil(min_retry_after_ms / 1000))`。
    - 请求体内存释放：重试阶段按候选渠道动态构造 `UpstreamRequest`（替换各自的 `base_url`、`api_key`、`upstream_model`），一旦首包成功或放弃重试进入响应阶段，**立即释放原始请求体/payload 引用**，确保长连接 SSE 期间不驻留大请求体。

#### 6.11.2 分布式三态熔断器与单探测 Lua 契约（`core/router/circuit_breaker.py` + `cb_acquire.lua` / `cb_record.lua`）

- **Redis Key 规范（补充 7.2）**：
  1. `cb:channel:{channel_id}`（Hash，兜底 `PEXPIRE = max(window_ms * 2, open_cooldown_ms * 10, 300_000)`）：字段 `state`（`"closed"` | `"open"` | `"half_open"`，Key 不存在视为 `"closed"`）、`epoch`（单调递增整数，防跨周期过期慢请求误伤）、`opened_at_ms`、`open_until_ms`、`probe_id`（当前持有 `HALF_OPEN` 唯一探测名额的 `attempt_id`）、`probe_expires_at_ms`（探测租约到期毫秒戳，防探测进程崩溃导致永久卡死 `HALF_OPEN`）。
  2. `cb:failures:{channel_id}`（ZSET，`score = now_ms`，`member = attempt_id`，`PEXPIRE = window_ms + 60_000`）：`CLOSED` 态滑动窗口失败事件集合。所有时间戳统一取自 Lua 内 `redis.call('TIME')`。
- **`cb_acquire.lua`**：
  - `KEYS = [cb:channel:{cid}, cb:failures:{cid}]`，`ARGV = [attempt_id, open_cooldown_ms, probe_lease_ms, state_ttl_ms]`（其中 `probe_lease_ms = max(channel_timeout_ms + 5000, open_cooldown_ms)`）。
  - 返回 `{allowed_code, mode_or_state, epoch, retry_after_ms}`：
    - `state == "closed"` → `{1, "closed", epoch, 0}`（放行）；
    - `state == "open"` 且 `now_ms < open_until_ms` → `{0, "open", epoch, open_until_ms - now_ms}`（拒绝）；
    - `state == "open"` 且 `now_ms >= open_until_ms` → 原子切为 `state="half_open"`、写入 `probe_id=attempt_id` 与 `probe_expires_at_ms=now_ms+probe_lease_ms`，返回 `{2, "half_open", epoch, 0}`（放行唯一探测请求，且标记发生了 `open -> half_open` 转移）；
    - `state == "half_open"`：若 `probe_id == ""` 或 `now_ms >= probe_expires_at_ms`（前序探测已释放或超时自愈），重新授予 `probe_id=attempt_id` 并返回 `{2, "half_open", epoch, 0}`；否则返回 `{0, "half_open", epoch, max(1, probe_expires_at_ms - now_ms)}`（拒绝并发探测）。
- **`cb_record.lua`**：
  - `KEYS = [cb:channel:{cid}, cb:failures:{cid}]`，`ARGV = [attempt_id, mode, acquire_epoch, event, window_ms, failure_threshold, open_cooldown_ms, state_ttl_ms]`，`event ∈ {"success", "failure", "abort_probe"}`。
  - 返回 `{new_state, transitioned}`（`transitioned ∈ {0, 1}`）：
    - `event == "abort_probe"`：仅当 `mode == "half_open" and cur_state == "half_open" and cur_probe == attempt_id` 时清空 `probe_id=""`、`probe_expires_at_ms="0"`（不改 `half_open` 状态、不计失败），返回 `{cur_state, 0}`；
    - `mode == "half_open"`：仅当 `cur_state == "half_open" and cur_probe == attempt_id` 时生效——`success` 则 `epoch + 1`、置 `state="closed"`、清空 `probe_id` 并 `DEL cb:failures:{cid}`，返回 `{"closed", 1}`；`failure` 则 `epoch + 1`、置 `state="open"`、`open_until_ms = now_ms + open_cooldown_ms`、清空 `probe_id`，返回 `{"open", 1}`；
    - `mode == "closed"`：`success` 返回 `{cur_state, 0}`；`failure` 时若 `tonumber(acquire_epoch) < cur_epoch` 或 `cur_state ~= "closed"`（跨周期滞后慢请求）直接忽略返回 `{cur_state, 0}`，否则在 `KEYS[2]` 中 `ZREMRANGEBYSCORE -inf (now_ms - window_ms)` + `ZADD now_ms attempt_id`，当 `ZCARD >= failure_threshold` 时 `epoch + 1`、置 `state="open"`、`open_until_ms = now_ms + open_cooldown_ms` 并返回 `{"open", 1}`。
- **Redis 故障降级**：熔断器属于可用性治理层，若 Redis 不可用/超时，执行进程内 1s 短退避 + 单协程探测门闩，期间 `fail-open` 视为 `"closed"` 放行并限频 `WARNING`，绝不因熔断器 Redis 故障阻断健康上游。

#### 6.11.3 请求日志异步批写 Worker 与管理端统计报表（`workers/log_batch_writer.py` + `api/admin/analytics.py`）

- **`workers/log_batch_writer.py` + `storage/mysql/repositories/request_logs.py`**：
  - 消费 `stream:request_logs`，消费者组固定为 `fluxgate_request_logs`（`XGROUP CREATE ... 0 MKSTREAM`）。启动时及每隔 `log_writer_autoclaim_interval_seconds(30)` 执行完整游标循环的 `XAUTOCLAIM`（空闲阈值 `log_writer_claim_idle_ms(60000)`，严禁在 `next_cursor != "0-0"` 且当页 `entries == []` 时提前 `break`）。
  - **攒批策略**：内存缓冲达到 `log_writer_batch_size(200)` 条，或距离首条入缓冲达 `log_writer_flush_interval_ms(1000)` 毫秒时，执行单条多值 `INSERT INTO request_logs (...) VALUES ...` 批量入库，提交成功后批量 `XACK`。收到 `stop_event` 优雅停机时，**必须先将缓冲内残余日志 flush 入库并 `XACK` 后再退出**。
  - **17 字段 → 15 列精确转换契约**：
    - 剔除 `request_logs` 表不存在的 `internal_request_id` 与 `outcome` 两个字段；
    - `request_id` 为空时回退 `internal_request_id`，截断 `[:191]`；`model` 截断 `[:128]`；
    - `api_key_id`、`channel_id`、`ttft_ms` 遇到空字符串 `""` 必须转为 `None`（`NULL`）；
    - `is_stream` 严格按 `val == "1"` 转布尔值（**严禁 `bool(val)`**）；
    - `usage_source` 校验属于 `{"upstream", "estimated", "none"}`；`prompt_tokens`、`completion_tokens`、`latency_ms`、`fallback_count` 钳制在 `0..2_147_483_647`；`cost_micros` 为非负 `BIGINT`；
    - `created_at_ms` 转换为 `datetime.fromtimestamp(int(v) / 1000.0, tz=UTC)` 写入 `created_at`。
  - **单条毒丸隔离与尽力而为容错**：单条字段畸形消息在解析阶段单独剔除、`WARNING` 告警并立即 `XACK`，绝不连累同批其余合法日志；MySQL 批量写入瞬时异常时保留 PEL 待重试，超过 `log_writer_max_deliveries(3)` 次仍失败则 `WARNING`（`event=log_batch_dropped`）并 `XACK` 丢弃，不阻塞队列。
  - 在 `workers/__init__.py`（`run_workers`）中为 `LogBatchWriter` 分配独立的阻塞读 Redis 连接池（`socket_timeout >= max(redis_socket_timeout, log_writer_flush_interval_ms / 1000 + 5)`），与 `BillingConsumer`、`Reconciler` 三任务协同运行与停机排空。
- **管理端日志查询与按天/按模型聚合报表（扩展 `api/admin/analytics.py` 与 `schemas/analytics.py`）**：
  1. `GET /admin/tenants/{tenant_id}/request-logs`（租户不存在返 404）与 `GET /admin/request-logs`：支持可选 `tenant_id`、`model`、`status_code`、`start_time`、`end_time`、`cursor`（`WHERE id < cursor ORDER BY id DESC`）、`limit(1..100)`，返回 `{items, next_cursor, has_more}`。
  2. `GET /admin/tenants/{tenant_id}/analytics/usage`（租户不存在返 404）与 `GET /admin/analytics/usage`：支持可选 `tenant_id`、`model`、`start_date`（`YYYY-MM-DD` UTC，含）、`end_date`（`YYYY-MM-DD` UTC，含；`start_date > end_date` 返回 422）。过滤条件统一转写为半开时间区间 `created_at >= start_dt AND created_at < end_next_day_dt`（命中 `idx_tenant_created` 索引范围扫描，禁止在 `WHERE` 子句对列套 `DATE(created_at)` 函数！），按 `(CAST(created_at AS DATE), model)` 分组并按 `day DESC, model ASC` 排序，返回各桶统计（`day`、`model`、`total_requests`、`success_requests`、`error_requests`、`fallback_requests`、`prompt_tokens`、`completion_tokens`、`total_cost_micros`、`avg_latency_ms`、`avg_ttft_ms`）及全量汇总 `summary`。

#### 6.11.4 Prometheus `/metrics` 可观测指标与跨进程对账桥接（`core/observability/metrics.py` + `api/ops.py`）

- **`GET /metrics`（`api/ops.py`）**：公开运维探针端点（与 `/healthz`、`/readyz` 同级，无需 Bearer Token），返回标准 Prometheus 文本格式（`CONTENT_TYPE_LATEST`）。每次抓取前以 `timeout=1.0s` 尽力采集 Redis 实时状态（Redis 不可用时置 `fluxgate_redis_scrape_up = 0` 并正常返回 `200` 进程内指标，绝不抛 5xx）：
  - Stream 积压与 Pending：`XLEN` 与 `XPENDING` 摘要更新 `fluxgate_stream_backlog_entries{stream}`（`billing_ledger` / `request_logs` / `billing_dlq`）与 `fluxgate_stream_pending_entries{stream, group}`；
  - 熔断器状态：扫描 `cb:channel:*` 更新 `fluxgate_circuit_breaker_state{channel_id}`（`0`=closed、`1`=half_open、`2`=open；若 `state=="open"` 且当前已过 `open_until_ms` 仍按存储态或计算态一致展示）；
  - **跨进程对账指标桥接（`metrics:reconciler` Redis Hash）**：因 `Reconciler` 运行于独立 `workers` 进程，`Reconciler.run_once()` 每轮结束时以 best-effort 写入 Redis Hash `metrics:reconciler`（`HINCRBY` 累加 `reclaimed_total`、`drift_detected_total`、`drift_repaired_total`；`HSET` 更新 `last_max_abs_drift_micros`、`last_run_timestamp_ms`），`GET /metrics` 读取该 Hash 同步暴露 `fluxgate_reconciler_reclaimed_total`、`fluxgate_reconciler_drift_detected_total`、`fluxgate_reconciler_drift_repaired_total`、`fluxgate_reconciler_last_max_drift_micros`。
- **低基数标签铁律（防指标爆炸）**：**严禁**将 `request_id`、`internal_request_id`、`api_key_id`、`tenant_id` 或未匹配路由的原始 URL Path 放入任何 Prometheus Label！`MetricsMiddleware`（纯 ASGI 中间件，流式响应以响应完整结束计耗时）读取匹配后的路由模板 `scope["route"].path`，未命中路由统一归并为 `"unmatched"`。核心进程内指标：`fluxgate_http_requests_total{method,route,status}`、`fluxgate_http_request_duration_seconds{method,route}`、`fluxgate_proxy_requests_total{model,channel_id,outcome,status}`、`fluxgate_proxy_ttft_seconds{model,channel_id}`、`fluxgate_router_failover_total{model,from_channel_id,reason}`、`fluxgate_circuit_breaker_transitions_total{channel_id,to_state}`、`fluxgate_ratelimit_rejected_total{dimension}`、`fluxgate_quota_rejected_total{reason}`。

#### 6.11.5 新增 M5 Settings 与零冲突文件所有权

- **新增 M5 Settings（共 10 项，同步 `.env.example` / `docker-compose.yml` `gateway`+`workers` / `README.md` / `test_deploy_config_sync.py`）**：
  - 路由与熔断（5 项）：`cb_window_seconds=60`、`cb_failure_threshold=5`、`cb_open_cooldown_seconds=30`、`router_max_retries=2`、`router_failover_timeout_seconds=30.0`；
  - 日志批写 Worker（5 项）：`log_writer_batch_size=200`、`log_writer_flush_interval_ms=1000`、`log_writer_claim_idle_ms=60000`、`log_writer_autoclaim_interval_seconds=30`、`log_writer_max_deliveries=3`。
- **M5 文件所有权（三阶段零重叠划分）**：
  - **任务 0（配置与测试前缀基座，先行合入 `main`）**：`config.py`、`.env.example`、`docker-compose.yml`、`tests/itest_support.py`（`REDIS_TEST_PREFIXES` 补充 `"cb:"`、`"metrics:"`）、`tests/unit/test_deploy_config_sync.py`、`tests/unit/test_config_m5.py`、`README.md`（配置表占位）。
  - **任务 A（加权路由 + 分布式三态熔断 + 首包前故障转移 + Prometheus `/metrics`）**：`core/router/{__init__,channel_selector,load_balancer,circuit_breaker,failover_executor}.py`、`storage/redis/lua/{cb_acquire,cb_record}.lua`、`core/observability/{__init__,metrics}.py`、`api/middlewares/{__init__,metrics}.py`、`api/ops.py`、`api/v1/chat.py`、`api/deps.py`、`main.py`、`core/proxy/stream_proxy.py`、`core/ratelimit/limiter.py`、`core/billing/quota_manager.py`（仅必要指标埋点）及对应单元/集成/E2E 测试。
  - **任务 B（请求日志批写 Worker + 日志查询与按天/按模型聚合报表 + Reconciler 指标桥接 + README 完整文档）**：`workers/log_batch_writer.py`、`workers/__init__.py`、`workers/reconciler.py`、`storage/mysql/repositories/request_logs.py`、`api/admin/analytics.py`、`api/admin/schemas/analytics.py`、`README.md` 及对应单元/集成测试。任务 A 与任务 B 文件集合完全不相交（`∅`）。

### 6.12 M6 契约：慢 SQL `EXPLAIN` 索引调优 + Locust 压测体系 + 架构文档与真实实测报告（v1.8 新增，M6 并行开发的唯一依据）

#### 6.12.1 慢 SQL `EXPLAIN` 诊断与 `0003_m6_query_indexes` 复合索引调优

针对 M4/M5 跨模块评审识别的三大大数据量查询退化路径，新增 Alembic 迁移 `migrations/versions/0003_m6_query_indexes.py`（`down_revision = "0002_binary_identifier_collation"`）并同步 `storage/mysql/models.py` ORM 索引元数据（严格支持 `upgrade` / `downgrade` 往返无损）：
1. **`quota_ledgers.idx_tenant_type_id (tenant_id ASC, change_type ASC, id DESC)`**：
   - 优化目标：① 冷启动懒加载与对账漂移修复的充值水位点查 `SELECT COALESCE(MAX(id), 0) FROM quota_ledgers WHERE tenant_id = :tid AND change_type = 'RECHARGE'`（海量 `CONSUME` 流水下从扫描全部消费行降为 `O(1)` 覆盖索引单点逆序定位 `Select tables optimized away` / `Using index`）；② 管理端按类型过滤游标分页 `GET /admin/tenants/{tid}/ledgers?change_type=...` 与 `GET /admin/ledgers?tenant_id=...&change_type=...`（零非匹配类型扫描、零 `filesort`）。
2. **`request_logs.idx_reqlog_tenant_id_id (tenant_id ASC, id DESC)`**：
   - 优化目标：指定租户请求日志游标分页 `GET /admin/tenants/{tid}/request-logs`（`WHERE tenant_id = :tid AND id < :cursor ORDER BY id DESC LIMIT n`），消除无时间范围条件下对低频租户走 `PRIMARY(id)` 全表逆序过滤或走 `idx_tenant_created` 触发 `Using filesort` 的退化。
3. **`request_logs.idx_reqlog_created_model (created_at ASC, model ASC)`**：
   - 优化目标：管理端全局跨租户按天/按模型聚合报表 `GET /admin/analytics/usage?start_date=...&end_date=...`（无 `tenant_id` 前缀时无法命中 `idx_tenant_created`），从全表扫描 `type=ALL` 升级为 `created_at` 半开时间区间 `type=range` 索引范围扫描。
- **可复现实测审计脚本 `scripts/explain_audit.py`**：支持在真实 MySQL 8.0 中构造多租户 skewed 数据集（≥50,000 行流水与日志），自动对比 `0002` 与 `0003` 下上述三条查询的 `EXPLAIN` 执行计划与 `EXPLAIN ANALYZE` 实际扫描行数/毫秒耗时，输出机器可读结果 `benchmarks/results/explain_audit.json` 并清理测试数据。

#### 6.12.2 Locust 压测套件、初始化造数与一键实测脚本

1. **`scripts/seed_demo.py`**：幂等控制面初始化 CLI，经 `/admin/*` 接口一键创建租户、幂等注资充值、签发 API Key、注册主/备 `mock_upstream` 渠道与逻辑模型映射及模型定价，输出 JSON 凭证清单供压测与联调（含后续 M7）直接消费。
2. **`benchmarks/locustfile.py`**：基于 `locust.HttpUser` 的多场景真实负载模型（兼容 `--headless` 与 Web UI）：
   - 混合支持：① SSE 流式对话（逐块解析直至 `[DONE]`，额外上报自定义 `chat_sse_ttft` 首包毫秒指标）；② 非流式 JSON 对话；③ `GET /v1/models` 模型发现。
   - 支持环境变量切换稳态吞吐模式与限流/防超扣压力模式（`BENCH_ALLOW_429`、`BENCH_ALLOW_402`），精确区分预期业务拦截（429/402）与非预期网关错误（5xx/连接异常）。
3. **`scripts/run_benchmark.py`**：一键全链路实测编排脚本（拉起真实网关、后台三 Worker、主备 Mock 上游并执行 4 组实测矩阵），产出原始实测数据 `benchmarks/results/latest_benchmark.json`：
   - **矩阵 1（并发阶梯吞吐与尾延迟）**：Locust 无头压测多并发档位下的 QPS、P50/P95/P99 延迟、SSE TTFT P50/P95/P99 与错误率；
   - **矩阵 2（多维原子限流准确率）**：突发流量下 RPM / TPM / 并发租约拦截精准度核验；
   - **矩阵 3（高并发紧预算零超扣与 1.3 不变式证明）**：多租户紧余额高并发流式冲击后，核验全过程 `Redis.balance >= 0`、落库后 `MySQL.balance >= 0`、`MySQL 扣减总额 == Σ(CONSUME 流水) == Σ(request_logs.cost_micros)` 且 `Reconciler` 漂移数为 `0`；
   - **矩阵 4（上游故障注入无感切换与熔断恢复）**：主渠道注入 500 故障下备用渠道接管成功率、自动熔断 `OPEN` 与冷却后单探测恢复 `CLOSED` 实测。

#### 6.12.3 架构文档、实测压测报告与文件所有权

- **真实性铁律（第 9 章验收标准）**：`docs/BENCHMARK_REPORT.md` 中的每一项 QPS、P50/P95/P99、限流计数、对账结果与 `EXPLAIN ANALYZE` 耗时**必须 100% 源自本机真实运行产出的 `benchmarks/results/*.json`**，如实标注硬件、OS（Windows）、单/多进程配置与 Mock 上游延迟参数，**严禁预设或虚构任何数字**。
- **M6 文件所有权（零重叠划分）**：
  - **任务 A（慢 SQL 索引迁移 + `EXPLAIN` 审计脚本 + 架构全景文档）**：`src/fluxgate/storage/mysql/models.py`、`migrations/versions/0003_m6_query_indexes.py`、`scripts/explain_audit.py`、`docs/ARCHITECTURE.md`、`tests/unit/test_m6_indexes_metadata.py`、`tests/integration/test_m6_migrations_and_explain.py`。
  - **任务 B（Locust 压测套件 + 造数与全链路压测运行器）**：`benchmarks/__init__.py`、`benchmarks/locustfile.py`、`scripts/seed_demo.py`、`scripts/run_benchmark.py`、`tests/unit/test_benchmark_tools_m6.py`、`tests/e2e/test_locust_and_seed_m6.py`。
  - **合流实测与报告阶段（任务 A/B 合入后在无竞争负载下统一执行）**：运行 `explain_audit.py` 与 `run_benchmark.py` 生成 `benchmarks/results/{explain_audit,latest_benchmark}.json`，据此撰写 `docs/BENCHMARK_REPORT.md` 并完成 `README.md` 最终打磨。

### 6.13 M7 契约：与 `MODULAR-RAG-MCP-SERVER` 零侵入 YAML 上下游闭环联调演示（v1.9 新增）

- **零侵入设计原则（严禁修改下游仓库源码与用户私有 `config/settings.yaml`）**：
  - 下游项目 `MODULAR-RAG-MCP-SERVER` 采用可插拔配置驱动架构（`src.core.settings.load_settings(yaml_path)` + `src.libs.llm.LLMFactory` 注册 `openai` -> `OpenAILLM(base_url, api_key, model)`）。
  - 联调全程对下游仓库目录（默认自动探测本机嵌套路径 `H:\Project\MODULAR-RAG-MCP-SERVER-main\MODULAR-RAG-MCP-SERVER-main` 或外层目录 / `--rag-repo` / `RAG_MCP_REPO_PATH`）保持 **100% 只读**：在临时目录动态生成独立的 `settings.fluxgate.runtime.yaml`，将 `llm.provider="openai"`、`llm.base_url="http://127.0.0.1:<gateway_port>/v1"`、`llm.api_key="fg-..."`、`llm.model="gpt-4o-mini"` 指向 FluxGate 数据面。
- **交付物清单**：
  1. **`examples/rag_mcp/settings.fluxgate.yaml`**：可直接复制到 `MODULAR-RAG-MCP-SERVER` 使用的标准脱敏 YAML 配置模板（含 `llm`、`vision_llm`、`rerank.provider="llm"`、`ingestion.chunk_refiner.use_llm=true`、`ingestion.metadata_enricher.use_llm=true` 对接说明）。
  2. **`scripts/demo_rag_mcp.py`**：一键可复现上下游闭环演示编排脚本（带非空存储防误删门禁 `--force-clean`），自动拉起主备 `mock_upstream`、FluxGate 网关与后台三 Worker，调用 `seed_demo.seed_environment` 签发租户密钥，动态生成临时 YAML 并驱动真实 `MODULAR-RAG-MCP-SERVER` 组件（支持 `--rag-python` 优先选用 `RAG_MCP` 环境解释器或当前解释器；若 CI 环境未检出下游仓库则支持 `--standalone-fallback` 协议等价模拟）完成 **4 大上下游协同场景**：
     - **场景 1（基础可插拔接入）**：`load_settings(yaml)` → `LLMFactory.create(settings).chat(...)` 直连 FluxGate 完成对话补全并返回精确 `usage`；
     - **场景 2（知识摄取并发链路 C5 + C6）**：`ChunkRefiner`（`ThreadPoolExecutor` 多线程并发调用）与 `MetadataEnricher` 经 FluxGate 完成多文档块智能润色（`refined_by == "llm"`）与结构化标题/摘要/标签抽取（`enriched_by == "llm"`），同时验证 FluxGate 并发租约与预冻结结算；
     - **场景 3（查询重排高可用容灾 B7.7 × M5 故障转移）**：主渠道注入 `500` 故障期间运行 `LLMReranker.rerank(query, candidates)`，验证 FluxGate 首包前无感切换备用渠道返回合法 JSON 评分数组，使下游 RAG 重排 **100% 成功零降级**，且 `request_logs.fallback_count >= 1`；
     - **场景 4（紧配额拦截 402 × 下游优雅降级 + 全链路对账审计）**：使用仅剩微不足道余额的受限租户 Key 触发 FluxGate `402 insufficient_quota`，验证 `MODULAR-RAG-MCP-SERVER` 的 `ChunkRefiner` 自动捕获 `OpenAILLMError` 并优雅回退至规则清理（`refined_by == "rule"`）；最后等待 Worker 排空并经 `/admin/tenants/{id}/ledgers`、`/admin/tenants/{id}/request-logs`、`/admin/tenants/{id}/analytics/usage`、`/metrics` 与 `Reconciler` 验证第 1.3 节资金不变式（`MySQL.balance == Redis.balance`、账实零偏差）！
  3. **`docs/M7_RAG_MCP_INTEGRATION.md` 与 `README.md` 更新**：记录双项目上下游调用拓扑图、YAML 零代码切换指南、本机真实联调输出摘要与跨项目面试亮点。
  4. **测试覆盖**：`tests/unit/test_demo_rag_mcp_m7.py`（YAML 模板与渲染、嵌套仓库路径探测、脱敏校验）与 `tests/e2e/test_rag_mcp_closed_loop_m7.py`（端到端闭环验证）。

---

## 7. 存储层设计

### 7.1 MySQL 8.0 表（共 6 张）

| 表名 | 职责 | 关键字段 | 索引与并发设计 |
| :--- | :--- | :--- | :--- |
| `tenants` | 租户与资金账户 | `id`, `name`, `balance_micros`, `total_recharged_micros`, `status`, `updated_at` | 余额变更仅用**原子增量 SQL**；`version` 仅用于管理端并发修改租户资料 |
| `api_keys` | 密钥与限流策略 | `id`, `tenant_id`, `key_prefix`, `key_hash` CHAR(64), `rpm_limit`, `tpm_limit`, `expires_at`, `is_active` | `UNIQUE uk_key_hash`；`idx_tenant_id`。租户级并发上限放 `tenants.concurrency_limit` |
| `upstream_channels` | 渠道与路由 | `id`, `name`, `provider_type`, `base_url`, `api_key_enc`, `priority`, `weight`, `is_enabled`, `timeout_ms` | 读多写少 |
| `channel_models` | 渠道↔模型映射 | `channel_id`, `logical_model`, `upstream_model` | `UNIQUE (channel_id, logical_model)`；取代 v1.0 的 JSON 字段，便于查询与索引 |
| `model_pricings` | 计费单价 | `model_name`, `input_micros_per_1m`, `output_micros_per_1m`, `default_max_tokens` | `UNIQUE uk_model_name` |
| `quota_ledgers` | 资金流水 | `id`, `request_id`, `tenant_id`, `change_type` (`RECHARGE`/`CONSUME`/`ADJUST`), `amount_micros`, `balance_after_micros`, `created_at` | `UNIQUE uk_request_id`（异步消费幂等）；`idx_tenant_id_id (tenant_id, id DESC)`。**v1.0 的 REFUND 类型移除**：结算是净额，退差价不产生单独流水 |
| `request_logs` | 请求审计 | `id`, `request_id`, `tenant_id`, `api_key_id`, `model`, `channel_id`, `prompt_tokens`, `completion_tokens`, `usage_source`, `cost_micros`, `ttft_ms`, `latency_ms`, `is_stream`, `fallback_count`, `status_code`, `created_at` | `idx_tenant_created (tenant_id, created_at DESC)`；数据量大时按月分区（可选） |

> 说明：实际为 7 张表（含 `channel_models`），v1.0 中“5 张/6 张”的口径混乱已修正。

### 7.2 Redis 7 Key 规范

> **单节点约束（⚠️ 决策 D2）**：Lua 脚本同时操作 `balance` / `reservation` / `inflight_zset` / Stream 多个 Key，在 Redis Cluster 下会跨槽失败。v1 按**单节点 Redis**设计；若要支持 Cluster，需统一 hash tag（如 `{tenant_id}`）并重构 Key 设计。

| Key | 类型 | TTL | 用途 |
| :--- | :--- | :--- | :--- |
| `auth:apikey:{key_hash}` | String(JSON) | 30m+抖动；空值 60s | 鉴权二级缓存 |
| `rl:rpm:{key_id}` | ZSET | 窗口长度+余量 | RPM 滑动窗口 |
| `rl:tpm:{key_id}` | Hash | 3600s | TPM 令牌桶 |
| `conc:tenant:{tenant_id}` | ZSET | 随续租 | 并发活跃流租约 |
| `quota:balance:{tenant_id}` | String(Int) | 无 | 实时可用额度（可由 MySQL 重建） |
| `quota:reservation:{req_id}` | Hash | 600s（>最长请求时长） | 预冻结凭证 |
| `quota:inflight_zset` | ZSET | 常驻 | 在途预占超时索引，供回收扫描 |
| `cb:channel:{channel_id}` | Hash | 300s | 熔断状态 |
| `stream:billing_ledger` | Stream | **不使用 `MAXLEN` 近似裁剪**（会丢未消费账单）；仅在确认已落库后 `XTRIM MINID`，并监控积压 | 账单可靠队列 |
| `stream:request_logs` | Stream | `MAXLEN ~ 100000`（允许丢旧日志） | 日志缓冲 |
| `stream:billing_dlq` | Stream | 常驻 | 账单死信队列 |
| `channel:cache_invalidate` | Pub/Sub | — | L1 缓存失效广播 |

---

## 8. 技术选型与工程约定

| 类别 | 选型 | 理由 |
| :--- | :--- | :--- |
| Web | `FastAPI` + `Uvicorn` | asyncio 原生，适合大量长连接 SSE |
| 上游客户端 | `httpx.AsyncClient` | 流式读取 + 连接池复用 |
| MySQL | `MySQL 8.0` + `SQLAlchemy 2.0 Async` + `asyncmy`（备选 `aiomysql`） | 全异步；Alembic 迁移 |
| Redis | `Redis 7` + `redis.asyncio` | Lua 原子、Stream、Pub/Sub |
| 计量 | `tiktoken` | 本地估算与兜底（非 OpenAI 模型为近似值） |
| 指标 | `prometheus-client` | `/metrics` |
| 测试 | `pytest` + `pytest-asyncio` + `testcontainers`（或 docker compose 起依赖）+ `fakeredis` 仅限不含 Lua 的纯逻辑单测 | **Lua/Stream 行为必须用真 Redis 集成测试**，fakeredis 不可信 |
| 压测 | `Locust` | QPS/P99 报告 |
| 质量 | `ruff` + `mypy` + `pre-commit` | 统一风格 |
| 版本 / 依赖 | Python 3.12，运行环境优先用 **Anaconda 环境 `fluxgate`**（决策 D1 ✅ 已修订）；依赖声明在 `pyproject.toml`，用 `pip install -e ".[dev]"` 安装 | 现代 asyncio（`TaskGroup`、`asyncio.timeout`）；`uv` 仅作为可选的加速安装器 |

**工程约定**：全链路 `request_id`；所有金额为整数微元；时间统一 UTC；配置只来自环境变量；密钥永不入日志；Lua 脚本入库为独立 `.lua` 文件并有对应集成测试。

---

## 9. 里程碑、验收标准与测试策略

| 阶段 | 交付 | 补全知识点 | 验收标准 |
| :--- | :--- | :--- | :--- |
| **M0：规格冻结与工程脚手架** | 本文档定稿、git 初始化、`pyproject`、`docker-compose`（MySQL+Redis）、CI 骨架、lint/test 流水线 | Docker Compose、Python 打包 | `docker compose up` 后依赖健康；`pytest` 空跑通过 |
| **M1：存储建模与控制面** | 7 张表迁移、仓储层、管理员鉴权、租户/充值/Key/渠道/定价 CRUD | FastAPI 依赖注入、SQLAlchemy 异步、连接池 | Swagger 可开户→充值→发 Key；充值幂等有单测 |
| **M2：Mock 上游 + SSE 反向代理** | Mock LLM、`/v1/chat/completions` 同步+流式透传、TTFT 统计、`X-Request-ID` | SSE 协议、StreamingResponse、取消语义 | 官方 OpenAI SDK 流式/非流式均可对话；断连时上游连接被及时关闭 |
| **M3：鉴权缓存 + 限流** | L1/L2 鉴权（防穿透/击穿/Pub/Sub 失效）、`rate_limit.lua` | Cache-Aside、Lua、ZSET/令牌桶 | 吊销 Key 后 ≤5s 全实例拦截；并发/RPM/TPM 超限精准 429；进程强杀后并发槽 ≤120s 自愈 |
| **M4：预冻结计费 + 异步账务** | 预冻结/结算/回收 Lua、`billing_consumer`、`reconciler`、游标分页 | Stream 消费者组/ACK/XAUTOCLAIM、事务幂等 | 余额仅够 1 次调用时并发 50 流式请求：**仅 1 个成功、余额恒 ≥0、1.3 不变式成立**；断连/取消/上游异常三类结算单测通过；kill Worker 后消息不丢不重 |
| **M5：路由熔断 + 日志流水线** | 加权路由、三态熔断、首包前重试、日志攒批、`/metrics` | 熔断状态机、批写削峰 | 注入主渠道 500：请求无感切备用、主渠道自动熔断并恢复 |
| **M6：压测与交付** | Locust 压测、慢 SQL `EXPLAIN` 调优、README、架构图、压测报告 | 压测指标解读、调优 | 产出真实实测报告（QPS/P99/限流准确率/零超扣证明），**不预设数字** |
| **M7（可选）** | 将你的 RAG-MCP 项目 LLM Provider 指向 FluxGate 做联调演示 | — | 两个项目形成“上下游闭环”的演示脚本 |

**测试分层**：`unit`（计费取整、熔断状态机、路由算法）→ `integration`（真 Redis 的 Lua 原子性与并发、真 MySQL 的事务幂等）→ `e2e`（Mock 上游 + 断连/故障转移/超扣场景）。**并发正确性类测试**（超扣、幂等、重复消费）为合并门禁。

**M2–M4 强约束（v1.3 新增，沉淀自 M1 跨模块评审，后续任务卡必须原样引用，与 6.3 正文冲突时以本节为准）**：
1. **账务 `request_id` 必须由网关服务端生成**（如 `consume:{uuid4()}`），**严禁**直接使用客户端可控的 `X-Request-ID` 作为 `quota_ledgers.request_id` 或 `quota:reservation:{req_id}`；`X-Request-ID` 仅用于链路追踪。不同类型流水使用不同前缀（`recharge:` / `consume:` / `adjust:`）。
2. **账务落库锁序**：`billing_consumer` 的单事务必须与 M1 充值保持同一锁序——先快速路径查 `uk_request_id` → `UPDATE tenants`（排他行锁）→ 读新余额 → `INSERT quota_ledgers`（撞 `uk_request_id` 则 ROLLBACK 并 ACK）；一个事务内处理多个租户时必须按 `tenant_id ASC` 排序。此条取代 6.3 第 6 条中“先 INSERT 后 UPDATE”的字面顺序。
3. **充值同步与懒加载竞态（防双倍加款）**：M4 的余额懒加载必须在同一个 MySQL 一致性读事务里同时读取 `tenants.balance_micros` 与该租户 `RECHARGE` 流水的最大 `id`，原子写入 `quota:balance:{tid}` 与水位键 `quota:recharge_seq:{tid}`；`incrby_if_exists.lua` 须新增参数 `ledger_id`，仅当余额 Key 存在**且** `ledger_id` 大于水位时才 `INCRBY` 并推进水位。该改造属于 M4 交付范围并需有并发集成测试。
4. **租户状态缓存失效**：M3 一旦缓存租户 `status` / `concurrency_limit`，`PATCH /admin/tenants/{id}` 必须同步删缓存并向 `channel:cache_invalidate` 发布 `{"type":"tenant","tenant_id":N}`。
5. **Lua 执行器**：M3 开始前在 `storage/redis/` 提供统一的脚本执行器（进程级缓存 SHA1，`EVALSHA`，遇 `NoScriptError` 自动 `SCRIPT LOAD` 重试），禁止在热路径每次 `register_script`。
6. **上游 SSRF**：M2 的 `httpx` 出站层须在 DNS 解析后再次校验目标 IP（防 DNS rebinding）；任何环境都封禁链路本地/元数据网段 `169.254.0.0/16`、`fe80::/10`。
7. **标识符大小写**：`request_id`、模型名等标识符一律大小写敏感（二进制排序规则），与 Redis Key 语义一致。
8. **M3↔M4 释放权移交与防双重回补（v1.5 新增，沉淀自 M3 评审）**：`quota_prefreeze.lua` 计算 `max_freeze` 时输出上限必须乘以候选数 `(body.n or 1)`（与 `Limiter` 预估对齐）；`quota_prefreeze.lua` 成功后必须同步调用 `lease.handoff_to_settlement()`（停止 `lease.release` 的 Redis 释放但保留流式续租），由 `quota_settle.lua` / `quota_reclaim.lua` 以 **`DEL quota:reservation:{req_id} == 1`** 作为全部副作用（退余额、删并发槽、回补 TPM、`XADD` Stream）的唯一前置门控；若 `lease.is_noop` 为真（限流走了 `fail_open` 未扣过 TPM），传给 `quota_settle.lua` 的 `tpm_refund` 必须强制置 `0`；回补 TPM 时优先按 `rl:tpm:{key_id}` Hash 的 `cap` 字段封顶。

---

## 10. 审计修订记录（v1.0 → v1.1）

| # | 级别 | v1.0 的问题 | v1.1 处理 |
| :-- | :-- | :--- | :--- |
| 1 | 🔴 严重 | **限流+预冻结“单个 Lua”与 Key 分散，Cluster 下跨槽失败**；文档未声明部署约束 | 拆成独立 Lua；明确 v1 为单节点 Redis（决策 D2） |
| 2 | 🔴 严重 | 余额真相源与 Redis 宕机/驱逐的恢复路径缺失，Redis 与 MySQL 关系不清 | 新增 1.3 一致性模型与不变式；懒加载带锁；AOF；对账以 MySQL 为准 |
| 3 | 🔴 严重 | `finally` 在客户端断连被 cancel 时可能被打断，结算丢失 | 结算用 `asyncio.shield`/后台 Task，并强制三类场景单测 |
| 4 | 🔴 严重 | “首包前重试”未说明实现前提：SSE 响应头一旦发出就无法再切换渠道 | 明确“先拿到上游首个 chunk 再返回 200” |
| 5 | 🔴 严重 | **`/admin/*` 无鉴权设计** | 新增独立管理员鉴权与操作审计 |
| 6 | 🟠 重要 | `stream:billing_ledger` 用 `MAXLEN ~` 近似裁剪，会丢未消费账单 | 账单流不做近似裁剪，落库确认后 `XTRIM MINID`；日志流才允许 MAXLEN |
| 7 | 🟠 重要 | 并发租约写“动态续期”但无机制，长流会被误判过期 | 明确 30s 续租、120s TTL |
| 8 | 🟠 重要 | TPM 仅按预估扣减，结算后不回补，限流失真 | 结算时按实际用量回补 |
| 9 | 🟠 重要 | Pub/Sub 缓存失效可能丢消息，却被描述为强一致 | 明确 at-most-once，L1 的 5s TTL 为兜底上界 |
| 10 | 🟠 重要 | 日志既写“Stream/List”又写“内存缓冲”，自相矛盾，且内存缓冲会丢日志 | 统一走 `stream:request_logs`，账务与日志分流 |
| 11 | 🟠 重要 | Billing Consumer 缺 Pending 接管（XAUTOCLAIM）、死信、Reaper 单实例保证 | 补充；Reaper 用分布式锁 |
| 12 | 🟠 重要 | 僵尸预占的回收策略未定义（全退/全扣） | 默认全额退款，列为决策 D5 |
| 13 | 🟡 一般 | 表数量口径混乱（“5 张/6 张”）；`supported_models` 用 JSON 不利于查询 | 拆出 `channel_models`，共 7 张 |
| 14 | 🟡 一般 | 账本类型 `CHARGE` 语义与“充值”混淆，`REFUND` 与净额结算冲突 | 改为 `RECHARGE/CONSUME/ADJUST` |
| 15 | 🟡 一般 | 单价“每千 Token”在低价模型上取整损失；取整规则未定义 | 改为“每百万 Token”，统一 ceil |
| 16 | 🟡 一般 | `tenants.version` 乐观锁与 Consumer 实际更新方式混淆 | 余额只用原子增量 SQL，`version` 仅管理端使用 |
| 17 | 🟡 一般 | RPM 同时写成 String 与 ZSET；限流维度（Key/租户）混用 | 统一 ZSET 滑动窗口；明确 RPM/TPM 按 Key、并发/额度按租户 |
| 18 | 🟡 一般 | tiktoken 被当作通用精确计量 | 标注为近似，记录 `usage_source`，估算值受 `max_freeze` 封顶 |
| 19 | 🟡 一般 | 缺 `/healthz`、`/metrics`、结构化日志、优雅停机、渠道密钥加密 | 补充 |
| 20 | 🟡 一般 | 缺范围边界、测试门禁、`fakeredis` 无法验证 Lua 的风险、简历数字承诺 | 新增第 2 章、第 9 章测试策略；压测报告不预设数字 |
| 21 | 🟡 一般 | 缺少面向多 Agent 并行开发的接口契约与分工规范 | 新增第 11 章 |

---

## 11. 多 Agent 协作与交付规范

**角色**：统筹者（`Gemini 4 Carbon`，仅负责规划/监督/验收，**不直接写业务代码**；原由 Claude Sonnet 5.5 担任，因额度受限自 M3 起交接给 `Gemini 4 Carbon`）+ 子 Agent（实现/测试/评审）。可用子 Agent 模型：`Gemini 4 Carbon`、`Orchestrator (Carbon)`、`GPT-6.2 Sol`、`GPT-6.2 Astra`。

**工作流**：
1. 统筹者将里程碑拆成**边界清晰、可独立验收**的任务卡（目标 / 输入契约 / 输出文件 / 验收命令 / 禁止改动范围）。
2. 子 Agent 实现并**自行跑测试**，提交变更摘要与测试输出。
3. **交叉评审**：实现者与评审者使用不同模型；涉及并发/资金/Lua 的任务必须有独立的**对抗性测试**（专门试图打破不变式）。
4. 统筹者只基于**可复现的测试证据**验收，不接受“应该可以”。
5. 每个里程碑结束向负责人汇报并**等待确认后再进入下一里程碑**。

**并行与冲突控制**：模块按 [第 5 章目录](#5-项目目录结构设计) 划分文件所有权；跨模块只通过本文档第 6、7 章定义的**接口契约**（Lua 脚本入参/返回、Key 规范、表结构）交互；契约变更必须先改本文档。并行写代码的 Agent 使用独立 worktree/分支（需先 `git init`，⚠️ 决策 D6）。

**完成定义（DoD）**：代码 + 迁移（如需）+ 单元/集成测试通过 + `ruff`/`mypy` 通过 + 文档同步 + 里程碑验收标准逐条有证据。

---

## 12. 待决策事项

以下决策已由项目负责人于 2026-11-27 确认（✅ = 已拍板）：

| 编号 | 事项 | 决议 |
| :-- | :--- | :--- |
| D1 ✅ | Python 版本与依赖管理 | **修订（负责人要求优先用 Anaconda）**：在 `H:\Anaconda\envs\fluxgate` 创建 **Python 3.12** 环境，依赖由 `pyproject.toml` 声明、`pip install -e ".[dev]"` 安装；不再强依赖 `uv`，仓库不提交 `.venv`。原方案（`uv` + 项目内 `.venv`）作为备选 |
| D2 ✅ | Redis 部署形态 | **v1 单实例 Redis**，Lua 一次操作多个 Key。日后若迁移 Cluster，需逐一检查脚本与 Key 命名，确保同一次调用涉及的 Key 落在同一哈希槽（hash tag）；此项仅作设计讨论点 |
| D3 ✅ | 管理端鉴权 | **独立管理员 Token**：首次部署由环境变量初始化，数据库仅存其哈希；所有 `/admin/*` 统一经中间件鉴权，与租户 API Key 分开验证。后续需要多人管理/权限时，新增管理员登录与角色检查，将中间件切换为 JWT 验证，调用方完成切换后停用旧 Token |
| D4 ✅ | 开发/测试环境 | **Docker Compose**（本机已有 Docker 29 / Compose v5）起 MySQL + Redis |
| D5 ✅ | 僵尸预占回收策略 | **全额退款**（宁可少收不多收），并记录告警指标 |
| D6 ✅ | 版本管理与并行开发 | `git init`；子 Agent 并行写代码各用独立 worktree/分支，统筹者负责合并与验收；过程推送 GitHub（`H:\Git` 为本机 Git 目录；推送时如需登录/远程仓库地址再向负责人索取） |
| D7 ✅ | 项目命名 | 沿用 **FluxGate**（未提出异议） |
| D8 ✅ | 可选 M7（与 RAG-MCP 联调） | 纳入，作为最后一个里程碑 |
| D9 ✅ | 子 Agent 分工（负责人 GPT 与 Sonnet 额度均有限，由统筹者自主调度） | **修订（2026-11-29 负责人确认）**：因 Claude Sonnet 5.5 额度紧张，原交由 Sonnet 的统筹及并发/资金/Lua 高风险核心实现任务全面交接给 **`Gemini 4 Carbon`**；**GPT-6.2 Astra**：测试与对抗性验证（低/中推理强度，节省额度）；**Orchestrator (Carbon)**：跨模块只读评审（与实现模型分离）；**GPT-6.2 Sol**：仅在 Gemini 与 Orchestrator 无法解决的疑难/资金一致性终审时少量调用 |
| D10 ✅ | 推进节奏 | **每个里程碑结束向负责人汇报（含测试证据），确认后再进入下一个** |

---

## 13. 面试高频考点映射

1. **缓存与 MySQL 一致性（含本地二级缓存）**：Cache-Aside（先更库再删缓存）+ Pub/Sub 广播清 L1，并讲清 Pub/Sub 丢消息时 5s TTL 是兜底上界。
2. **高并发防超扣 / 流式未知用量如何计费**：微元整数 + Lua 原子预冻结 + shield 保护的幂等结算 + Stream 异步落库 + 唯一键幂等 + 僵尸预占对账；并能背出第 1.3 节不变式。
3. **为什么用 Lua 而非 WATCH/分布式锁**：热点账户下 WATCH 重试率高、分布式锁多 RTT；Lua 单次 RTT 原子完成；**并能说出其局限——Cluster 跨槽**。
4. **客户端中途断开会怎样**：生成器被 cancel → 关闭上游连接 → shield 保护的结算 → tiktoken 兜底（并承认其近似性）→ 释放并发租约。
5. **日志如何不拖垮主链路**：账务流与日志流分离；日志尽力而为、批写；查询侧联合索引 + 游标分页。
6. **（新增）Redis 宕机了账怎么办**：MySQL 为真相源、AOF everysec、对账修复 Redis、已知最多丢 ~1s 事件的权衡。
7. **（新增）长流式连接下并发名额如何不泄漏**：ZSET 租约 + 续租 + 过期自愈，对比 `INCR/DECR` 的泄漏问题。
