# FluxGate 系统架构全景设计文档 (Architecture Design)

> **定位**：基于 `Python 3.12` + `FastAPI` + `MySQL 8.0` + `Redis 7` 构建的**高并发大模型统一 API 网关与零透支流式计费调度系统**。
> **关联规格**：与 `DEV_SPEC.md`（v1.8，M1–M6 全里程碑落地实现）严格对齐，可直接作为生产架构评审与高并发后端深度技术复盘依据。

---

## 目录

1. [宏观三面分离架构全景](#1-宏观三面分离架构全景)
   - [1.1 核心工程痛点与架构设计目标](#11-核心工程痛点与架构设计目标)
   - [1.2 三面分离拓扑与数据流全景图](#12-三面分离拓扑与数据流全景图)
   - [1.3 各平面职责边界与故障隔离准则](#13-各平面职责边界与故障隔离准则)
2. [数据面请求全生命周期与异常回滚矩阵](#2-数据面请求全生命周期与异常回滚矩阵)
   - [2.1 九阶段流式代理与计费全链路时序](#21-九阶段流式代理与计费全链路时序)
   - [2.2 限流与计费所有权移交 (`handoff_to_settlement`) 状态机](#22-限流与计费所有权移交-handoff_to_settlement-状态机)
   - [2.3 全阶段异常、取消与断连回滚矩阵](#23-全阶段异常取消与断连回滚矩阵)
3. [核心并发与一致性设计深度拆解](#3-核心并发与一致性设计深度拆解)
   - [3.1 多级鉴权缓存与墓碑时间戳防旧值回填](#31-多级鉴权缓存与墓碑时间戳防旧值回填)
   - [3.2 多维原子限流与自愈并发租约](#32-多维原子限流与自愈并发租约)
   - [3.3 零透支流式计费闭环与会计恒等式证明](#33-零透支流式计费闭环与会计恒等式证明)
   - [3.4 高可用加权优先级路由与分布式三态熔断](#34-高可用加权优先级路由与分布式三态熔断)
   - [3.5 账务流与日志流双轨隔离及跨进程低基数 `/metrics`](#35-账务流与日志流双轨隔离及跨进程低基数-metrics)
4. [M6 存储索引设计与单节点向分布式演进方案](#4-m6-存储索引设计与单节点向分布式演进方案)
   - [4.1 MySQL 8.0 核心 7 张表与索引矩阵](#41-mysql-80-核心-7-张表与索引矩阵)
   - [4.2 `0003_m6_query_indexes` 慢 SQL `EXPLAIN` 诊断与调优原理](#42-0003_m6_query_indexes-慢-sql-explain-诊断与调优原理)
   - [4.3 单节点 Redis Lua 权衡与向 Redis Cluster 演进蓝图](#43-单节点-redis-lua-权衡与向-redis-cluster-演进蓝图)
   - [4.4 关键设计权衡与深度复盘速查表](#44-关键设计权衡与深度复盘速查表)

---

## 1. 宏观三面分离架构全景

### 1.1 核心工程痛点与架构设计目标

企业在多业务线共享接入 OpenAI、DeepSeek、通义千问等多家大模型供应商时，网关层同时面临四类严苛的高并发系统挑战：

1. **SSE 流式未知用量下的“秒杀防超扣”**：请求发起时无法预知模型最终生成的 Completion Token 数量，且单条 SSE 长连接可持续数十秒。若沿用“先查余额 → 流式生成 → 结束后扣费”，同一租户突发 50 并发即可轻易击穿账户余额造成资损。
2. **多维异构资源治理**：单次 32K Prompt 请求的算力与资金消耗等同于数百次短对话，单一 QPS/RPM 限流完全失效，必须在一个原子决策点同时约束 **API Key 级 RPM（请求频率）**、**API Key 级 TPM（每分钟 Token 吞吐）** 与 **租户级并发活跃流数**。
3. **脆弱上游的无感容错边界**：第三方 LLM 接口频繁出现首包超时、`429` 限流与 `5xx` 抖动，而 SSE 一旦向客户端发出 `200 text/event-stream` 响应头便无法撤回状态码——网关必须精确卡住“首包到达前”窗口完成跨渠道重试与分布式熔断。
4. **高频鉴权与审计写放大隔离**：每次调用均涉及密钥鉴权、额度变动与 15 列调用指标（TTFT、总耗时、Token 来源、降级次数等）采集；若在数据面同步直写 MySQL，数据库连接池将在高并发下瞬间耗尽。

FluxGate 通过 **“数据面纯内存/Lua 热路径 + 控制面强一致管控 + 异步后台面双轨削峰与定时对账”** 的三面分离架构解决上述矛盾。

### 1.2 三面分离拓扑与数据流全景图

```mermaid
flowchart TB
    subgraph Clients["下游调用与运维接入层"]
        SDK["业务客户端 / OpenAI SDK / Agent"]
        AdminCLI["管理员管控端 / seed_demo"]
        Prom["Prometheus 监控抓取"]
    end

    subgraph GatewayProc["FluxGate 网关进程 (FastAPI ASGI, 无状态可水平扩展)"]
        subgraph DataPlane["数据面 (/v1/chat/completions, /v1/models)"]
            DP1["1. 多级缓存鉴权 (L1 TTLCache + L2 Redis)"]
            DP2["2. 分块读 Body + PricingCache + Token 估算"]
            DP3["3. 三维原子限流 (rate_limit.lua)"]
            DP4["4. 候选渠道加载 + 定价强校验 + 密钥预检"]
            DP5["5. 单次额度预冻结 (quota_prefreeze.lua)"]
            DP6["6. 首包前故障转移 + 三态熔断 (cb_acquire/record.lua)"]
            DP7["7. SSE 零缓冲透传 + 伴随双续租 (30s 周期)"]
            DP8["8. Shield 幂等结算与双流投递 (quota_settle.lua)"]
        end

        subgraph ControlPlane["控制面 (/admin/*, 独立 Admin Token 常量时间鉴权)"]
            CP1["租户开户 / 乐观锁更新 / 幂等充值"]
            CP2["API Key 签发 / 限额调整 / 墓碑吊销"]
            CP3["上游渠道 Fernet 加密 / 模型映射 / 定价配置"]
            CP4["游标分页账单与日志 / 按天按模型聚合报表"]
        end

        subgraph OpsPlane["运维探针面 (公开无状态探针)"]
            OPS["/healthz · /readyz · /metrics (1s 预算抓取桥接)"]
        end
    end

    subgraph StorageLayer["状态与持久化存储层"]
        Redis[("Redis 7 (AOF everysec)\n热余额 / 限流桶 / 熔断器 / Stream / PubSub")]
        MySQL[("MySQL 8.0 (InnoDB utf8mb4)\n7 张核心表 (二进制标识符排序规则)")]
    end

    subgraph WorkerProc["独立异步后台进程 (python -m fluxgate.workers)"]
        BC["BillingConsumer\n(fluxgate_billing 消费组 + XAUTOCLAIM + 精确 XTRIM MINID)"]
        LBW["LogBatchWriter\n(独立连接池 + 200条/1s 多值 Bulk Insert + 毒丸隔离)"]
        REC["Reconciler\n(全局锁单实例: 阶段1 僵尸预占回收 + 阶段2 指纹乐观 CAS 对账)"]
    end

    subgraph Upstreams["多供应商上游模型集群"]
        U1["主优先级渠道组 (OpenAI / DeepSeek / 通义千问)"]
        U2["备优先级渠道组 / Mock LLM 压测沙箱"]
    end

    SDK --> DP1 --> DP2 --> DP3 --> DP4 --> DP5 --> DP6 --> DP7 --> DP8
    AdminCLI --> ControlPlane
    Prom --> OPS

    DP1 <-->|"L2 读写 + 墓碑防回填"| Redis
    DP1 -.->|"Singleflight + 锁回源"| MySQL
    DP3 <-->|"EVALSHA"| Redis
    DP4 -.->|"短会话读候选后立即归还"| MySQL
    DP5 <-->|"预冻结 / 冷启动懒加载"| Redis
    DP6 <-->|"熔断准入与状态记录"| Redis
    DP7 <-->|"首包前可切换 / 首包后锁定"| U1
    DP7 <-->|"故障降级接管"| U2
    DP8 -->|"DEL reservation 门控 + XADD 双流"| Redis

    ControlPlane <-->|"ACID 事务 + 唯一键幂等"| MySQL
    CP1 -->|"incrby_if_exists.lua (水位防重)"| Redis
    CP2 -->|"auth_invalidate.lua (墓碑 + Pub/Sub)"| Redis

    Redis ==>|"stream:billing_ledger"| BC
    BC ==>|"排他锁同序扣款 + 唯一键幂等"| MySQL
    Redis ==>|"stream:request_logs"| LBW
    LBW ==>|"单条多值 INSERT 削峰"| MySQL

    REC <-->|"扫描超期预占 / 乐观 CAS 修余额"| Redis
    REC <-->|"REPEATABLE READ 快照读真相源"| MySQL
    REC -->|"HINCRBY / HSET metrics:reconciler"| Redis
    OPS -.->|"读取 Stream 积压与对账 Hash"| Redis
```

### 1.3 各平面职责边界与故障隔离准则

| 架构平面 | 入口与进程形态 | 核心职责边界 | MySQL / Redis 依赖与降级策略 |
| :--- | :--- | :--- | :--- |
| **数据面** (`api/v1` + `core/*`) | `uvicorn fluxgate.main:app`（支持多实例无状态水平扩展） | 高频对话代理、多级缓存鉴权、三维限流、预冻结与多退少补结算、加权优先级路由、分布式熔断、首包前故障转移、SSRF 防护 | **计费强一致 Fail-Closed**（Redis/懒加载不可用返 `503`，严禁免费漏扣）；**限流可配 Fail-Open**（默认放行返回 `Lease.noop`）；**鉴权与熔断优雅降级**（1s 短退避门闩避免级联阻塞） |
| **控制面** (`api/admin`) | 同网关进程挂载独立子路由（`AdminAPIRoute` 双重防绕过鉴权） | 租户生命周期与幂等充值、API Key 签发与吊销、渠道 Fernet 密文管理、模型定价、游标分页流水与多维报表查询 | 直连 MySQL 执行 ACID 事务；写库提交**成功后**才 best-effort 触发 Redis 余额同步或缓存墓碑失效（Redis 瞬断仅打 `WARNING`，由 L1 TTL 与 `Reconciler` 兜底） |
| **异步后台面** (`fluxgate.workers`) | 独立守护进程 `python -m fluxgate.workers`，三协程协同 + 信号优雅排空 | `BillingConsumer` 账单可靠落库与死信路由；`LogBatchWriter` 请求日志攒批削峰；`Reconciler` 僵尸预占回收与资金不变式对账修复 | 为 `BillingConsumer` 与 `LogBatchWriter` 分别配置独立的 `BlockingConnectionPool`（`socket_timeout >= block_ms + 5s`），互不抢占常规命令连接池 |

---

## 2. 数据面请求全生命周期与异常回滚矩阵

### 2.1 九阶段流式代理与计费全链路时序

数据面 `POST /v1/chat/completions`（见 `src/fluxgate/api/v1/chat.py`）严格编排 9 个有序阶段，确保**先低成本拦截、后重资源申请；单次预冻结共享凭证；流式期间零数据库连接占用、零大请求体驻留**：

```mermaid
sequenceDiagram
    autonumber
    actor C as 客户端
    participant GW as FluxGate 数据面
    participant R as Redis 7 (Lua)
    participant DB as MySQL 8.0
    participant UP as 上游渠道 (主/备)
    participant W as 后台 Workers

    C->>GW: POST /v1/chat/completions (Bearer fg-xxx, stream=true)
    Note over GW,DB: 阶段 1~2：鉴权 + 分块读 Body + 定价缓存 + Token 估算
    GW->>GW: KeyAuthenticator 查 L1(5s) -> L2 Redis -> Singleflight 回源
    GW->>GW: request.stream() 分块读入校验 (不写 request._body 缓存)
    GW->>GW: PricingCache(L1 5s) + estimate_prompt_tokens (大文本卸载线程池)

    Note over GW,R: 阶段 3：三维原子限流 (生成服务端 internal_request_id = uuid4)
    GW->>R: EVALSHA rate_limit.lua (RPM ZSET + TPM Hash + 并发 ZSET 租约)
    R-->>GW: {code=0, Lease} (超限则直接返 429 + Retry-After)

    Note over GW,DB: 阶段 4：候选选路 + 定价强校验 + 渠道密钥解密预检
    GW->>DB: load_candidates(logical_model) 单次 JOIN 查询后立即归还连接
    GW->>GW: 无候选返 404；无定价返 503 pricing_not_configured
    GW->>GW: prepare_failover_plan 解密可用渠道 (剔除单渠道坏密文)，立即 del payload

    Note over GW,R: 阶段 5~6：单次原子预冻结 + 所有权同步移交
    GW->>R: EVALSHA quota_prefreeze.lua (若返 -1 则带锁懒加载 MySQL 快照重试)
    R-->>GW: {1, remaining_balance} + 创建 quota:reservation:{req_id}
    GW->>GW: 同步调用 lease.handoff_to_settlement() 移交并发槽与 TPM 释放权

    Note over GW,UP: 阶段 7：首包前连接与跨渠道故障转移 (尚未向客户端发响应头)
    GW->>R: EVALSHA cb_acquire.lua (主渠道熔断准入)
    GW->>UP: 发起流式请求 (渠道 A)
    alt 首包到达前 429 / 5xx / 401 / 超时 / 连接或协议错误
        GW->>R: EVALSHA cb_record.lua (记录失败，达阈值切 OPEN)
        GW->>R: EVALSHA cb_acquire.lua (切换备渠道 B，不二次 prefreeze!)
        GW->>UP: 重试流式请求 (渠道 B，fallback_count += 1)
    end
    UP-->>GW: 收到首个合法 SSE 数据块 (记录 TTFT)
    GW->>GW: release_resources() 清空 payload 与渠道明文密钥引用
    GW->>R: EVALSHA cb_record.lua (记录 success)
    GW-->>C: 发送 200 OK + text/event-stream 响应头

    Note over GW,UP: 阶段 8：SSE 逐块透传 + 伴随双续租协程 (每 30s)
    par 流式透传与用量抽取
        loop 直至 [DONE] / 客户端断连 / 上游中途断流
            UP-->>GW: SSE data chunk
            GW-->>C: 原样字节转发 + 副本解析 usage / 累计输出文本
        end
    and 伴随双续租 (companion_loop)
        GW->>R: rate_limit_renew.lua + quota_renew.lua (刷新 ZSET 过期分数)
    end

    Note over GW,W: 阶段 9：asyncio.shield 保护的幂等净额结算
    GW->>GW: compute_settlement_amounts (upstream 精确用量 / estimated 兜底 / 0 费)
    GW->>R: EVALSHA quota_settle.lua (DEL reservation 唯一门控: 退差价+释槽+补TPM+XADD双流)
    R-->>W: XREADGROUP 投递账单流与日志流
    W->>DB: BillingConsumer 排他锁扣款写流水；LogBatchWriter 多值批写审计日志
```

### 2.2 限流与计费所有权移交 (`handoff_to_settlement`) 状态机

M3 限流模块（`Lease`）与 M4 计费模块（`Reservation`）都需要管理“租户并发槽释放”与“多余预估 TPM 回补”。若边界不清，极易在异常分支出现**双重回补 TPM（把令牌桶刷爆）**或**漏释放并发槽（连接槽位卡死 120s）**。

为此，`Lease` 将内部生命周期拆分为两个**正交布尔状态位**（见 `src/fluxgate/core/ratelimit/limiter.py`）：
- `_stopped`：仅控制后台续租循环 `lease.renew_loop()` 是否退出；
- `_release_claimed`：唯一控制“谁有权向 Redis 发送并发槽删除与 TPM 回补指令”。

```mermaid
stateDiagram-v2
    [*] --> Acquired: Limiter.acquire() 成功\n(_stopped=False, _release_claimed=False)

    Acquired --> ReleasedByLimiter: prefreeze 前异常 (404 / 503 / 402)\n调用 lease.release(est_tokens)\n(_stopped=True, _release_claimed=True)\n执行 rate_limit_release.lua 全额回补

    Acquired --> HandedOff: prefreeze 成功瞬间同步调用\nlease.handoff_to_settlement()\n(_stopped=False, _release_claimed=True)\n续租继续运行，释放权移交结算层

    HandedOff --> SettledByLua: 正常结束 / 断连 / 首包前失败 / 中断\nlease.release(0) 仅置 _stopped=True 停续租\n由 quota_settle.lua 或 quota_reclaim.lua\n以 DEL reservation == 1 为唯一门控执行释放与回补

    ReleasedByLimiter --> [*]
    SettledByLua --> [*]
```

### 2.3 全阶段异常、取消与断连回滚矩阵

| 故障/取消发生时机 | 客户端可见行为 | 并发租约释放与 TPM 回补执行方 | 预冻结资金 (`max_freeze`) 处置 | 账单流 / 日志流行为 |
| :--- | :--- | :--- | :--- | :--- |
| **1. `Limiter.acquire` `EVALSHA` 在途客户端断连取消** | 连接关闭（无响应） | `Limiter._on_cancelled_acquire_done` 回调待后台脚本返回 `CODE_OK` 后自动调用 `lease.release(est_tokens)` | 尚未进入 `prefreeze`，零资金变动 | 不写入任何 Stream |
| **2. `acquire` 后、`prefreeze` 前失败**（无渠道 `404`、无定价 `503`、密钥全坏 `503`、余额不足 `402`） | 标准 OpenAI JSON 错误体（`404`/`503`/`402`） | `chat.py` 外层 `except BaseException` 执行 `lease.release(est_tokens)`（`rate_limit_release.lua` 删并发槽 + 全退预估 TPM） | 未扣减（或 `402` 原子拒绝零副作用） | 不写入任何 Stream |
| **3. `prefreeze` `EVALSHA` 在途客户端断连取消** | 连接关闭 | `QuotaManager._on_cancelled_prefreeze_done` 原子竞争 `lease.handoff_to_settlement()`：抢到则由结算脚本回补 TPM，未抢到（外层已 `release`）则强制传 `tpm_refund=0` 防双补 | 若底层 Lua 实际返回 `1`，后台立即执行 `actual_cost=0` 结算全额退回 `max_freeze` | 账单流**不写入**（`actual_cost=0`）；日志流记 `499 client_disconnected` |
| **4. 首包到达前所有上游尝试均失败 / 全熔断拦截** | 返回最后一次清洗后的错误（`429`/`502`/`504`）或全熔断 `503 Retry-After` | `quota_settle.lua` 原子移除 `conc:tenant:{tid}` 并全额回补 `est_tokens`（若 `lease.is_noop` 则 `tpm_refund=0`） | `ttft_ms is None and status != 200` 判定 `actual_cost=0`，全额退还 `max_freeze` | 账单流**不写入**；日志流记 `usage_source="none"`, `cost_micros=0` |
| **5. 首包发出后客户端主动断连 / 二次取消 / 上游中途断流** | 流安全终止（客户端断连或收到脱敏终止事件，**绝不重试**） | `ProxyResponse` 在 `asyncio.shield` 保护的收尾任务中调用 `quota_settle.lua`，释放并发槽并按 `est_tokens - actual_tokens` 差额回补 TPM | 有官方 `usage` 按 `upstream` 计费；缺失则按已透传文本 `tiktoken` 兜底估算（`min(raw_cost, max_freeze)` 封顶），退还剩余差价 | `actual_cost > 0` 时原子 `XADD` 账单流；始终 `XADD` 日志流 |
| **6. 网关进程遭遇 `SIGKILL` / 宿主机断电强杀** | TCP 连接中断 | 并发槽 `conc:tenant:{tid}` 在 ≤`120s` TTL 到期被惰性清理，或由 `Reconciler` 回收时提前 `ZREM` 并按桶 `cap` 回补 TPM | `Reconciler` 每 `60s` 扫描 `quota:inflight_zset` 超期项，`quota_reclaim.lua` 执行 **决策 D5 全额退款** | 无消费账单产生（宁可少收绝不多扣） |

---

## 3. 核心并发与一致性设计深度拆解

### 3.1 多级鉴权缓存与墓碑时间戳防旧值回填

`KeyAuthenticator` 与 `AuthCache`（`src/fluxgate/core/auth/auth_cache.py`）将 API Key 与租户的认证开销压降至进程内微秒级，同时严格解决分布式二级缓存的经典一致性竞态。

1. **缓存“事实”而非“结论”**：
   缓存分别存储不可变/低频变更的 `KeyFact(key_id, tenant_id, rpm_limit, tpm_limit, expires_at, is_active)` 与 `TenantFact(status, concurrency_limit)`，**绝不缓存“是否未过期”的布尔结论**。每次请求命中缓存后均以当前实时 UTC 时间比对 `expires_at`，消除过期瞬间的时间窗口误差。
2. **四层读保护漏斗**：
   - **L1 进程内缓存**：`cachetools.TTLCache`（`TTL = 5s`, `maxsize = 10,000`），单事件循环同步无锁读取；
   - **进程内 `Singleflight`**：同一进程对同一 `key_hash` 的并发回源合并为单个独立 `Task` 并经 `asyncio.shield` 等待（单个调用者取消不会打断共享回源，回源自身异常取消时存活等待者自动重开新一轮）；
   - **L2 Redis 缓存**：`auth:apikey:{key_hash}` / `auth:tenant:{tenant_id}`，正样本 TTL 采用 `1800s + random(0, 300s)` 防集体过期雪崩；不存在的 Key 写入哨兵 `"__NULL__"`（TTL `60s`）防恶意随机 Key 穿透；
   - **跨进程防击穿互斥锁**：L2 未命中时争抢 `auth:lock:{id}`（`SET NX PX 5000`，释放走 `safe_unlock.lua` 比对随机 `owner`）；未抢到锁者每 `20ms` 轮询 L2，至多等待 `1.0s`，超时仍未命中则退回直查 MySQL（绝不死等持锁崩溃者）。
3. **墓碑时间戳防御“旧值回填竞态”（`auth_invalidate.lua` + `auth_cache_fill.lua`）**：
   单纯的“先更新 MySQL 再 `DEL` Redis”在并发慢回源下存在致命漏洞：协程 A 在吊销前读到 MySQL 旧行 `is_active=True` 后发生协程调度挂起 → 管理员提交吊销并 `DEL` Redis → 协程 A 恢复执行将旧值重新 `SET` 回 L2，导致已吊销密钥在长达 30 分钟的 L2 TTL 内复活！

```mermaid
sequenceDiagram
    autonumber
    participant GW1 as 网关实例 1 (慢回源协程)
    participant Admin as 网关管理端 (/admin/api-keys/revoke)
    participant R as Redis 7 (统一时钟 TIME)
    participant DB as MySQL 8.0

    GW1->>R: 1. 读 MySQL 前先取 Redis TIME -> t0 = 1000ms
    GW1->>DB: 2. SELECT 读到旧快照行 (is_active = true)
    Note over GW1: 网络抖动 / GC 暂停，尚未回填缓存

    Admin->>DB: 3. UPDATE api_keys SET is_active = false COMMIT
    Admin->>R: 4. EVALSHA auth_invalidate.lua
    Note over R: 原子执行三步 (取当前 Redis TIME = 1050ms)：\n① DEL auth:apikey:{h}\n② SET auth:inval:{h} "1050" EX 60 (墓碑)\n③ PUBLISH channel:cache_invalidate

    GW1->>R: 5. EVALSHA auth_cache_fill.lua (携带 t0 = 1000ms)
    Note over R: 校验墓碑 tomb_ms(1050) >= t0(1000)！\n判定回源读取早于失效事件 -> 拒绝写入返回 0
    R-->>GW1: 返回 0 (被墓碑拦截)
    GW1->>GW1: 放弃写入 L1 (配合本进程 _inval_seq 序号双重拦截)
```

4. **Pub/Sub 断线自愈与 5s 一致性兜底上界**：
   - 每个网关进程运行 `InvalidationListener` 订阅 `channel:cache_invalidate`，收到消息毫秒级精准弹出对应 L1 条目并递增本进程 `_inval_seq`；
   - 由于 Redis Pub/Sub 是 `at-most-once`，一旦订阅连接闪断，重连期间的失效广播必然丢失。监听器采用指数退避重连（上限 5s），**每次重连订阅成功后立即调用 `auth_cache.clear_l1()` 清空全量 L1 并推进 `_clear_seq`**；
   - 即便极端网络分区导致 Pub/Sub 消息 100% 丢失，由于旧值已被墓碑阻断在 L2 之外，各实例 L1 最坏在 **`auth_l1_ttl_seconds = 5s`** 内自然过期失效——实现严格可证明、可测试的“吊销最坏 5 秒全集群生效”承诺。

---

### 3.2 多维原子限流与自愈并发租约

`rate_limit.lua`（`src/fluxgate/storage/redis/lua/rate_limit.lua`）在单次 `EVALSHA`（1 RTT）内对三个异构数据结构执行**先全量只读/惰性清理判定、全部通过后再统一写入**的全有或全无（All-or-Nothing）操作，所有时间戳统一取自 `redis.call('TIME')`：

| 限流维度 | 归属粒度 | Redis 数据结构 | 核心算法与边界处理细节 |
| :--- | :--- | :--- | :--- |
| **RPM** | `api_key_id` | `ZSET` `rl:rpm:{key_id}` | `score = now_ms`, `member = internal_request_id`。先 `ZREMRANGEBYSCORE -inf (now - 60000)` 淘汰滑窗外请求再判 `ZCARD >= rpm_limit`；拒绝时取窗口最老成员精确算出毫秒级 `Retry-After`，消除固定窗口在整分交界处的 `2x` 突发毛刺 |
| **TPM** | `api_key_id` | `Hash` `rl:tpm:{key_id}` (`tokens`, `ts`, `cap`) | 连续令牌桶：每次按 `elapsed * capacity / 60000` 线性回血并按最新 `tpm_limit` 封顶（同步写入字段 `cap`）。入口按 `est_tokens = prompt_est + effective_max_tokens` 预扣；若 `est_tokens > tpm_limit` 直接返回 `code=4`（`429 request_too_large`，无 `Retry-After`，提示客户端缩减输入而非盲目重试）；结算/回收时读取桶内最新 `cap` 封顶回补多余预估 Token（防管理端中途下调 `tpm_limit` 后被在途旧请求回补超限） |
| **并发活跃流** | `tenant_id` | `ZSET` `conc:tenant:{tid}` | `member = internal_request_id`, `score = now_ms + 120,000`。入口先 `ZREMRANGEBYSCORE -inf now_ms` 自动清理崩溃遗留超期槽位再判 `ZCARD`；流式期间由网关每 `30s` 调 `rate_limit_renew.lua`（`ZADD XX` **仅刷新仍存在的成员，绝不复活已结算成员**） |

> [!TIP]
> **为什么并发流控制必须用 `ZSET` 租约而非 `INCR / DECR` 计数器？**
> 在长连接 SSE 场景下，一旦某个网关容器因 OOM、`SIGKILL` 或宿主机掉电在流传输中途暴毙，内存态丢失将导致对应的 `DECR` 永远无法执行，租户并发配额发生**永久性泄漏**（直至人工介入删 Key）。采用 `ZSET (score=过期时间戳)` + 伴随续租后，正常超长对话只要存活就会每 30s 续期不断流，而崩溃实例遗留的成员停止续期，最迟在 `120s` 后被后续请求的 `ZREMRANGEBYSCORE` 自动摘除，实现零人工干预的故障自愈。

此外，`Limiter` 与 `CircuitBreaker`、`AuthCache` 均内置了**进程内 `1.0s` 短退避窗口（`_redis_down_until`）与半开单协程探测门闩（`_probing`）**：当 Redis 故障时，退避期内的并发协程零等待直接走降级策略（如 `Lease.noop`），到期仅放行 **1 个协程**探测 Redis，彻底防止千级并发同时阻塞在失效连接池超时上引发雪崩。

---

### 3.3 零透支流式计费闭环与会计恒等式证明

#### 1. 纯整数微元与无精度损失向上取整

系统全面禁用浮点数表示金额，所有库表字段、Redis 值与 Stream 载荷均采用 64 位有符号整数 **微元（Micros，`1 元 = 1,000,000 微元`）**，模型单价定义为“每百万 Token 微元数（`*_micros_per_1m`）”。计费纯函数（`src/fluxgate/core/billing/pricing.py`）使用整数算术严格向上取整：

$$\text{cost\_micros} = \left\lfloor \frac{\text{prompt\_tokens} \times P_{\text{in}} + \text{completion\_tokens} \times P_{\text{out}} + 999{,}999}{1{,}000{,}000} \right\rfloor$$

- 当且仅当分子为 `0` 时结果为 `0`；任何非零微量调用至少扣费 `1` 微元，杜绝高频超短请求“白嫖”取整漏洞。
- 结算阶段严格执行防御性封顶 `actual_cost = min(raw_cost, max_freeze)`（在 Python 层 `compute_settlement_amounts` 与 Lua 层 `quota_settle.lua` 双重校验），从数学上保证退差额 `refund_micros = max_freeze - actual_cost >= 0` 恒成立，**任何单笔结算都绝不可能把 Redis 热余额扣成负数**。

#### 2. `DEL quota:reservation:{req_id} == 1` 唯一幂等门控

在分布式环境下，同一笔预冻结凭证 `quota:reservation:{req_id}` 可能面临多路并发终结竞争（例如：网关流结束发起 `quota_settle.lua` 的同一毫秒，后台 `Reconciler` 恰好因网络停顿观测到其超期并发起 `quota_reclaim.lua`；或客户端二次取消触发重试）。

系统在 `quota_settle.lua` 与 `quota_reclaim.lua` 中确立了铁律（DEV_SPEC 强约束 8）：**读取 Hash 快照后立即执行 `DEL quota:reservation:{req_id}`，仅当返回值严格等于 `1` 时才允许继续执行后续全部副作用（`INCRBY` 退还余额、`ZREM` 并发槽、回补 TPM、`XADD` 账单与日志 Stream）；若返回 `0` 则立即返回 `{0, 0}` 零副作用退出**。由于 Redis 单线程串行执行 Lua 脚本，全局有且仅有唯一胜出者能消费该凭证。

#### 3. 同租户排他锁提交序与充值水位防双倍加款

1. **MySQL 账务落库与充值同序加锁（消除死锁 + 唯一键回滚幂等）**：
   `BillingSinkRepository.apply_consume`（消费扣款）与 `LedgerRepository.recharge`（管理端充值）严格遵守完全相同的事务步骤：
   - **Step 1（无锁快筛）**：`SELECT id FROM quota_ledgers WHERE request_id = :req_id`，若已存在则立即 `ROLLBACK` 释放快照并 `XACK`，零行锁开销处理重复投递；
   - **Step 2（主键排他行锁）**：`UPDATE tenants SET balance_micros = balance_micros ± :amt WHERE id = :tid`（同租户并发充值与消费在此串行化，因加锁顺序均为 `tenants -> quota_ledgers`，**绝无循环等待死锁**）；
   - **Step 3（读最新余额）**：同一事务内 `SELECT balance_micros FROM tenants WHERE id = :tid` 作为准确的 `balance_after_micros`；
   - **Step 4（唯一键兜底防重）**：`INSERT INTO quota_ledgers (...)`。若极端并发下撞击 `uk_request_id`（MySQL Error `1062`），捕获 `IntegrityError` 后**完整 `ROLLBACK` 整个事务**（连同 Step 2 的余额扣减/增加一并撤销！），确保 `At-Least-Once` 的 Stream 投递转化为 **100% `Exactly-Once`** 的账户资金变动。
2. **冷启动懒加载与并发充值乱序去重（`quota_init_balance.lua` + `incrby_if_exists.lua`）**：
   - 当 `quota:balance:{tid}` 缺失时，`QuotaManager` 持锁在**单个 MySQL `REPEATABLE READ` 只读事务**中同时读取 `(tenants.balance_micros, max_recharge_id, persisted_request_ids)`，计算 `init_balance = max(0, mysql_balance - unpersisted_stream_sum - inflight_sum)`，由 `quota_init_balance.lua` 在余额键仍不存在时原子写入 `quota:balance:{tid}` 与水位 `quota:recharge_watermark:{tid} = max_recharge_id`。
   - 管理端充值事务提交后调用 `incrby_if_exists.lua`（传入本次充值的自增主键 `ledger_id`）：
     - 若 `quota:balance:{tid}` 不存在：返回 `false` 跳过（留给后续懒加载直接从含该笔充值的 MySQL 快照加载）；
     - 若 `ledger_id <= watermark`：说明该笔充值**已被包含在懒加载或对账读取的 MySQL 快照中**，直接返回当前余额跳过，**彻底根除“MySQL 提交在快照前、Redis `INCRBY` 在懒加载后”导致的双倍加款漏洞**；
     - 若 `ledger_id > watermark`：通过独立幂等键 `SET quota:recharge_applied:{ledger_id} '1' NX EX 600` 判重后再 `INCRBY`，**无需在充值时前推 `watermark`**——这样即使并发充值 `ledger_id=102` 比 `ledger_id=101` 先到达 Redis，`101` 随后到达时因 `101 > watermark(100)` 且 `applied:101` 未设置，依然能正确入账，完美支持并发乱序到达！

#### 4. 第 1.3 节核心会计恒等式证明与四元组指纹乐观 CAS 对账

系统任意时刻（除单条 Lua 脚本执行微秒间隙外）对任意租户 $T$ 满足核心资金不变式：

$$\underbrace{\text{MySQL.balance}_T}_{\text{持久化真相源}} - \underbrace{\sum_{e \in \text{Stream}_T \setminus \text{Persisted}_T} \text{amount}(e)}_{\text{已结算未落库消费 } U_T} = \underbrace{\text{Redis.balance}_T}_{\text{实时可用热额度}} + \underbrace{\sum_{r \in \text{Inflight}_T} \text{max\_freeze}(r)}_{\text{在途预冻结总额 } I_T}$$

**不变式保持性归纳验证**：
1. **初始开户**：$\text{MySQL}=0,\ U_T=0,\ \text{Redis}=0,\ I_T=0 \implies 0 - 0 = 0 + 0$。
2. **预冻结 (`quota_prefreeze.lua`)**：原子执行 $\text{Redis} \leftarrow \text{Redis} - F$ 且 $I_T \leftarrow I_T + F$，等式右侧和不变，左侧不变。
3. **正常/断连结算 (`quota_settle.lua`)**：设实际消费 $C \in [0, F]$。脚本原子删除凭证使 $I_T \leftarrow I_T - F$，退差价使 $\text{Redis} \leftarrow \text{Redis} + (F - C)$（右侧净变化 $-C$）；同时若 $C > 0$ 原子 `XADD` 账单流使未落库集 $U_T \leftarrow U_T + C$（左侧净变化 $-C$），两侧严格同步减少 $C$！
4. **异步落库 (`BillingConsumer`)**：MySQL 单事务提交使 $\text{MySQL} \leftarrow \text{MySQL} - C$ 且该 `request_id` 进入 $\text{Persisted}_T$ 使 $U_T \leftarrow U_T - C$，左侧 $( \text{MySQL} - C ) - ( U_T - C ) = \text{MySQL} - U_T$ 恒定不变！
5. **僵尸预占回收 (`quota_reclaim.lua`)**：原子执行 $I_T \leftarrow I_T - F$ 且 $\text{Redis} \leftarrow \text{Redis} + F$（不写账单流），右侧净变化为 $0$，左侧不变。
6. **幂等充值 (`recharge` + `incrby_if_exists.lua`)**：MySQL 提交 $\text{MySQL} \leftarrow \text{MySQL} + A$，随后 Redis $\text{Redis} \leftarrow \text{Redis} + A$，两侧同步增加 $A$。

当极端故障（如 Redis AOF `everysec` 掉电丢失最近 1s 数据，或充值后 Redis 瞬断漏 `INCRBY`）打破等式时，`Reconciler` 阶段 2 采用**无锁乐观 CAS（`quota_repair_balance.lua`）**在不阻塞任何在线请求的前提下完成精确自愈：
- 在 $T_a$ 时刻采集租户 Redis 四元组状态指纹：`Fp = (has_balance & raw_balance, last_stream_id, inflight_sum, inflight_count)`；
- 在 $T_b$ 时刻开启单个 MySQL `REPEATABLE READ` 只读事务读取 `(mysql_balance, max_recharge_id, persisted_request_ids)`，算出期望热余额 $\text{expected} = \max(0, \text{mysql\_balance} - U_T - I_T)$；
- 在 $T_c$ 时刻调用 `quota_repair_balance.lua`：**仅当 Redis 当前实时指纹与 $T_a$ 采集的 `Fp` 逐项完全相等**（证明 $[T_a, T_c]$ 期间该租户无任何并发预冻结、结算 `XADD` 或充值变更穿插）时，才原子覆盖 `quota:balance:{tid} = expected` 并单调推进 `quota:recharge_watermark:{tid}`；若指纹已变则立即放弃本轮覆盖并重试（最多 3 次），**绝不发生“旧快照覆盖新扣款”的并发回退事故**。

---

### 3.4 高可用加权优先级路由与分布式三态熔断

1. **优先级分组与组内无放回加权随机（`load_balancer.py`）**：
   候选渠道先按 `priority ASC`（数值越小优先级越高）严格分层；同一优先级组内按 `max(weight, 0)` 执行无放回加权随机抽样（组内权重全为 0 时优雅退化为等权随机），主优先级组全部不可用或熔断后才自动下探备优先级组。
2. **分布式三态熔断状态机（`cb_acquire.lua` + `cb_record.lua`）**：

```mermaid
stateDiagram-v2
    [*] --> CLOSED: 初始态 (epoch = 0)

    CLOSED --> CLOSED: 请求成功 / 客户端 4xx (忽略)\n或跨周期旧 epoch 慢失败 (丢弃)
    CLOSED --> OPEN: 窗口 cb_window_seconds(60s) 内\n可重试失败 ZCARD >= threshold(5)\n原子执行 epoch += 1, 设 open_until_ms

    OPEN --> OPEN: now_ms < open_until_ms\ncb_acquire 立即拒绝并返回 retry_after_ms

    OPEN --> HALF_OPEN: now_ms >= open_until_ms\ncb_acquire 原子切换并授予唯一探测锁\n(probe_id = attempt_id, probe_expires_at_ms)

    HALF_OPEN --> HALF_OPEN: 其他并发请求见 probe 未过期 -> 快速跳过\n或探测遇客户端 4xx / 断连 / PoolTimeout -> abort_probe 释放锁\n或探测进程崩溃超时 -> 下一请求自动接管新 probe_id

    HALF_OPEN --> CLOSED: 唯一探测请求首包成功 (cb_record success)\nepoch += 1, DEL cb:failures, 清空 probe_id

    HALF_OPEN --> OPEN: 唯一探测请求发生上游故障 (cb_record failure)\nepoch += 1, 重置冷却期 open_until_ms
```

3. **三大防坑机制**：
   - **`probe_expires_at_ms` 探测租约自愈**：`HALF_OPEN` 仅放行 1 个探测请求；若持有 `probe_id` 的网关进程在探测途中崩溃，租约在 `max(channel_timeout_ms + 5000, open_cooldown_ms)` 后自动过期，后续请求无缝接管探测权，杜绝永久卡死在 `HALF_OPEN`。
   - **`abort_probe` 非渠道故障免责**：若唯一探测请求遇到客户端自身参数非法（`400/422`）、客户端断连或网关全局连接池耗尽（`httpx.PoolTimeout`），调用 `abort_probe` 归还探测名额而不触发重回 `OPEN`。
   - **`epoch` 单调纪元隔离滞后慢请求**：某渠道在第 `epoch=3` 周期触发熔断、冷却 30s 并探测成功恢复至 `CLOSED (epoch=5)` 后，若 `epoch=3` 时发起的一条超慢长超时请求此时才失败返回，`cb_record.lua` 检测到 `acquire_epoch(3) < cur_epoch(5)` 直接静默丢弃，绝不把刚恢复健康的渠道再次误杀熔断。

---

### 3.5 账务流与日志流双轨隔离及跨进程低基数 `/metrics`

#### 1. 双 Stream 隔离与裁剪策略对比

`quota_settle.lua` 在结算瞬间将**资金变动事件**与**调用审计事件**分投两条物理隔离的 Redis Stream，彻底解耦可靠性等级与写入吞吐特征：

| 对比维度 | 账务可靠流 (`stream:billing_ledger`) | 请求审计日志流 (`stream:request_logs`) |
| :--- | :--- | :--- |
| **数据定位与容忍度** | 核心金融级账务事实，**零丢失容忍** | 可观测与统计分析日志，**允许极端积压下有界丢旧保新** |
| **Lua 写入裁剪策略** | **严禁 `MAXLEN ~`**（防止突发积压把未消费账单静默裁掉） | `XADD ... MAXLEN ~ 100000 *`（近似裁剪，严格锁定 Redis 内存上限） |
| **后台消费模型** | `BillingConsumer` 逐笔（或同序事务）排他锁扣款 + 唯一键幂等 | `LogBatchWriter` 内存攒批满 **`200` 条或 `1000ms`** 执行单条多值 `INSERT`（写放大降低约 200 倍），停机 `shield` 强制排空残余缓冲 |
| **历史消息清理** | 事务管道原子读取 `XINFO GROUPS` + `XPENDING` 计算严格小于所有未读与 Pending 消息的 `min_safe_id`，执行精确 `XTRIM MINID =` | 由写入端 `MAXLEN ~ 100000` 自动滚动淘汰 |
| **毒丸与超限故障处理** | 字段畸形/租户缺失/投递达 `5` 次均附带 `original_stream_id` 与错误原因转入死信队列 **`stream:billing_dlq`** 并打 `ERROR` 告警 | 单条畸形消息在解析期独立剔除 `XACK`（不连累同批 199 条合法日志）；DB 批写连续失败达 `3` 次打 `WARNING` 丢弃释放 PEL |

#### 2. 跨进程 `/metrics` 桥接与低基数标签铁律

- **低基数防爆炸铁律**：`src/fluxgate/core/observability/metrics.py` 严禁将 `request_id`、`internal_request_id`、`tenant_id`、`api_key_id` 或原始未匹配 URL 路径放入任何 Prometheus Label。`MetricsMiddleware` 仅提取 FastAPI 路由模板（如 `/admin/tenants/{tenant_id}`），未匹配 404 路径统一归并为 `"unmatched"`；故障转移 `reason` 与限流 `dimension` 均经严格白名单闭集规整。
- **跨进程无共享内存桥接**：由于 `Reconciler` 运行在独立的 `workers` 进程中，每轮 `run_once()` 结束时以 best-effort 方式将累计回收数、漂移检测/修复数及最大绝对偏差微元写入 Redis Hash `metrics:reconciler`。网关 `GET /metrics` 每次被抓取时在 **`1.0s` 超时预算**内实时采集 `XLEN`、`XPENDING`、`cb:channel:*` 状态与 `metrics:reconciler`；若 Redis 故障则置 `fluxgate_redis_scrape_up = 0` 并照常以 `200 OK` 返回网关进程内指标，确保监控端点永不雪崩。

---

## 4. M6 存储索引设计与单节点向分布式演进方案

### 4.1 MySQL 8.0 核心 7 张表与索引矩阵

所有业务表统一采用 `InnoDB` 引擎与 `utf8mb4` 字符集。为消除 MySQL 默认不区分大小写排序规则（`utf8mb4_unicode_ci`）与二进制敏感的 Redis Key 之间的语义分裂（例如防止 `Order-Abc` 与 `Order-abc` 被唯一键误判冲突，或区分 `gpt-4o` 与 `GPT-4O` 模型映射），迁移 `0002_binary_identifier_collation` 将所有标识符列统一收紧为二进制排序规则：

| 表名 | 写入模式 | 二进制排序规则列 (`utf8mb4_bin` / `ascii_bin`) | 主键 / 唯一约束 | 二级索引矩阵（含 M6 `0003` 新增） |
| :--- | :--- | :--- | :--- | :--- |
| `tenants` | 可变表（含 `updated_at`） | — | `PRIMARY KEY (id)` | —（主键点查与排他行锁原子增量更新） |
| `api_keys` | 可变表 | `key_hash` (`CHAR(64) ascii_bin`) | `PRIMARY KEY (id)`, `uk_key_hash (key_hash)` | `idx_tenant_id (tenant_id)` |
| `upstream_channels` | 可变表 | —（`api_key_enc` 为 Fernet 密文） | `PRIMARY KEY (id)` | `idx_is_enabled_priority (is_enabled, priority)` |
| `channel_models` | 可变表 | `logical_model`, `upstream_model` | `PRIMARY KEY (id)`, `uk_channel_logical_model (channel_id, logical_model)` | `idx_logical_model (logical_model)` |
| `model_pricings` | 可变表 | `model_name` | `PRIMARY KEY (id)`, `uk_model_name (model_name)` | — |
| `quota_ledgers` | **只追加**（无 `updated_at`） | `request_id` | `PRIMARY KEY (id)`, `uk_request_id (request_id)` | `idx_tenant_id_id (tenant_id ASC, id DESC)`<br/>**`idx_tenant_type_id (tenant_id ASC, change_type ASC, id DESC)`** *(0003 新增)* |
| `request_logs` | **只追加**（无 `updated_at`） | `request_id`, `model` | `PRIMARY KEY (id)` | `idx_tenant_created (tenant_id ASC, created_at DESC)`<br/>`idx_request_id (request_id)`<br/>**`idx_reqlog_tenant_id_id (tenant_id ASC, id DESC)`** *(0003 新增)*<br/>**`idx_reqlog_created_model (created_at ASC, model ASC)`** *(0003 新增)* |

### 4.2 `0003_m6_query_indexes` 慢 SQL `EXPLAIN` 诊断与调优原理

随着只追加表 `quota_ledgers` 与 `request_logs` 增长至数万乃至千万行规模，M1 初始索引在四类生产高频查询下暴露出典型的 B+Tree 扫描退化。迁移 `0003_m6_query_indexes` 利用 **MySQL 8.0 原生降序索引（`DESC` key part）** 与最左前缀覆盖原理完成精准消除：

```mermaid
flowchart LR
    subgraph Before0002["调优前 (0002): 高代价回表 / 逆序扫主键 / Filesort / 全表扫描"]
        B1["Q1/Q2: 查租户 1 的 RECHARGE 水位或分页\nQ1 走 idx_tenant_id_id 回表，Q2 走 PRIMARY 逆序\n均被迫逐行扫过全部 60,000 条 CONSUME!"]
        B2["Q3: 低频租户 2 请求日志 id DESC 游标分页\n走 idx_tenant_created 触发 Using filesort\n或走 PRIMARY(id) 逆序扫描海量租户 1 记录"]
        B3["Q4: 全局跨租户按天按模型聚合报表\n无 tenant_id 等值前缀，idx_tenant_created 失效\ntype = ALL 触发全表聚簇索引扫描"]
    end

    subgraph After0003["调优后 (0003): 复合覆盖索引单点定位与无排序范围扫描"]
        A1["idx_tenant_type_id\n(tenant_id ASC, change_type ASC, id DESC)\nQ1: Covering index lookup (Using index, rows=1)\nQ2: type=range 精准定位 RECHARGE，零 filesort"]
        A2["idx_reqlog_tenant_id_id\n(tenant_id ASC, id DESC)\nQ3: 等值锁定 tenant_id=2 后沿 id DESC 顺序读 21 行\n零无关租户扫描、零 Using filesort"]
        A3["idx_reqlog_created_model\n(created_at ASC, model ASC)\nQ4: 半开区间 [start_dt, end_dt) 命中 type=range\n利用 ICP 下推仅扫描目标时间窗记录"]
    end

    B1 ==>|"0003 升级"| A1
    B2 ==>|"0003 升级"| A2
    B3 ==>|"0003 升级"| A3
```

1. **Q1 & Q2（`quota_ledgers.idx_tenant_type_id (tenant_id ASC, change_type ASC, id DESC)`）**：
   - 在真实生产负载中，租户充值（`RECHARGE`）极低频，而对话消费（`CONSUME`）极高频（比例常达 `1 : 100,000`），且首笔充值的 `id` 最小、后续海量消费的 `id` 全在上方。
   - **Q1（冷启动懒加载与对账水位查询 `SELECT COALESCE(MAX(id), 0) FROM quota_ledgers WHERE tenant_id = 1 AND change_type = 'RECHARGE'`）**：在 `0002` 下沿 `idx_tenant_id_id` 从最大 `id` 向下回表过滤，必须穿透全部 60,000 条 `CONSUME` 才能碰到第 1 条 `RECHARGE`；在 `0003` 下，`(tenant_id, change_type, id)` 构成 **100% 覆盖索引**，MySQL 8.0 直接执行覆盖索引单点查找（`Covering index lookup ... using idx_tenant_type_id` / `Extra: Using index`），扫描行数从 $O(N_{\text{consume}})$（60,001 行）骤降至 $O(1)$（1 行）。
   - **Q2（管理端按类型账单游标分页 `WHERE tenant_id = 1 AND change_type = 'RECHARGE' AND id < :cursor ORDER BY id DESC LIMIT 21`）**：在 `0002` 下优化器退化为沿 `PRIMARY` 逆序扫描全部 60,001 行过滤；在 `0003` 下前两列等值命中后，第三列 `id DESC` 与 `ORDER BY id DESC` 完全同向，直接 `type=range` 精确读取匹配的充值流水，消除海量回表过滤与 `filesort`。
2. **Q3（`request_logs.idx_reqlog_tenant_id_id (tenant_id ASC, id DESC)`）**：
   - 管理端按租户查看调用日志默认不传时间范围，采用 `WHERE tenant_id = :tid AND id < :cursor ORDER BY id DESC LIMIT 21` 游标分页（彻底规避深分页 `OFFSET 100000` 的性能悬崖）。
   - 在 `0002` 下只有 `idx_tenant_created (tenant_id, created_at DESC)`，因 `created_at` 与自增 `id` 在多实例并发批写下不保证严格单调等价，MySQL 被迫把该租户名下所有记录捞出执行 `Using filesort`（或对大租户退化为沿 `PRIMARY(id)` 逆序全表过滤）。新增 `(tenant_id ASC, id DESC)` 后，B+Tree 天然按租户分区并按 `id` 逆序排列，任何稀疏低频或高频租户均恒定只读 `LIMIT` 条记录即止。
3. **Q4（`request_logs.idx_reqlog_created_model (created_at ASC, model ASC)`）**：
   - 全局统计接口 `GET /admin/analytics/usage?start_date=...&end_date=...` 不带 `tenant_id`，无法命中以 `tenant_id` 为最左前缀的 `idx_tenant_created`。
   - 仓储层 `date_bounds_to_utc_range` 将包含式日期区间改写为索引友好的 UTC 半开时间区间 `created_at >= :start_dt AND created_at < :end_next_day_dt`（**严禁在 `WHERE` 子句写成 `DATE(created_at) = ...` 破坏索引可搜性/Sargability**），精准命中 `idx_reqlog_created_model` 的 `type=range` 范围扫描与索引条件下推（`Using index condition`）。

---

### 4.3 单节点 Redis Lua 权衡与向 Redis Cluster 演进蓝图

#### 1. 为什么 v1 明确选择单节点 Redis + 多键 Lua（决策 D2）

在热点租户高并发流式调用下，若使用 `WATCH / MULTI / EXEC` 乐观锁扣减余额，50 并发冲突会导致超 90% 的请求陷入多轮重试风暴；若外加分布式互斥锁，每次预冻结与结算至少膨胀至 `3~4 RTT`。**单节点 Redis + `EVALSHA` Lua 脚本**将复杂的“读校验 + 算术扣退 + 集合维护 + Stream 投递”压缩至 **1 次网络 RTT、零锁等待、100% 串行原子执行**，单实例即可支撑数万 QPS 的纯内存计费吞吐。

其明确工程边界在于：**Redis Cluster 将键空间划分为 `16384` 个 Hash Slots（`CRC16(key) mod 16384`），要求单次 Lua 脚本涉及的所有 `KEYS` 必须位于同一 Slot**（通过 `{hash_tag}` 强制对齐），否则直接报错 `CROSSSLOT Keys in request don't hash to the same slot`。

#### 2. 跨槽瓶颈盘点与分阶段分布式演进路径

当未来单实例 Redis 内存或网卡吞吐触顶，需平滑演进至 **Redis Cluster + MySQL 分库/分区** 时，可按以下四步无损拆解改造：

| 演进模块 | 现有单节点跨键耦合点 | Redis Cluster 哈希槽对齐（Hash Tag）改造方案 |
| :--- | :--- | :--- |
| **1. 限流脚本 (`rate_limit.lua`)** | 同时操作 `rl:rpm:{key_id}`、`rl:tpm:{key_id}` 与 `conc:tenant:{tid}`（`key_id` 与 `tid` 不同槽） | 由于每个 `API Key` 永久归属唯一 `tenant_id`，且 `AuthContext` 已同时持有 `(tenant_id, api_key_id)`，只需将三键统一改写为带 `{tenant_id}` Hash Tag：<br/>`rl:rpm:{tid}:{key_id}`、`rl:tpm:{tid}:{key_id}`、`conc:tenant:{tid}`——**零逻辑改动即可在 Cluster 下保持单次 Lua 原子三维限流！** |
| **2. 预冻结与冷启动 (`quota_prefreeze.lua` / `incrby_if_exists.lua`)** | 操作 `quota:balance:{tid}`、`quota:reservation:{req_id}`、全局 `quota:inflight_zset`、`quota:recharge_applied:{ledger_id}` | 全部收敛至 `{tid}` 同槽：<br/>- 余额与水位：`quota:{tid}:balance`、`quota:{tid}:watermark`、`quota:{tid}:applied:{ledger_id}`；<br/>- 预占凭证与在途超时索引按租户（或基于 `tid % K` 映射到固定虚拟分片槽 `{tid}`）：`quota:{tid}:reservation:{req_id}`、`quota:{tid}:inflight_zset` |
| **3. 结算与分片 Stream (`quota_settle.lua`)** | 除租户键外，还向全局单键 `stream:billing_ledger` 与 `stream:request_logs` 执行 `XADD` | 将全局单条 Stream 按租户同槽拆分为固定 $N$ 个分片桶（或直接在同槽写 `stream:{tid_shard}:billing_ledger`，其中租户键统一使用 `{shard_id}` Hash Tag，`shard_id = tenant_id % 64`）：既保证同一租户的余额、预占、并发槽、TPM 桶与账务分片 Stream 100% 落在同一 Slot 内**维持“缓存结算 + 消息入队”单 Lua 原子性**，又将 Stream 写入吞吐水平扩展 64 倍！ |
| **4. MySQL 海量流水与日志存储演进** | 单实例 `quota_ledgers` 与 `request_logs` 持续膨胀 | - **短期（单库亿级行内）**：对只追加表 `request_logs` 按 `created_at` 实施月度 `RANGE COLUMNS` 原生分区，历史冷分区 `ALTER TABLE ... DROP/EXCHANGE PARTITION` 毫秒级归档对象存储；<br/>- **中长期（多写库水平分片）**：`tenants`、`quota_ledgers`、`request_logs` 统一以 `tenant_id` 作为分片键（Sharding Key），使同租户排他锁扣款与流水落库保持单分片本地事务（无需 XA 两阶段提交）；全局跨租户聚合报表异步旁路同步至 ClickHouse / Doris OLAP 分析库。 |

---

### 4.4 关键设计权衡与深度复盘速查表

| 核心架构拷问 | FluxGate 生产落地答案摘要 | 权威代码锚点 |
| :--- | :--- | :--- |
| **1. 本地 L1 + Redis L2 缓存如何保证吊销一致性？不怕慢查询回填脏数据吗？** | 先提交 MySQL → `auth_invalidate.lua` 原子删 L2 + 写 `Redis TIME` 墓碑 + Pub/Sub 清 L1；回源方读库前取 `t0`，`auth_cache_fill.lua` 见 `tomb >= t0` 拒绝写 L2 并跳过写 L1；Pub/Sub 断线重连全清 L1，最坏 **5s L1 TTL** 兜底生效。 | `core/auth/auth_cache.py`<br/>`lua/auth_invalidate.lua`<br/>`lua/auth_cache_fill.lua` |
| **2. SSE 流式未知最终 Token，并发 50 请求怎么做到绝对零透支？** | 纯整数微元 `ceil` 计费 → `quota_prefreeze.lua` 按 `prompt_est + effective_max_tokens` 原子扣减可用热余额并登记 `reservation` → 结算强制 `actual_cost = min(raw, max_freeze)` 保证退差额 `>= 0` → `DEL reservation == 1` 唯一幂等门控 → `BillingConsumer` 排他锁落库 + `uk_request_id` 防重。 | `core/billing/quota_manager.py`<br/>`lua/quota_prefreeze.lua`<br/>`lua/quota_settle.lua` |
| **3. 客户端在流式输出一半时直接拔网线断连，钱和并发名额怎么算？** | Starlette 取消生成器 → 网关 ≤1s 内关闭上游连接止损 → `asyncio.shield` 保护收尾不被二次取消打断 → 无官方 `usage` 时按已发出文本走 `tiktoken` 兜底估算（标 `usage_source="estimated"`，封顶 `max_freeze`）→ 退还差额并释放并发租约。 | `core/proxy/stream_proxy.py`<br/>`api/v1/chat.py` |
| **4. 网关或 Worker 进程被 `kill -9` 强杀，在途冻结款、并发槽和未 ACK 账单会丢吗？** | ① 并发槽 `ZSET` 120s TTL 自愈；② 在途预占由单实例 `Reconciler` 扫 `quota:inflight_zset` 经 `quota_reclaim.lua` 执行 D5 全额退款；③ 崩溃 Worker 遗留 PEL 消息由新实例启动及每 30s `XAUTOCLAIM` 接管重放，MySQL `uk_request_id` 保证不重复扣款。 | `workers/reconciler.py`<br/>`workers/billing_consumer.py`<br/>`lua/quota_reclaim.lua` |
| **5. Redis 开启 AOF `everysec` 宕机丢了最近 1 秒账务数据怎么办？** | MySQL `tenants.balance_micros` 是唯一资金真相源。Redis 重启后冷启动带锁懒加载或 `Reconciler` 阶段 2 对账依据第 1.3 节不变式重算期望余额，通过四元组指纹乐观 CAS（`quota_repair_balance.lua`）自动抹平漂移；已知风险为宕机前最后 ~1s 尚未落库的消费事件可能免单（符合 D5 宁少收不多扣原则）。 | `workers/reconciler.py`<br/>`lua/quota_repair_balance.lua` |
| **6. 为什么首包前能跨渠道重试，首包发出后绝不重试？** | 网关先与上游建连并读到首个合法 SSE chunk 后才向客户端刷出 `200 text/event-stream` 头；此前任何 `429/5xx/超时` 客户端尚无感知，可安全切备渠道共享同一 `Reservation` 重试；首包发出后客户端已渲染半截回答，中途断流若静默重跑会导致上下文拼接错乱与双倍计费。 | `core/router/failover_executor.py`<br/>`core/proxy/stream_proxy.py` |
