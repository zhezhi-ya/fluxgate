# FluxGate × MODULAR-RAG-MCP-SERVER 零侵入上下游闭环联调指南 (M7)

> **里程碑定位**：对应 [`DEV_SPEC.md`](../DEV_SPEC.md) 第 `6.13`、`9` 节与决策 **D8**。
> 在**不修改下游 `MODULAR-RAG-MCP-SERVER` 任何一行源码、不读取或改动下游私有 `config/settings.yaml`、对下游仓库目录树保持 100% 只读零写入**的前提下，仅凭一份外部 YAML 配置将应用层 RAG 系统的对话生成、知识入库并发分块润色（C5）、结构化元数据抽取（C6）与检索候选 LLM 重排（B7.7）全量托管给基础设施层 **FluxGate** 统一鉴权、限流、计费与容灾。

---

## 目录

1. [上下游双项目协同架构全景](#1-上下游双项目协同架构全景)
2. [零侵入 YAML 配置对照与安全隔离机制](#2-零侵入-yaml-配置对照与安全隔离机制)
3. [四大闭环联调场景与全链路时序拆解](#3-四大闭环联调场景与全链路时序拆解)
4. [一键可复现命令与产物契约](#4-一键可复现命令与产物契约)
5. [应用层 RAG-MCP × 基础设施层 FluxGate 架构复盘与面试阐述要点](#5-应用层-rag-mcp--基础设施层-fluxgate-架构复盘与面试阐述要点)

---

## 1. 上下游双项目协同架构全景

### 1.1 为什么将 RAG-MCP 与 FluxGate 组合成上下游闭环？

在实际企业 AI 工程落地中，**应用层智能检索/Agent 编排**与**基础设施层模型网关/资金治理**天然处于上下游解耦的两层：

- **下游应用层（`MODULAR-RAG-MCP-SERVER`）**：专注知识摄取流水线（PDF/Markdown 切分、`ChunkRefiner` 多线程降噪润色、`MetadataEnricher` 标题/摘要/标签提取、向量入库）、混合检索（Dense + BM25 + RRF 融合 + `LLMReranker` 精排）以及标准 MCP 工具暴露。通过工厂模式（`LLMFactory` + `load_settings(yaml_path)`）屏蔽模型供应商差异。
- **上游基础设施层（`FluxGate`）**：专注多业务线共享 LLM 接入时的多级缓存鉴权（SHA-256 + L1/L2 + 墓碑广播）、三维原子限流（RPM / TPM / 并发活跃流租约）、纯整数微元零超扣预冻结与多退少补结算、首包前无感跨渠道故障转移与分布式三态熔断，以及双 Redis Stream 异步落库对账。

### 1.2 双项目组件调用拓扑图

```mermaid
flowchart TB
    subgraph AppLayer["下游应用层: MODULAR-RAG-MCP-SERVER (Python 3.10, 100% 只读零代码侵入)"]
        YAML["外部运行时 YAML 配置 (settings.fluxgate.yaml)"]
        Loader["src.core.settings.load_settings(yaml_path)"]
        Factory["src.libs.llm.LLMFactory -> OpenAILLM"]
        C5["C5 ChunkRefiner (ThreadPoolExecutor 并发润色 + 异常规则回退)"]
        C6["C6 MetadataEnricher (Title / Summary / Tags 结构化抽取)"]
        B77["B7.7 LLMReranker (检索候选 JSON 数组评分重排)"]
        Trace["TraceCollector -> 临时目录隔离 traces.jsonl"]
    end

    subgraph InfraLayer["上游基础设施层: FluxGate 统一网关与异步账务面 (Python 3.12)"]
        Auth["L1 TTLCache + L2 Redis 多级鉴权 (Bearer fg-...)"]
        RL["rate_limit.lua (Key RPM / Key TPM / 租户并发租约)"]
        Freeze["quota_prefreeze.lua (最大预估微元原子预冻结 / 402 拦截)"]
        Router["加权优先级选路 + 三态熔断器 + 首包前无感故障转移"]
        Settle["asyncio.shield + quota_settle.lua (净额结算 + 双流投递)"]
        Workers["BillingConsumer + LogBatchWriter + Reconciler (1.3 不变式对账)"]
        Admin["控制面审计 (/admin/tenants/{id}/ledgers · request-logs · analytics/usage · /metrics)"]
    end

    subgraph Upstreams["上游模型供应池 (主备双活容灾)"]
        Primary["Primary Upstream (priority=0, 支持注入 HTTP 500 故障)"]
        Backup["Backup Upstream (priority=1, 热备自动接管)"]
    end

    YAML --> Loader
    Loader --> Factory
    C5 --> Factory
    C6 --> Factory
    B77 --> Factory
    C5 --> Trace
    C6 --> Trace
    B77 --> Trace

    Factory -->|"POST /v1/chat/completions"| Auth
    Auth --> RL
    RL --> Freeze
    Freeze -->|"余额充足"| Router
    Freeze -->|"余额不足: HTTP 402 insufficient_quota"| C5
    Router -->|"优先路由"| Primary
    Router -->|"首包前 5xx/429/超时无感切换"| Backup
    Router --> Settle
    Settle --> Workers
    Workers --> Admin
```

---

## 2. 零侵入 YAML 配置对照与安全隔离机制

### 2.1 仅改 YAML 即可托管全链路 LLM 调用

仓库内置标准脱敏模板 [`examples/rag_mcp/settings.fluxgate.yaml`](../examples/rag_mcp/settings.fluxgate.yaml)。与直连单一第三方云厂商相比，`MODULAR-RAG-MCP-SERVER` 无需改动任何 Python 代码，仅需调整配置项：

| 配置路径 | 直连单一供应商（传统方式） | 托管至 FluxGate（M7 零侵入方式） | 架构收益 |
| :--- | :--- | :--- | :--- |
| `llm.provider` | `"openai"` / `"deepseek"` / `"azure"` | `"openai"`（复用内置 `OpenAILLM` 标准客户端） | 统一走 OpenAI Chat Completions 协议 |
| `llm.base_url` | `"https://api.openai.com/v1"` | `"http://127.0.0.1:18000/v1"`（网关数据面地址） | 上游真实地址与多渠道切换完全对应用层透明 |
| `llm.api_key` | 散落在各项目的真实厂商 `sk-...` 密钥 | `"fg-..."`（FluxGate 签发的租户级受控凭证） | 厂商主密钥在网关内 `Fernet` 加密存储，客户端零接触 |
| `llm.model` | 厂商绑定模型名 | `"gpt-4o-mini"`（FluxGate 逻辑模型名） | 网关按 `channel_models` 自动映射不同渠道的物理模型名 |
| `rerank.provider` | `"none"` / `"cross_encoder"` / `"llm"` | `"llm"`（`enabled: true`） | `LLMReranker` 自动复用 `settings.llm` 获得首包前跨渠道容灾 |
| `ingestion.chunk_refiner.use_llm` | `true` / `false` | `true` | 多线程入库润色自动纳入网关并发槽租约与 TPM 治理 |
| `ingestion.metadata_enricher.use_llm` | `true` / `false` | `true` | 结构化元数据抽取按真实 Token 用量精确计入租户账本 |

### 2.2 对下游仓库 100% 只读的三重物理隔离防线

联调编排器 [`scripts/demo_rag_mcp.py`](../scripts/demo_rag_mcp.py) 在工程实现上强制执行三重边界保护，确保下游 `MODULAR-RAG-MCP-SERVER` 仓库连 1 个字节都不会被触碰：

1. **严禁读取私有 `config/settings.yaml`**：仓库路径探测函数 `resolve_rag_mcp_root()` 仅探测 `<dir>/src/core/settings.py` 或同名嵌套 `<dir>/<dir.name>/src/core/settings.py` 的存在性；运行时配置完全基于本仓库脱敏模板 [`examples/rag_mcp/settings.fluxgate.yaml`](../examples/rag_mcp/settings.fluxgate.yaml) 在 `tempfile.TemporaryDirectory()` 中渲染。
2. **输出与追踪路径强制越界校验（`assert_path_outside_repo`）**：动态生成的 `settings.*.runtime.yaml`、`vector_store.persist_directory` 以及 `observability.trace_file` 全部指向系统临时目录下的绝对路径，写入前显式校验不位于下游仓库目录（含外层嵌套目录）内，杜绝污染下游 `logs/traces.jsonl` 或 `data/db/chroma`。
3. **只读字节码与工作目录隔离**：调用下游 `RAG_MCP` Python 3.10 解释器时强制附加 `-B` 参数并注入 `PYTHONDONTWRITEBYTECODE=1`、`PYTHONPYCACHEPREFIX=<temp_dir>/rag_pycache`、子进程 `cwd=<temp_dir>`，彻底杜绝在下游 `src/**/__pycache__` 生成 `.pyc` 缓存文件。端到端测试 [`tests/e2e/test_rag_mcp_closed_loop_m7.py`](../tests/e2e/test_rag_mcp_closed_loop_m7.py) 在运行前后对下游整棵目录树执行 `stat` 指纹（文件大小 + 纳秒级 `mtime_ns`）及 `git status` 全量比对。

---

## 3. 四大闭环联调场景与全链路时序拆解

### 3.1 闭环交互时序图（故障无感切换 + 402 优雅降级 + 账实核验）

```mermaid
sequenceDiagram
    autonumber
    participant RAG as "MODULAR-RAG-MCP-SERVER"
    participant FG as "FluxGate 网关数据面"
    participant Redis as "Redis 7 (Lua 原子热路径)"
    participant P as "Primary Mock (priority=0)"
    participant B as "Backup Mock (priority=1)"
    participant W as "Workers + MySQL 8.0"

    Note over RAG,B: 场景 1 & 2: 基础对话 + ChunkRefiner(3并发) + MetadataEnricher(2并发)
    RAG->>FG: POST /v1/chat/completions (Bearer fg-main..., 共 6 次调用)
    FG->>Redis: rate_limit.lua + quota_prefreeze.lua
    FG->>P: 转发上游请求并获取精确 usage
    P-->>FG: HTTP 200 (润色文本 / Title+Summary+Tags)
    FG->>Redis: quota_settle.lua (退回差额 + XADD 双 Stream)
    FG-->>RAG: HTTP 200 (refined_by="llm", enriched_by="llm")

    Note over RAG,B: 场景 3: LLMReranker × 主渠道 100% HTTP 500 故障注入
    RAG->>FG: LLMReranker.rerank(query, [p1, p2, p3])
    FG->>Redis: 单次预冻结 Reservation (共享凭证)
    FG->>P: 尝试主渠道 (priority=0)
    P-->>FG: HTTP 500 Internal Server Error (首包前失败)
    FG->>Redis: cb_record.lua 记录主渠道失败并递增 fallback_count
    FG->>B: 首包前无感切换备用渠道 (priority=1)
    B-->>FG: HTTP 200 (合法重排 JSON 数组, p2 score=3.0)
    FG->>Redis: quota_settle.lua (channel_id=backup, fallback_count=1)
    FG-->>RAG: HTTP 200 (p2 排第 1, 零异常零回退)

    Note over RAG,W: 场景 4: 紧配额租户(1微元) 402 零透支拦截 × ChunkRefiner 规则降级
    RAG->>FG: ChunkRefiner.transform(2 个含 HTML/页脚噪声分块, Bearer fg-tight...)
    FG->>Redis: quota_prefreeze.lua 检测到 balance(1) < max_freeze(154)
    Redis-->>FG: 原子拒绝预冻结 (热余额保持 1 微元, 零透支)
    FG-->>RAG: HTTP 402 insufficient_quota (上游 0 泄漏)
    RAG->>RAG: 捕获 OpenAILLMError 自动回退规则清理 (refined_by="rule")
    W->>Redis: 排空 stream:billing_ledger & stream:request_logs + Reconciler.run_once()
    W->>W: 核验 1.3 不变式: MySQL.balance == Redis.balance, 账实偏差 = 0 微元
```

### 3.2 四大验证场景断言明细

[`scripts/demo_rag_mcp.py`](../scripts/demo_rag_mcp.py) 单次完整运行依次执行并强制校验以下四个闭环场景：

| 场景编号 | 下游 RAG 真实模块 | FluxGate 核心治理机制 | 关键通过判据（任一不满足即抛异常失败） |
| :--- | :--- | :--- | :--- |
| **场景 1** | `load_settings` + `LLMFactory.create` (`OpenAILLM.chat`) | 多级缓存鉴权、`PricingCache`、同步代理透传与净额结算 | `provider == "openai"`，返回预期文本且 `usage.prompt_tokens > 0`、`usage.completion_tokens > 0` |
| **场景 2** | `ChunkRefiner` (C5, `ThreadPoolExecutor` 3 并发) + `MetadataEnricher` (C6, 2 并发) | ZSET 并发活跃流租约、TPM 预扣与结算回补、多线程并发预冻结隔离 | 3 个含 HTML/页脚噪声块全部 `refined_by == "llm"`（`parallel=True`）；2 个知识块全部 `enriched_by == "llm"` 且准确解析 `title` / `summary` / 5 个 `tags` |
| **场景 3** | `LLMReranker.rerank` (B7.7, 3 候选段落评分排序) | 主渠道 `HTTP 500` 首包前重试、共享同一 `Reservation`、`cb_record.lua` 故障计数 | 下游零报错拿到重排结果（高相关段落 `p2` 居首，`rerank_score == 3.0`）；主渠道记录故障尝试、备渠道成功响应 `1` 次，审计日志 `fallback_count >= 1` |
| **场景 4** | 紧配额租户（仅充值 `1` 微元）执行 `ChunkRefiner.transform` | `quota_prefreeze.lua` 零超扣拦截（`402 insufficient_quota`）、双 Stream 落库、`Reconciler.run_once()` | 直连探针捕获 `OpenAILLMError(HTTP 402)`；2 个分块优雅回退 `refined_by == "rule"`（HTML/页脚被正则剥离，入库不中断）；期间上游泄漏请求数 `== 0`；控制面 `/ledgers`、`/request-logs`、`/analytics/usage` 与底层库表核对 **账实偏差 `0` 微元**，紧配额租户期末 `MySQL.balance == Redis.balance == 1` |

---

## 4. 一键可复现命令与产物契约

### 4.1 在隔离 Docker 容器（`fluxgate_m7_live`）中一键运行完整双项目实测

> **隔离、解释器与安全门禁说明**：
> - 使用独立 Compose 项目名 `fluxgate_m7_live` 与独立宿主机端口（MySQL `23396`、Redis `26469`），与本机其他容器完全隔离，并在 `finally` 中自动执行 `down -v` 彻底清理。
> - 下方代码块统一使用可移植的 `python` 命令：本机实测环境下激活 `conda activate fluxgate` 后，`python` 对应 Anaconda `fluxgate` 环境（`Python 3.12.16`），脚本会自动只读探测 `RAG_MCP` 环境（`Python 3.10.20`）以 `-B` 零字节码方式驱动下游真实组件（与 [`README.md`](../README.md) 及 [`docs/BENCHMARK_REPORT.md`](./BENCHMARK_REPORT.md) 规范一致）。
> - `scripts/demo_rag_mcp.py` 复用了 `ensure_empty_or_clean_storage` 非空存储保护门禁；在全新隔离容器上无需 `--force-clean` 即可直接运行（若在同一容器内先跑完 E2E 再采集正式快照，可显式附加 `--force-clean`）。
> - 本机默认自动探测候选目录（如 `H:\Project\MODULAR-RAG-MCP-SERVER-main` 及同级 `../MODULAR-RAG-MCP-SERVER-main`）与默认 Conda `RAG_MCP` 解释器，命中时以 `driver_mode="real_modular_rag_mcp"` 运行；也可通过 `--rag-repo` / `RAG_MCP_REPO_PATH` 与 `--rag-python` / `RAG_MCP_PYTHON` 覆盖；在未检出下游仓库的 CI 环境中自动切换 `driver_mode="standalone_yaml_client"`。

```powershell
conda activate fluxgate

# 1. 启动独立隔离的 MySQL 8.0 (23396) 与 Redis 7 (26469) 容器并确保退出时清理
$env:MYSQL_HOST_PORT = "23396"
$env:REDIS_HOST_PORT = "26469"
$env:MYSQL_DSN = "mysql+asyncmy://fluxgate:fluxgate@127.0.0.1:23396/fluxgate?charset=utf8mb4"
$env:REDIS_URL = "redis://127.0.0.1:26469/0"
$env:PYTHONPATH = "$PWD\src;$PWD"

try {
    docker compose -p fluxgate_m7_live up -d --wait mysql redis

    # 2. 执行 Alembic 数据库迁移至最新 head
    python -m alembic upgrade head

    # 3. 运行端到端测试（校验非空门禁 + 双模式闭环 + 下游仓库文件修改时间零变动 + 存储清零）
    python -m pytest -q tests/e2e/test_rag_mcp_closed_loop_m7.py

    # 4. 运行 M7 上下游四大闭环联调脚本并生成脱敏实测 JSON
    python scripts/demo_rag_mcp.py --force-clean `
      --output benchmarks/results/m7_rag_mcp_demo.json
}
finally {
    docker compose -p fluxgate_m7_live down -v
}
```

无需启动 Docker 即可直接运行纯逻辑单元测试（含真实只读 `load_settings` 模板校验、路径/凭证脱敏单测与 402 回退单测）：

```powershell
conda activate fluxgate
Remove-Item Env:MYSQL_DSN, Env:REDIS_URL -ErrorAction SilentlyContinue
$env:PYTHONPATH = "$PWD\src;$PWD"
python -m pytest -q tests/unit/test_demo_rag_mcp_m7.py
```

### 4.2 脱敏实测报告 JSON 结构说明（`benchmarks/results/m7_rag_mcp_demo.json`）

运行成功后产出的 JSON 报告经 `sanitize_report_payload` 严格对所有临时签发的 `fg-...` 密钥（仅保留 `key_prefix` 如 `fg-Ss-FI****`）、管理员 Token、Fernet 密钥、上游 `sk-...` 密钥及本机绝对路径做递归脱敏清洗，核心顶层结构如下：

- `driver_mode`：`"real_modular_rag_mcp"`（本地真双项目联调）或 `"standalone_yaml_client"`（CI 无下游仓库协议等价回退）。
- `environment`：宿主机平台、FluxGate Python 3.12 版本、下游 `RAG_MCP` Python 3.10 版本、MySQL / Redis 版本与拓扑描述。
- `tenants`：`main_tenant`（初始 `100,000,000` 微元）与 `tight_quota_tenant`（初始 `1` 微元）的 `tenant_id`、`key_id` 与脱敏 `key_prefix`。
- `scenarios`：四大场景各自的耗时、LLM 润色/抽取/重排结果、故障转移命中计数、402 降级规则清理结果、隔离临时 `traces.jsonl` 行数，以及控制面 API（`/ledgers`、`/request-logs`、`/analytics/usage`、`/metrics`）与 `Reconciler` 的全量核验明细。
- `summary`：`all_passed: true`、`total_gateway_llm_calls_succeeded: 7`、`total_gateway_402_interceptions: 3`、`section_1_3_max_discrepancy_micros: 0` 与总耗时 `total_elapsed_seconds`。

### 4.3 本机真实双项目闭环实测结果摘要

> **权威实测产物来源**：以下全部环境版本、场景耗时、Token 用量、微元扣费、租户余额与对账数据 100% 取自本机隔离容器（`fluxgate_m7_live`）实测生成的 [`benchmarks/results/m7_rag_mcp_demo.json`](../benchmarks/results/m7_rag_mcp_demo.json)（`run_id`: `caa3a344-be4c-4a4e-bb9a-282bd49240f5`，生成于 `2026-12-01T07:08:00.871906+00:00`，`driver_mode`: `"real_modular_rag_mcp"`，端到端全流程总耗时 `14.336s`）。实测前后对下游 `MODULAR-RAG-MCP-SERVER` 全目录树（`174` 个目录、`677` 个文件、总计 `25,212,916` 字节）做只读 `stat` 指纹比对，确认 **0 文件新增 / 修改 / 删除**。

#### 1) 实测运行环境与双项目解释器矩阵

| 环境维度 | 实测值（对应 `m7_rag_mcp_demo.json` `environment`） |
| :--- | :--- |
| **宿主机操作系统** | `Windows`（`Windows-11-10.0.26300-SP0`） |
| **上游网关运行时（FluxGate）** | `Python 3.12.16`（`uvicorn` 单进程网关 + `fluxgate.workers` 三合一后台进程 + 主/备双 `mock_upstream`） |
| **下游应用运行时（RAG-MCP）** | `Python 3.10.20`（只读 `-B` 驱动真实 `MODULAR-RAG-MCP-SERVER-main` 组件，`rag_repo_detected=true`） |
| **持久化与热路径存储** | `MySQL 8.0.46` + `Redis 7.4.12`（独立隔离容器 `fluxgate_m7_live`） |

#### 2) 四大上下游闭环场景实测指标明细

| 场景 | 真实受测模块 | 耗时 (`elapsed_ms`) | 核心实测结果与网关协同证据 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **场景 1：YAML 零代码对话接入** | `load_settings` + `LLMFactory` (`OpenAILLM`) | `2,584.64ms` | `provider="openai"`，返回上游模型 `"mock-gpt-4o-mini"` 与完整预期文本；单次精确计量 `prompt_tokens=11`、`completion_tokens=14`、`total_tokens=25` | `passed=true` |
| **场景 2：知识摄取并发链路 (C5 + C6)** | `ChunkRefiner` (`max_workers=3`) + `MetadataEnricher` (`max_workers=2`) | `4,130.6ms` | C5 输入 `3` 块全部 `refined_by="llm"`（`llm_enhanced_count=3`、`fallback_count=0`、`parallel=true`）；C6 输入 `2` 块全部 `enriched_by="llm"`（`llm_enhanced_count=2`、`fallback_count=0`），准确提取标题 `"FluxGate Zero-Overdraft Streaming Billing"` 与 `5` 个结构化标签 | `passed=true` |
| **场景 3：查询重排主渠道 500 切备容灾 (B7.7)** | `LLMReranker.rerank` (`3` 候选段落) | `1,954.35ms` | 主渠道注入 `100% HTTP 500` 下触发 `primary_fault_attempts=1`，网关首包前无感切至备渠道 `backup_served_requests=1`（请求日志 `fallback_request_count=1`、`/metrics` `fluxgate_router_failover_total=1.0`）；重排输出 `["p2", "p3", "p1"]`，高相关段落 `p2` 居首（`top_rerank_score=3.0`） | `passed=true` |
| **场景 4：紧配额 `402` 零透支拦截 × 优雅降级与对账** | `OpenAILLM` 直连探针 + `ChunkRefiner` + `Reconciler` | `2,618.6ms` | 直连探针捕获 `OpenAILLMError`（`HTTP 402`），随后 `ChunkRefiner` `2` 个噪声分块并发触发 `402`（全场景累计网关 `402` 拦截 `total_gateway_402_interceptions=3`、`/metrics` `fluxgate_quota_rejected_insufficient_quota=3.0`、上游泄漏 `upstream_requests_leaked_on_402=0`），`2` 个分块 100% 优雅回退 `refined_by="rule"`（`refined_by_rule_count=2`、`fallback_count=2`，剥离 HTML/页脚）；临时隔离追踪日志分别落盘 `main_tenant_traces=4` 行、`tight_tenant_traces=1` 行 | `passed=true` |

#### 3) 双租户账本、审计日志与 `Reconciler` 第 1.3 节资金不变式核验

| 租户角色 | `tenant_id` / `key_prefix` | 期初余额 (微元) | 累计 Token (`prompt` / `completion`) | 成功请求 / `CONSUME` 流水 / 请求日志条数 | 累计微元扣费 (MySQL 扣减 / 流水和 / 日志和 / 报表和) | 期末 MySQL 余额 (微元) | 期末 Redis 热余额 (微元) | 账实偏差 (`discrepancy_micros`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **主租户 (`main_tenant`)** | `6` / `fg-Ss-FI****` | `100,000,000` | `1,121` / `183` | `7` / `7` / `7`（含切备 `fallback_requests=1`） | `281` / `281` / `281` / `281` | `99,999,719` | `99,999,719` | **`0`** |
| **紧配额租户 (`tight_quota_tenant`)** | `7` / `fg-P8V0b****` | `1` | `0` / `0` | `0` / `0` / `0`（`3` 次 `402` 入口拦截） | `0` / `0` / `0` / `0` | `1` | `1` | **`0`** |

- **`Reconciler` 与双 Stream 最终一致性核验**：
  - `Reconciler.run_once()` 成功获取分布式锁（`lock_acquired=true`），巡检活跃租户 `tenants_checked=2`：僵尸预占回收数 **`reservations_reclaimed=0`**（`reclaimed=0`，`/metrics` `fluxgate_reconciler_reclaimed_total=0.0`），账实漂移发现数 **`drift_detected_count=0`**（`drift=0`，`tenants_repaired=0`，`max_abs_drift_micros=0`，`/metrics` `fluxgate_reconciler_drift_detected_total=0.0`、`fluxgate_reconciler_last_max_drift_micros=0.0`）。
  - 双 Redis Stream 异步消费完成：`stream:billing_ledger` 与 `stream:request_logs` 累计写入各 `7.0` 条、死信流 `billing_dlq=0.0`、两个消费者组未确认 `XPENDING` 均为 `0.0`；全局采样最低热余额 `min_sampled_redis_balance_micros=1`（负值采样次数 `negative_sample_count=0`），第 `1.3` 节核心资金不变式最大偏差 **`section_1_3_max_discrepancy_micros=0`**（`all_passed=true`）。

---

## 5. 应用层 RAG-MCP × 基础设施层 FluxGate 架构复盘与面试阐述要点

在技术面试中展示两个独立项目如何形成**“应用层 AI 编排 × 基础设施层高并发网关”**工程闭环时，可重点围绕以下四个架构协同点展开：

1. **配置驱动的可插拔边界（Open-Closed Principle 跨系统落地）**：
   - 应用层 `MODULAR-RAG-MCP-SERVER` 通过 `Settings` 不可变数据类 + `LLMFactory` 注册表将协议抽象收敛至标准 OpenAI Chat Completions 接口；基础设施层 `FluxGate` 对外暴露完全兼容的 `/v1/chat/completions` 数据面，对内封装多厂商路由、Fernet 渠道密钥托管与 SSRF 出站防护。
   - 结果是**应用层零业务代码改动、零 SDK 侵入**即可从单点直连升级为企业级多租户受控接入，职责边界清晰无耦合。
2. **知识摄取突发并发与网关三维原子限流/预冻结的协同**：
   - RAG 离线/准实时文档入库阶段（`ChunkRefiner`、`MetadataEnricher`）普遍采用 `ThreadPoolExecutor` 并发扇出请求，极易瞬间打爆上游 TPM 配额或在共享账户下超支。
   - 接入 FluxGate 后，每一次分块调用在触达上游前都必须先通过单次 RTT 的 `rate_limit.lua`（RPM + TPM 预扣 + ZSET 并发租约）与 `quota_prefreeze.lua`（按 `max_tokens` 预冻结最大微元），结束后再按真实 `usage` 原子多退少补回补 TPM 与余额，从根源消除并发入库超扣。
3. **基础设施层首包前容灾对脆弱结构化 RAG 环节（`LLMReranker`）的保护**：
   - 与入库润色可退化为正则不同，在线检索重排 `LLMReranker` 强依赖模型返回合法 JSON 评分数组，一旦直连上游发生 `500` / `502` 抖动，查询精排就会直接报错或被迫退回粗排。
   - FluxGate 利用“收到上游首个有效数据块前绝不向客户端刷出 `200` 头”的代理不变量，在网关层共享同一笔 `Reservation` 无感完成跨渠道重试与三态熔断（`CLOSED -> OPEN -> HALF_OPEN`），使下游 `LLMReranker` 100% 拿到精排结果而完全感知不到主渠道故障。
4. **网关层 Fail-Closed 计费安全 × 应用层 Fail-Safe 优雅降级的互补设计**：
   - **网关计费层坚持 Fail-Closed**：当紧配额租户余额（`1` 微元）不足以覆盖本次请求最大可能费用（`max_freeze`）时，`quota_prefreeze.lua` 在网关入口立即原子拒绝并返回标准 `402 insufficient_quota`，**绝不透支 1 微元，也绝不向上游泄漏任何算力请求**。
   - **RAG 入库层坚持 Fail-Safe**：`MODULAR-RAG-MCP-SERVER` 的 `ChunkRefiner` 捕获 `OpenAILLMError (HTTP 402)` 后不会中断整篇文档的向量化入库流水线，而是自动降级为确定性的规则清理（剥离 HTML 标签、注释与页眉页脚并标记 `refined_by="rule"`），完美体现了**基础设施严守资金红线、上层业务保障可用性兜底**的分层容错哲学。
