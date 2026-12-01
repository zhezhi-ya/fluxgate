# FluxGate

**FluxGate** 是基于 Python 3.12（`FastAPI` + `MySQL 8.0` + `Redis 7`）构建的**高并发大模型统一 API 网关与流式计费调度系统**。

> **核心文档导航**：
> [开发规格说明书 (DEV_SPEC.md)](./DEV_SPEC.md) · [系统架构设计 (docs/ARCHITECTURE.md)](./docs/ARCHITECTURE.md) · [压测与 SQL 调优实测报告 (docs/BENCHMARK_REPORT.md)](./docs/BENCHMARK_REPORT.md) · [M7 上下游 RAG-MCP 闭环联调 (docs/M7_RAG_MCP_INTEGRATION.md)](./docs/M7_RAG_MCP_INTEGRATION.md)

## 核心特性矩阵

| 核心领域 | 关键工程实现 | 对应权威文档 |
| :--- | :--- | :--- |
| **OpenAI 兼容流式代理** | `POST /v1/chat/completions`（同步 JSON + 零重序列化 SSE 流式透传）、`GET /v1/models`；收到上游首个合法 chunk 后才刷出 `200` 响应头，支持客户端断连 `<=1s` 止损与 DNS 二次校验出站 SSRF 防护 | [ARCHITECTURE.md §2](./docs/ARCHITECTURE.md) |
| **多级缓存鉴权与秒级吊销** | API Key 仅存 `SHA-256` 哈希，渠道密钥 `Fernet` 加密；进程内 `TTLCache`（L1 5s）+ Redis（L2 随机抖动防雪崩 + `__NULL__` 防穿透 + Singleflight/互斥锁防击穿）+ `Redis TIME` 墓碑防脏回填，最坏 `5s` 全实例吊销生效 | [ARCHITECTURE.md §3.1](./docs/ARCHITECTURE.md) |
| **多维原子限流与自愈租约** | 单次 `rate_limit.lua` `EVALSHA` 全有或全无原子校验 Key 级 **RPM**（ZSET 滑动窗口）、Key 级 **TPM**（令牌桶预扣 + 结算差额回补）与租户级**并发活跃流租约**（30s 伴随续租 + 120s 崩溃自愈） | [ARCHITECTURE.md §3.2](./docs/ARCHITECTURE.md) |
| **零超扣流式计费闭环** | 纯整数微元 `ceil` 计费；`quota_prefreeze.lua` 最大费用预冻结 + 冷启动带锁懒加载 + 充值水位防双倍加款；`asyncio.shield` 保护 `quota_settle.lua`（`DEL reservation == 1` 唯一幂等门控）多退少补 | [ARCHITECTURE.md §3.3](./docs/ARCHITECTURE.md) |
| **加权路由与分布式三态熔断** | 按 `priority` 分组与组内无放回加权随机选路；`cb_acquire.lua` / `cb_record.lua` 维护跨实例 `CLOSED / OPEN / HALF_OPEN` 单探测锁与单调 `epoch` 隔离；首包前共享同一 `Reservation` 无感跨渠道故障转移 | [ARCHITECTURE.md §3.4](./docs/ARCHITECTURE.md) |
| **双轨异步落库与对账兜底** | 账务可靠流 `stream:billing_ledger`（排他锁同序扣款 + `uk_request_id` 幂等 + `XAUTOCLAIM` + 精确 `XTRIM MINID`）与日志流 `stream:request_logs`（200 条/1s 多值 `Bulk Insert`）物理隔离；单实例 `Reconciler` 回收僵尸预占并执行四元组指纹乐观 CAS 对账 | [ARCHITECTURE.md §3.5](./docs/ARCHITECTURE.md) |
| **慢 SQL 索引与全链路实测** | MySQL 8.0 原生降序复合索引消除海量流水回表与 `Using filesort`（充值水位点查实测加速 **`4,114.20x`**）；内置确定性故障注入 `mock_upstream`、控制面造数 `seed_demo.py` 与 Locust 全链路实测套件 | [BENCHMARK_REPORT.md](./docs/BENCHMARK_REPORT.md) |
| **零侵入上下游 RAG-MCP 闭环** | 无需改动下游 `MODULAR-RAG-MCP-SERVER` 源码，仅凭外部 YAML 即可将其对话、C5 并发分块润色、C6 元数据抽取与 B7.7 LLM 重排全量托管给 FluxGate，完成首包前无感容灾、`402` 优雅回退规则清理与第 1.3 节账实核验闭环 | [M7_RAG_MCP_INTEGRATION.md](./docs/M7_RAG_MCP_INTEGRATION.md) |

---

## 环境要求

- **Python**：3.12（推荐使用 Conda 环境 `fluxgate`，固定 `>=3.12,<3.13`）
- **Docker & Docker Compose**：用于本地运行 MySQL 8.0（宿主机默认 `23306`）与 Redis 7（宿主机默认 `26379`）

---

## 快速开始

### 1. 准备 Conda 环境与安装依赖

```powershell
# 创建并激活 Python 3.12 环境（若尚未创建）
conda create -n fluxgate python=3.12 -y
conda activate fluxgate

# 以可编辑模式安装项目及开发依赖
pip install -e ".[dev]"

# 复制本地环境变量文件
Copy-Item .env.example .env
```

> **安全配置说明（`APP_ENV`）**：
> - `APP_ENV` 支持 `dev`（默认）、`test`、`prod`。
> - 当 `APP_ENV=prod` 时，`ADMIN_BOOTSTRAP_TOKEN` 与 `FERNET_KEY` 必须非空，且 `FERNET_KEY` 必须为合法的 32 字节 URL-safe Base64 密钥（可通过 `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` 生成），否则服务启动即拒绝构造配置。
> - `prod` 还会**拒绝 `.env.example` 中的公开示例值**（`change-me-*` 形式的 Token/密钥，以及全零 Fernet Key），并**关闭** `/docs`、`/redoc`、`/openapi.json`（避免未授权方枚举 `/admin/*` 接口）。`dev`/`test` 不受影响。
> - 渠道 `base_url` 的 SSRF 防护：任何环境拒绝链路本地/云元数据地址（`169.254.0.0/16`、`fe80::/10`、`100.100.100.200`、`fd00:ec2::254`，**含经 IPv4 映射、NAT64 `64:ff9b::/96`/`64:ff9b:1::/48`、SIIT、IPv4 兼容、6to4、Teredo 等 IPv6 方式内嵌的 IPv4**）、歧义数字主机与含 `..` 的路径；`ALLOW_PRIVATE_UPSTREAM_URLS`（`dev`/`test` 默认 `true`，`prod` 默认 `false`）为 `false` 时还会拒绝回环/私网/`localhost` 以及 NAT64 前缀本身。DNS 解析后的二次校验由网关出站层在**连接时**完成（详见下文“数据面”一节）。
> - 请求体大小限制：纯 ASGI 中间件同时检查 `Content-Length` 并对流式分块累计计数，管理端 `/admin/*` 超过 `MAX_REQUEST_BODY_BYTES`（默认 1 MiB）、数据面 `/v1/*` 超过 `MAX_CHAT_BODY_BYTES`（默认 8 MiB）返回 `413`（OpenAI 兼容错误体）。应用关闭了尾斜杠重定向（`/admin/tenants/` 不再 `307`）。
> - `docker-compose.yml` 的 `gateway` / `workers` 透传 `APP_ENV`（默认 `dev`）、连接池与 TTL 变量；`gateway` 还透传 `MAX_CHAT_BODY_BYTES` 与全部 `UPSTREAM_*` 数据面变量；`ADMIN_BOOTSTRAP_TOKEN` / `FERNET_KEY` **没有回退值**（留空时 dev 下 `/admin/*` 一律 401），请在 `.env` 或环境中显式提供。
> - 当 `APP_ENV` 为 `dev` 或 `test` 且未配置管理员鉴权或 Token 为空时，所有 `/admin/*` 请求默认 fail-closed 返回 `401`。
> - MySQL（`asyncmy` 驱动）与 Redis（`redis.asyncio`，`decode_responses=True`）连接池大小、超时、回收周期均可通过 `.env` 中的 `MYSQL_POOL_*` / `REDIS_*` 环境变量调整。

### 2. 启动基础存储依赖并执行数据库迁移

```powershell
# 启动 MySQL 8.0 与 Redis 7 并等待健康检查通过：
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\dev_up.ps1

# 执行 Alembic 数据库迁移至最新版本：
alembic upgrade head
```

停止依赖可使用：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\dev_down.ps1
```

### 3. 启动网关服务

```powershell
# 在已激活的 conda 环境 fluxgate 中运行：
uvicorn fluxgate.main:app --reload --host 127.0.0.1 --port 8000
```

验证存活与就绪探针：

```powershell
curl http://127.0.0.1:8000/healthz
# {"status":"ok"}

curl http://127.0.0.1:8000/readyz
# {"status":"ok","checks":{"mysql":"ok","redis":"ok"}}
```

### 4. Mock LLM 上游沙箱（`mock_upstream`）

`mock_upstream` 是兼容 OpenAI Chat Completions（同步与 SSE 流式）的独立测试与压测上游服务，无需 MySQL / Redis 即可单独运行（详见 `DEV_SPEC.md` 第 6.7.1 节）。

#### 启动方式

```powershell
# 本地启动（默认监听 MOCK_HOST=0.0.0.0、MOCK_PORT=8001；可通过 MOCK_* 环境变量指定启动默认值）
$env:MOCK_PORT = "8001"
python -m mock_upstream

# 或通过 Docker Compose 启动（app profile，含 /healthz 健康检查）
docker compose --profile app up -d --wait mock_upstream
```

#### 运行期配置与单请求覆盖

```powershell
# 查询与整体更新全局配置
curl http://127.0.0.1:8001/mock/config

curl -X PUT http://127.0.0.1:8001/mock/config `
  -H "Content-Type: application/json" `
  -d '{
    "first_token_delay_ms": 50,
    "first_token_jitter_ms": 10,
    "tokens_per_second": 200,
    "output_tokens": 20,
    "output_text": null,
    "include_usage": true,
    "faults": {
      "rate_limit_prob": 0.0,
      "server_error_prob": 0.0,
      "timeout_prob": 0.0,
      "midstream_abort_prob": 0.0,
      "abort_after_tokens": 5,
      "timeout_hold_ms": 60000
    },
    "seed": 42
  }'
```

支持通过请求头 `X-Mock-Config`（同结构 JSON，优先级高于全局配置与 `MOCK_*` 环境变量）对单次请求做配置或故障覆盖：

```powershell
# 流式对话 + 请求返回 usage 块
curl -N http://127.0.0.1:8001/v1/chat/completions `
  -H "Content-Type: application/json" `
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello fluxgate"}],"stream":true,"stream_options":{"include_usage":true}}'

# 单请求注入 429 限流（返回 Retry-After: 1）或中途断流（发完 3 个 token 后强制断开 TCP 且不发 [DONE]）
curl -i http://127.0.0.1:8001/v1/chat/completions `
  -H "Content-Type: application/json" `
  -H 'X-Mock-Config: {"faults":{"rate_limit_prob":1.0}}' `
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"ping"}]}'

curl -N http://127.0.0.1:8001/v1/chat/completions `
  -H "Content-Type: application/json" `
  -H 'X-Mock-Config: {"faults":{"midstream_abort_prob":1.0,"abort_after_tokens":3}}' `
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"stream abort"}],"stream":true}'
```

#### 统计观测与重置

```powershell
# 查看累计请求、在途活跃流、客户端断连计数、故障注入统计与最近一次请求（Authorization 自动脱敏为末 4 位）
curl http://127.0.0.1:8001/mock/stats

# 清零统计并按当前 seed 重置随机数序列
curl -X POST http://127.0.0.1:8001/mock/reset
```

### 5. 数据面、多级缓存鉴权、多维原子限流、流式预冻结计费与高可用路由熔断（M2 ~ M5）

网关数据面提供兼容 OpenAI Chat Completions 协议的同步/SSE 流式代理、多级缓存鉴权、多维原子限流、零超扣预冻结与多退少补流式计费，以及基于优先级的加权路由、分布式三态熔断器与首包前跨渠道故障转移（契约见 `DEV_SPEC.md` 6.8 ~ 6.11）。

#### 接口与调用方式

| 接口 | 说明 |
| :--- | :--- |
| `POST /v1/chat/completions` | 同步 JSON 与 SSE 流式（`stream=true`）透传；`model` 为**逻辑模型名**，网关经多级缓存鉴权、多维原子限流与最大费用原子预冻结后按渠道映射替换为上游模型名 |
| `GET /v1/models` | 需鉴权但**不经过限流器与计费预冻结**；返回存在启用渠道映射的逻辑模型（按名称升序，`owned_by="fluxgate"`） |

- **鉴权与错误语义**：`Authorization: Bearer fg-...`（由管理端 `POST /admin/tenants/{id}/api-keys` 签发）。缺失/格式错误/未知/已吊销 → `401 invalid_api_key`（消息完全相同，不泄露 Key 是否存在）；已过期 → `401 api_key_expired`；租户停用 → `403 tenant_suspended`。鉴权回源与渠道选择各用独立短会话，流式期间不占用 MySQL 连接。
- **客户端 `base_url` 约定**：官方 SDK 使用 `base_url="http://<gateway>:8000/v1"`，例如：

  ```python
  from openai import OpenAI

  client = OpenAI(api_key="fg-...", base_url="http://127.0.0.1:8000/v1")
  for chunk in client.chat.completions.create(
      model="gpt-4o-mini", messages=[{"role": "user", "content": "hi"}], stream=True
  ):
      print(chunk.choices[0].delta.content or "", end="")
  ```

- **渠道 `base_url` 约定**（管理端 `POST /admin/channels`）：填写上游 API 根地址，不含 `/chat/completions`。路径为空（如 `http://mock:8001`）时网关补 `/v1/chat/completions`；已带路径（如 `https://api.deepseek.com/v1`）时补 `/chat/completions`。只允许 `http`/`https`，不得含用户信息、查询串、片段或 `..` 路径段；非 ASCII 主机名会先做 IDNA 归一化（全角句号等被还原为 `.`，无法归一化则拒绝）后存储。渠道密钥只在网关内解密并写入上游 `Authorization` 头，**客户端的任何请求头都不会透传到上游**；解密失败/主密钥缺失 → `503`。
- **请求体**：仅白名单字段会转发（`messages`、`stream`、`stream_options`、`max_tokens`、`temperature`、`top_p`、`stop`、`n`、`presence_penalty`、`frequency_penalty`、`user`、`seed`、`tools`、`tool_choice`、`response_format`）；`stream=true` 时强制 `stream_options.include_usage=true`；校验失败返回 OpenAI 兼容 `422`（不回显请求内容）；超过 `MAX_CHAT_BODY_BYTES` 返回 `413`。
- **响应**：流式响应头含 `Content-Type: text/event-stream`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`、`X-Request-ID`；非流式同样带 `Cache-Control: no-cache` 与 `X-Request-ID`。SSE 事件按上游字节原样逐 chunk 转发（不重新序列化 JSON），非流式不改写上游返回的 `model`。网关只在**读到上游第一个 SSE 数据事件之后**才向客户端返回 `200`。
- `[DONE]` 之后的字节**一律不转发并丢弃**，也不参与用量计量，保证无论上游字节如何被 TCP 切分，转发内容与计量结果都相同。

#### 多级缓存鉴权（M3，`DEV_SPEC.md` 6.9.1）

- **缓存“事实”而非“结论”**：`KeyFact`（`key_id`、`tenant_id`、`rpm_limit`、`tpm_limit`、`expires_at`、`is_active`）与 `TenantFact`（`status`、`concurrency_limit`）分离存储；`expires_at` 每次按当前 UTC 时间动态判定，缓存命中与直查 MySQL 的错误码、响应体完全一致。
- **二级缓存与防穿透/防雪崩**：
  - **L1**：进程内 `TTLCache`（默认 `AUTH_L1_TTL_SECONDS=5`、`AUTH_L1_MAX_ENTRIES=10000`），TTL 自写入 L1 起算。
  - **L2**：Redis JSON（`auth:apikey:{key_hash}`、`auth:tenant:{tenant_id}`），TTL 为 `AUTH_L2_TTL_SECONDS(1800) + random(0, AUTH_L2_JITTER_SECONDS(300))` 防集体雪崩；不存在的 Key 写入哨兵 `__NULL__`（TTL `AUTH_NULL_TTL_SECONDS=60`）防缓存穿透。
- **防击穿**：同进程并发未命中经 `Singleflight` 合并为单次回源（取消隔离）；跨实例经 Redis 短租约互斥锁 `auth:lock:*`（`SET NX PX` + `safe_unlock.lua` 比对 owner）协调，未抢到锁者每 ≤20ms 轮询 L2、至多等待约 1s 后退回直查 MySQL（绝不死等）。
- **墓碑防回填竞态与一致性承诺**：
  - 管理端写操作（`revoke`、`PATCH /admin/api-keys/{id}`、`PATCH /admin/tenants/{id}`）严格遵循“先提交 MySQL 归还连接，再失效 Redis”，由 `auth_invalidate.lua` 单次原子完成：`DEL` 缓存 Key + `SET` 墓碑（`auth:inval:*`，值为 Redis `TIME` 毫秒戳，TTL `AUTH_TOMBSTONE_TTL_SECONDS=60`）+ `PUBLISH channel:cache_invalidate`。
  - 回源协程在**读 MySQL 之前**先取 Redis `TIME` 为 `t0`，回填经 `auth_cache_fill.lua` 校验：若墓碑存在且时间戳 `>= t0`，拒绝写回 L2 与 L1，彻底杜绝旧行污染缓存。
  - 每实例单后台订阅任务监听失效广播，断线按指数退避（上限 5s）重连并在确认订阅后**清空整个 L1**。即使 Pub/Sub 消息全部丢失，吊销 Key、停用租户或修改限额最坏也在 **`AUTH_L1_TTL_SECONDS`（默认 5s）+ 小余量**内于所有实例生效。
- **存储故障降级**：Redis 不可用（含网络黑洞）时，鉴权缓存经短退避与半开单协程探测门闩自动降级为“仅 L1 + 直查 MySQL”（限频告警，**绝不因此返回 5xx**）；MySQL 不可用且无缓存命中时返回 `503 service_unavailable`。

#### 多维原子限流与分词估算（M3，`DEV_SPEC.md` 6.9.2）

- **三维度全有或全无**：`POST /v1/chat/completions` 在选路与连接上游前，以服务端生成的内部 UUID4 调用 `rate_limit.lua`（经 `LuaScriptRegistry` `EVALSHA` 执行，lifespan 启动自动预热），单次原子校验并占用全部三个维度（任一维度拒绝则零扣减、零残留且绝不访问上游）：
  1. **API Key 级 RPM**：ZSET 60s 滑动窗口（`rl:rpm:{key_id}`）。
  2. **API Key 级 TPM**：Hash 令牌桶（`rl:tpm:{key_id}`，补充速率 `tpm_limit / 60` 每秒）。入口按 `est_tokens = prompt_est + max_out * n`（未传 `max_tokens` 取 `RATE_LIMIT_DEFAULT_MAX_TOKENS=1024`，`n` 默认 `1`）预扣；结束/异常/断连时经 `rate_limit_release.lua` 按 `max(0, est_tokens - actual_tokens)` 并以桶当前生效容量封顶回补（RPM 不回补）。
  3. **租户级并发活跃流租约**：ZSET 租约（`conc:tenant:{tenant_id}`，TTL `CONCURRENCY_LEASE_TTL_SECONDS=120`）。流式响应期间由伴随任务每 `CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS=30` 经 `rate_limit_renew.lua`（`ZADD XX`，绝不复活已释放成员）续租；所有结束与双取消路径均在 `asyncio.shield` 保护下释放租约，进程被强杀后最多 `120s` 自动自愈。
- **`GET /v1/models` 不限流**：RPM、TPM 或并发槽满时仍正常返回 `200`。
- **网关限流拒绝与 Redis 降级响应**：

| 触发条件 | 客户端收到 | `error.code` / `error.param` |
| :--- | :--- | :--- |
| Key RPM / Key TPM / 租户并发超限（`code 1..3`） | `429`（带整数秒 `Retry-After >= 1`） | `rate_limit_exceeded` / `requests` \| `tokens` \| `concurrency` |
| 单请求预估 `est_tokens` 超过 Key `tpm_limit`（`code=4`） | `429`（**不带** `Retry-After`） | `request_too_large` / `tokens` |
| 限流 Redis 不可用且 `RATE_LIMIT_FAIL_OPEN=true`（默认） | 正常放行（短退避 + 单协程探测 + 限频告警） | — |
| 限流 Redis 不可用且 `RATE_LIMIT_FAIL_OPEN=false` | `503` | `service_unavailable` / `null` |

- **Token 估算与独立线程池**：优先使用 `tiktoken`（`cl100k_base`，守护线程加载防离线卡死，超时优雅退化为 `ceil(len / 3)` 启发式且仅告警一次）；启发式模式下直接在事件循环内 $O(1)$ 计算零线程切换，`tiktoken` 模式下超过 `TOKENIZER_OFFLOAD_THRESHOLD_CHARS`（默认 `20000`）的长输入与工具定义序列化一并卸载至独立受限线程池（`fluxgate-tok`，与出站 DNS 线程池隔离）。

#### 模型定价缓存、零超扣预冻结与多退少补结算（M4，`DEV_SPEC.md` 6.10.1 ~ 6.10.3）

- **纯整数 `ceil` 微元计费公式**（`core/billing/pricing.py` `calc_token_cost_micros`）：所有金额以整数微元（`1 元 = 1,000,000 微元`）存储与计算，单价单位为每百万 Token 微元数（`input_micros_per_1m` / `output_micros_per_1m`）。全程仅使用 Python 任意精度整数运算，严禁任何浮点数参与：当分子为 `0` 时返回 `0`，否则按 `(prompt_tokens * input_micros_per_1m + completion_tokens * output_micros_per_1m + 999_999) // 1_000_000` 严格向上取整（`ceil`）。
- **模型定价缓存 `PricingCache`（L1 + Pub/Sub 即时失效）**：
  - 进程级 L1 `TTLCache`（容量 `1024`，TTL 复用 `AUTH_L1_TTL_SECONDS`），未配置定价的模型写入 `None` 负哨兵防穿透，同进程并发未命中经 `Singleflight` 合并回源。
  - 管理端 `PUT /admin/pricings/{model_name}` 提交后立即淘汰本进程 L1，并通过 `channel:cache_invalidate` 广播 `{"type":"pricing","model_name":"..."}` 使全实例即时生效（失效序号标记阻止在途旧回源覆盖，Pub/Sub 重连后兜底清空 L1）。
- **严格 Fail-Closed 与预冻结/结算状态机**（`core/billing/quota_manager.py`）：
  - **计费层严禁 Fail-Open**：即使 `RATE_LIMIT_FAIL_OPEN=true`，只要存在可用渠道而模型未配置定价（`503 pricing_not_configured`），或计费 Redis / 冷启动回源 MySQL 不可用（`503 service_unavailable`），网关一律拒绝请求并回滚已占用的限流租约，绝不免费放行。
  - **原子预冻结与冷启动带锁懒加载**：连接上游前按 `effective_max_tokens = (max_tokens ?? pricing.default_max_tokens) * n` 计算最大可能费用 `max_freeze`，经 `quota_prefreeze.lua` 原子扣减 `quota:balance:{tid}` 并登记 `quota:reservation:{internal_request_id}` 与 `quota:inflight_zset`（余额不足返回 `402 insufficient_quota` 并回滚限流租约）。若 `quota:balance:{tid}` 缺失，经进程内 `Singleflight` + `quota:lock:init:{tid}` 读取在途冻结额（`ZRANGE quota:inflight_zset`）、未裁剪 `stream:billing_ledger`（截止 `last-generated-id`）与单次 MySQL `REPEATABLE READ` 快照，调用 `quota_init_balance.lua` 原子初始化热余额与单调不减的充值水位。流式期间伴随任务周期调用 `quota_renew.lua` 续期。
  - **三重幂等多退少补结算**：预冻结成功后同步执行 `lease.handoff_to_settlement()` 将并发槽释放与 TPM 回补所有权移交结算脚本（含 `EVALSHA` 在途取消防孤儿补偿）。流结束/异常/断连在 `asyncio.shield` 保护下执行 `quota_settle.lua`（以 `DEL quota:reservation:{req_id} == 1` 为全部副作用唯一门控，与 `quota_reclaim.lua` 严格互斥）：① 首包前失败 `actual_cost=0`（`usage_source="none"`）全额退款且不写账务流；② 上游返回官方 `usage` 按 `upstream` 计费；③ 首包后断连/断流/缺省 `usage` 按已输出文本 `estimated` 估算计费（超过保留上限的截断部分补计 `ceil(extra / 3)`），所有实际扣费均受 `max_freeze` 二次封顶，原子退回 `max_freeze - actual_cost`、释放并发槽、回补多余预估 TPM，并向 `stream:billing_ledger`（`actual_cost > 0`）与 `stream:request_logs` 追加事件。
- **充值水位防双倍加款与乱序去重**（`storage/redis/balance_sync.py` + `incrby_if_exists.lua`）：管理端 `POST /admin/tenants/{id}/recharges` 提交 MySQL 后调用 `incrby_if_exists.lua` 同步热余额：当 `ledger_id <= quota:recharge_watermark:{tid}` 时直接跳过（该笔充值已包含在懒加载或对账快照中，彻底杜绝双倍加款）；同时以 `quota:recharge_applied:{ledger_id}`（`EX 600`）做单笔幂等去重而不盲目抬高水位，允许并发新充值乱序到达 Redis 时全部准确入账。
- **管理端资金流水游标分页查询**（`api/admin/analytics.py`）：
  - `GET /admin/tenants/{tenant_id}/ledgers`：查询指定租户的资金变动流水（租户不存在返回 `404`），支持可选 `change_type`（`RECHARGE` / `CONSUME` / `ADJUST`）、`cursor`（上一页 `next_cursor`，走 `WHERE id < cursor ORDER BY id DESC`；带 `change_type` 命中 `idx_tenant_type_id`，无 `change_type` 命中 `idx_tenant_id_id`）与 `limit`（默认 `20`，范围 `1..100`），返回 `{items, next_cursor, has_more}`。
  - `GET /admin/ledgers`：全局资金流水游标分页查询，支持可选 `tenant_id`、`change_type`、`cursor`、`limit` 过滤。

#### 加权优先级路由、分布式三态熔断与首包前故障转移（M5，`DEV_SPEC.md` 6.11.1 ~ 6.11.2）

- **优先级分组与组内无放回加权随机（`core/router/load_balancer.py`）**：
  - 单次 JOIN 查询加载所有 `is_enabled=true` 且映射了目标 `logical_model` 的候选渠道后**立即归还 MySQL 会话**（流式透传与重试期间零 DB 连接占用）；无候选渠道返回 `404 model_not_found`。
  - 候选集按 `priority ASC`（数值越小优先级越高）分组，同组内按 `max(weight, 0)` 无放回加权随机生成故障转移序列（同组权重全为 `0` 时自动退化为均匀等权）。
  - **单次预冻结、共享 `Reservation`**：无论首包前跨渠道切换多少次，`Limiter.acquire` 与 `QuotaManager.prefreeze` 均**只执行一次**，结算时统一将最终命中的 `channel_id`（全熔断拦截时为 `None`）与 `fallback_count` 写回同一 `Reservation` 原子结算。
- **分布式三态熔断器（`core/router/circuit_breaker.py` + `cb_acquire.lua` / `cb_record.lua`）**：
  - 状态存储于 `cb:channel:{channel_id}`（Hash）与滑动窗口失败集 `cb:failures:{channel_id}`（ZSET），时间戳统一取自 Lua `redis.call('TIME')` 并带 `epoch` 防跨周期滞后慢请求误伤：
    1. **`CLOSED`**：放行请求；可重试上游失败写入 `CB_WINDOW_SECONDS`（默认 `60s`）滑动窗口，窗口内失败次数达到 `CB_FAILURE_THRESHOLD`（默认 `5`）时原子切换为 `OPEN`。
    2. **`OPEN`**：在 `CB_OPEN_COOLDOWN_SECONDS`（默认 `30s`）冷却期内直接拒绝并跳过该渠道（不消耗重试次数、不递增 `fallback_count`）。
    3. **`HALF_OPEN`**：冷却到期后经 `cb_acquire.lua` 原子授予**全局唯一探测请求**（带探测租约防进程崩溃死锁）；探测成功则重置回 `CLOSED` 并清空失败窗口，可重试失败则重新进入 `OPEN`；若探测遇到客户端 `4xx` 或客户端主动断连，调用 `abort_probe` 释放探测名额且不计失败。
  - **Redis 故障降级**：熔断器作为可用性治理层，当 Redis 超时/不可用时自动转入进程内短退避 + 单协程探测 `fail-open`（按 `CLOSED` 放行并限频告警），绝不阻断健康上游。
- **首包前跨渠道故障转移（`core/router/failover_executor.py`）**：
  - 网关严格在**收到上游首个合法 SSE 数据事件（或完整非流式响应）之后**才向客户端发送 `200` 响应头；此前发生上游 `429`、`5xx`、`401/403/407`、连接/首包超时、网络错误或首事件前协议异常时，在 `ROUTER_MAX_RETRIES`（默认 `2`，即最多 `3` 次真实上游尝试）与总超时预算 `ROUTER_FAILOVER_TIMEOUT_SECONDS`（默认 `30.0s`）内自动切换下一候选渠道重试，每实际切换一次递增 `fallback_count`。
  - 客户端语义错误（其他 `4xx`）、客户端主动断连与全局连接池耗尽（`PoolTimeout`）**不重试、不计入熔断**；首包发出后的中途断流**绝不重试**，沿用脱敏错误事件安全收尾并按已生成内容结算。
  - 当所有候选渠道均处于 `OPEN` 或 `HALF_OPEN` 探测占用而未能发起任何上游请求时，返回 `503 upstream_circuit_open` 并附带整数秒 `Retry-After` 响应头。

#### 首包前错误映射

首包前（尚未向客户端发出 `200`）的失败一律映射为 HTTP 错误响应；错误体使用固定文案，**永不包含**上游原文中的密钥或内部地址。

| 触发场景 / 上游表现 | 客户端收到 | `error.code` |
| :--- | :--- | :--- |
| 租户可用余额不足以预冻结本次请求最大预估费用（`max_freeze`） | `402` | `insufficient_quota` |
| 无可用渠道/模型映射 | `404` | `model_not_found` |
| 存在可用渠道但逻辑模型尚未配置计费单价（严格 fail-closed） | `503` | `pricing_not_configured` |
| 所有候选渠道均处于熔断 `OPEN` 或 `HALF_OPEN` 探测占用 | `503`（带整数秒 `Retry-After >= 1`） | `upstream_circuit_open` |
| 计费层存储故障（Redis 或冷启动回源 MySQL 不可用，不受 `RATE_LIMIT_FAIL_OPEN` 影响，严格 fail-closed） | `503` | `service_unavailable` |
| 上游返回 `429`（重试耗尽后） | `429`（透传纯数字的 `Retry-After`） | `upstream_rate_limited` |
| 上游返回 `401` / `403` / `407`（拒绝的是网关配置的渠道密钥） | `502` | `upstream_error` |
| 上游返回其他 `4xx`（不重试、不计熔断） | 同状态码（错误体清洗） | `upstream_client_error` |
| 上游 `5xx`、连接失败、协议错误（含非 SSE 的 `Content-Type`、空流、首事件为错误对象、首个事件前缓冲超限、非流式非 JSON/过大） | `502` | `upstream_error` |
| 连接/首包超过渠道 `timeout_ms` 或故障转移总超时预算耗尽 | `504` | `upstream_timeout` |
| 上游连接池耗尽（`UPSTREAM_POOL_TIMEOUT_SECONDS`） | `503` | `upstream_unavailable` |

#### 首包后断流语义（SDK 可见的截断）

HTTP `200` 与已发出的数据无法撤回，而官方 SDK 对“缺少 `[DONE]` 的正常 EOF”不会报错，会把被截断的回复当成完整回复。因此上游在首包之后中途断开/停滞（`UPSTREAM_STREAM_READ_TIMEOUT_SECONDS`）/协议错误（超长 SSE 行或事件）时，网关在安全结束客户端流**之前**，先发一个**脱敏**的 SSE 错误事件，**不发 `[DONE]`**，再正常结束响应：

```text
data: {"error":{"message":"The upstream stream was interrupted.","type":"upstream_error","code":"upstream_aborted"}}

```

官方 `openai` SDK 的流迭代会因此抛出 `openai.APIError`（`code == "upstream_aborted"`）。已转发的字节若停在事件中间，网关先补 `\n\n` 使错误事件独立成帧。客户端已断开时不再尝试写错误事件；写错误事件失败不影响收尾。日志（`event=proxy_result`，`outcome=upstream_aborted`/`upstream_error`）、上游连接回收与 `StreamResult` 与此前完全一致。

客户端侧：断开连接 → 上游连接在 ≤1s 内被关闭（`outcome=client_disconnected`）；向客户端写入有写超时（`UPSTREAM_CLIENT_WRITE_TIMEOUT_SECONDS`，默认 60 秒），慢读/半开死连接超时后同样按 `client_disconnected` 收尾并立即释放上游连接。收尾（关闭上游 + 记录结果）在 `asyncio.shield` 保护的独立任务里完成；网关停机时 lifespan **先排空**在途收尾任务，再关闭 upstream client / Redis / MySQL。

#### 出站 SSRF 防护

- 管理端写入渠道时做静态校验，数据面连接时再次校验，**二者复用同一套策略函数**（`core/proxy/url_policy.py`）。
- 出站 `httpx` 客户端使用自定义 `httpcore` 网络后端：连接时自行解析 DNS，对解析出的**每个** IP 校验（任一非法即整体拒绝），再**直接连接已校验的 IP 字面量**（TLS SNI 与 `Host` 仍用原主机名），因此没有 DNS rebinding 竞态。传输层直接继承 `httpx.AsyncBaseTransport` 并自持连接池，不存在“回退到无守卫连接池”的路径。
- 禁止跟随重定向、不读取环境代理、禁止 Unix Socket。
- 任何环境都拒绝链路本地/元数据地址（含 IPv6 内嵌的 IPv4，见上文）；`ALLOW_PRIVATE_UPSTREAM_URLS=false`（`prod` 默认）时再拒绝回环/私网/`localhost` 及 NAT64 前缀本身。

#### 数据面相关配置

| 环境变量 | 默认 | 说明 |
| :--- | :--- | :--- |
| `MAX_CHAT_BODY_BYTES` | `8388608` | `/v1/*` 请求体上限（字节） |
| `UPSTREAM_POOL_MAX_CONNECTIONS` | `1000` | 上游连接池最大连接数（全进程共享） |
| `UPSTREAM_POOL_MAX_KEEPALIVE` | `200` | 最大保活（空闲）连接数 |
| `UPSTREAM_KEEPALIVE_EXPIRY_SECONDS` | `30.0` | 空闲连接过期时间 |
| `UPSTREAM_POOL_TIMEOUT_SECONDS` | `10.0` | 等待空闲连接超时（超时返回 `503`） |
| `UPSTREAM_STREAM_READ_TIMEOUT_SECONDS` | `120.0` | 流式相邻 chunk 的读超时（首包超时由渠道 `timeout_ms` 决定） |
| `UPSTREAM_CLIENT_WRITE_TIMEOUT_SECONDS` | `60.0` | 向客户端写出的写超时 |
| `UPSTREAM_MAX_SSE_LINE_BYTES` | `1048576` | 单条 SSE 行/事件上限；首个数据事件之前的缓冲上限为其 2 倍 |
| `UPSTREAM_MAX_RESPONSE_BYTES` | `16777216` | 非流式上游响应体上限 |

#### 鉴权缓存、多维限流与分词配置（M3）

| 环境变量 | 默认 | 说明 |
| :--- | :--- | :--- |
| `AUTH_L1_TTL_SECONDS` | `5` | 鉴权 L1 进程内缓存 TTL（秒，吊销/停用全实例生效的一致性兜底上界） |
| `AUTH_L1_MAX_ENTRIES` | `10000` | 鉴权 L1 进程内缓存最大条目数 |
| `AUTH_L2_TTL_SECONDS` | `1800` | 鉴权 L2 Redis 缓存基础 TTL（秒） |
| `AUTH_L2_JITTER_SECONDS` | `300` | 鉴权 L2 缓存随机正抖动上限（秒，`>=0`，防缓存雪崩） |
| `AUTH_NULL_TTL_SECONDS` | `60` | 不存在的 API Key 防穿透空值哨兵 `__NULL__` 的 TTL（秒） |
| `AUTH_FILL_LOCK_TTL_SECONDS` | `5` | 鉴权回源防击穿 Redis 短租约互斥锁 TTL（秒） |
| `AUTH_TOMBSTONE_TTL_SECONDS` | `60` | 鉴权失效防旧值回填墓碑 Key 的 TTL（秒） |
| `CONCURRENCY_LEASE_TTL_SECONDS` | `120` | 租户并发活跃流租约过期时间（秒，进程被强杀后的自愈上界） |
| `CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS` | `30` | 流式期间并发租约续租间隔（秒，必须严格小于 `CONCURRENCY_LEASE_TTL_SECONDS / 2`） |
| `RATE_LIMIT_DEFAULT_MAX_TOKENS` | `1024` | 请求未显式传 `max_tokens` 时用于限流预估的默认最大输出 Token 数（上限 `1000000`） |
| `RATE_LIMIT_FAIL_OPEN` | `true` | 限流 Redis 后端不可用时的策略（`true` 放行并限频告警，`false` 返回 `503`） |
| `TOKENIZER_OFFLOAD_THRESHOLD_CHARS` | `20000` | 输入字符数超过该阈值时将分词估算放入线程池，避免阻塞事件循环 |

以上变量均已写入 `.env.example` 与 `docker-compose.yml` 的 `gateway` 环境（有测试保证三处同步）。

### 6. 异步账务消费、请求日志批写与对账回收 Worker（M4 ~ M5）

独立后台进程 `python -m fluxgate.workers` 并发运行异步账务消费者（`BillingConsumer`）、请求日志攒批落库器（`LogBatchWriter`）与对账回收器（`Reconciler`），为账务流与日志流各自创建互不抢占的独立 `BlockingConnectionPool` 阻塞读连接池，与数据面协同保障 `DEV_SPEC.md` 第 1.3 节核心资金不变式并削峰写入调用审计日志：

`MySQL.balance − Σ(Stream 中未落库的消费) = Redis.balance + Σ(在途 reservation 的冻结额)`

#### 启动方式

```powershell
# 本地启动（需先启动 MySQL 8.0 与 Redis 7 并完成 alembic upgrade head）
python -m fluxgate.workers

# 或通过 Docker Compose 启动（app profile，带就绪文件健康检查与优雅停机）
docker compose --profile app up -d --wait workers
```

进程捕获 `SIGINT` / `SIGTERM`（Windows 额外兼容 `SIGBREAK`）后触发优雅停机：等待当前在途单批账务事务、日志残余缓冲刷盘与对账轮次完成后，再有序释放全部 Redis 与 MySQL 连接池。

#### 核心机制（`DEV_SPEC.md` 6.10.3 ~ 6.11.4）

- **异步账务落库与防死锁幂等（`workers/billing_consumer.py` + `repositories/billing_sink.py`）**：
  - 消费者组固定为 `fluxgate_billing`（`XGROUP CREATE stream:billing_ledger fluxgate_billing 0 MKSTREAM` 幂等初始化）。启动时立即扫空超期 Pending 消息，运行期每隔 `BILLING_AUTOCLAIM_INTERVAL_SECONDS` 执行 `XAUTOCLAIM`（空闲阈值 `BILLING_CLAIM_IDLE_MS`）接管崩溃消费者遗留消息。
  - 严格对齐 M1 充值的 InnoDB 加锁顺序：只读快速路径核查 `quota_ledgers.uk_request_id` → `UPDATE tenants SET balance_micros = balance_micros - :amount WHERE id = :tid`（排他行锁）→ 同事务读取扣减后余额 → `INSERT quota_ledgers(change_type='CONSUME', ...)`；若并发竞态撞击 `uk_request_id`（MySQL `1062`），立即完整 `ROLLBACK` 撤销刚才的 `UPDATE` 并 `XACK`，杜绝死锁与重复扣款。
  - **死信隔离与精确裁剪**：字段畸形、租户不存在等毒丸消息立即转入 `stream:billing_dlq` 并 `XACK`；瞬时数据库故障结合 `XPENDING` 投递计数与本地重试计数，达到 `BILLING_MAX_DELIVERIES` 后路由至 `stream:billing_dlq`（携带原始字段与 `original_stream_id`、`deliveries`、`error_reason`、`failed_at_ms`，输出 `event=billing_dlq_routed`）。定期通过 `XINFO GROUPS` 与 `XPENDING` 计算安全裁剪边界执行精确 `XTRIM stream:billing_ledger MINID = <min_safe_id>`（严禁 `MAXLEN ~`），确保未消费与未 ACK 消息零丢失。
- **请求审计日志异步攒批落库（`workers/log_batch_writer.py` + `repositories/request_logs.py`）**：
  - 消费 `stream:request_logs`，消费者组固定为 `fluxgate_request_logs`（`XGROUP CREATE stream:request_logs fluxgate_request_logs 0 MKSTREAM`）。启动时及运行期每隔 `LOG_WRITER_AUTOCLAIM_INTERVAL_SECONDS` 执行完整游标循环的 `XAUTOCLAIM`（空闲阈值 `LOG_WRITER_CLAIM_IDLE_MS`，不在前段空页提前终止，确保 PEL 尾部孤儿消息 100% 接管）。
  - **双阈值攒批与单条多值 `Bulk Insert`**：内存缓冲条数达到 `LOG_WRITER_BATCH_SIZE`（默认 `200`）**或**距首条入队达到 `LOG_WRITER_FLUSH_INTERVAL_MS`（默认 `1000ms`）时，动态构造单条多值 `INSERT INTO request_logs (...) VALUES (...), ...` 批量落库并在事务 `commit()` 后一次性 `XACK`（`XREADGROUP` 动态调整 `COUNT` 与剩余 `BLOCK` 毫秒数）。收到停机信号退出前强制将缓冲内残余日志刷盘并 `XACK`。
  - **17 字段精确映射、毒丸隔离与尽力而为容错**：严格将 `quota_settle.lua` 的 17 个字段映射为 `request_logs` 表 15 个非自增列（剔除 `internal_request_id`/`outcome`、空串转 `NULL`、`is_stream == "1"` 严格布尔转换、`INT` 溢出钳制、`created_at_ms` UTC 微秒还原）；同批混入的单条畸形毒丸消息在解析阶段单独剔除、输出脱敏 `WARNING`（`event=log_message_malformed`）并立即 `XACK`，绝不连累同批其余合法日志；瞬时 MySQL 异常保留在 PEL 待重试，达到 `LOG_WRITER_MAX_DELIVERIES`（默认 `3`）仍失败时输出 `WARNING`（`event=log_batch_dropped`）并 `XACK` 释放队列。
- **僵尸预占回收、无锁乐观 CAS 对账与跨进程指标桥接（`workers/reconciler.py` + `quota_reclaim.lua` + `quota_repair_balance.lua`）**：
  - 依托分布式互斥锁 `quota:lock:reconciler`（长批次自动续租 + 本地单调时钟截止线监控，锁丢失立即中止当轮剩余操作）保证全局单实例执行。
  - **阶段 1（僵尸预占回收，D5 全额退款）**：扫描 `quota:inflight_zset` 超期项，由 `quota_reclaim.lua` 二次校验未续租且 `reservation` 仍存在后，原子删除凭证、清理并发槽、全额退回 `max_freeze` 并按桶 `cap` 封顶回补 TPM，输出 `event=reconciler_reclaim`。
  - **阶段 2（1.3 不变式批量初筛与 CAS 修复）**：每轮一次性读取全局 `quota:balance:*`、`ZRANGE quota:inflight_zset 0 -1` 与 `stream:billing_ledger` 快照，结合 MySQL `REPEATABLE READ` 批量快照（含自动发现有正余额或充值历史的活跃租户，健康租户免去慢 `RECHARGE` 水位聚合查询）；**仅对检测到漂移或 `quota:balance:{tid}` 缺失的租户**采集单租户精确指纹并调用 `quota_repair_balance.lua` 在指纹未变前提下原子覆盖 `quota:balance:{tid}`、按单调不减推进 `quota:recharge_watermark:{tid}`（并发穿插时放弃覆盖并最多重试 3 次），输出 `event=reconciler_drift_repaired`。
  - **跨进程对账指标桥接**：每轮 `run_once()` 结束释放锁前以 best-effort 更新 Redis Hash `metrics:reconciler`（`HINCRBY` 累加 `reclaimed_total`、`drift_detected_total`、`drift_repaired_total`；`HSET` 写入 `last_max_abs_drift_micros` 与 `last_run_timestamp_ms`），供网关进程 `/metrics` 实时采集暴露。

#### 异步账务与对账配置（M4）

| 环境变量 | 默认 | 说明 |
| :--- | :--- | :--- |
| `QUOTA_RESERVATION_TTL_SECONDS` | `600` | 额度预冻结凭证在 `quota:inflight_zset` 中的超期回收阈值（秒） |
| `BILLING_STREAM_BATCH_SIZE` | `50` | 账务消费者单次 `XREADGROUP` / `XAUTOCLAIM` 最大批量大小（`1..1000`） |
| `BILLING_BLOCK_MS` | `2000` | 账务消费者 `XREADGROUP` 阻塞等待新消息毫秒数（`50..60000`） |
| `BILLING_CLAIM_IDLE_MS` | `60000` | Pending 消息允许被 `XAUTOCLAIM` 接管的最小空闲毫秒数（`100..3600000`） |
| `BILLING_AUTOCLAIM_INTERVAL_SECONDS` | `30` | 账务消费者运行期定期执行 `XAUTOCLAIM` 的间隔（秒） |
| `BILLING_MAX_DELIVERIES` | `5` | 账务消息最大投递/重试次数（`1..100`），达到后路由至 `stream:billing_dlq` |
| `RECONCILER_INTERVAL_SECONDS` | `60` | 对账与僵尸预占回收器定时执行间隔（秒） |

以上变量均已同步写入 `.env.example` 与 `docker-compose.yml` 的 `gateway` / `workers` 环境。

### 7. 加权路由、分布式三态熔断与请求日志批写配置（M5）

| 环境变量 | 默认 | 说明 |
| :--- | :--- | :--- |
| `CB_WINDOW_SECONDS` | `60` | 分布式三态熔断器 `CLOSED` 态失败计数滑动窗口时长（秒） |
| `CB_FAILURE_THRESHOLD` | `5` | 滑动窗口内触发 `OPEN` 熔断的失败次数阈值（`1..10000`） |
| `CB_OPEN_COOLDOWN_SECONDS` | `30` | 熔断器 `OPEN` 态冷却时长（秒），到期后进入 `HALF_OPEN` 单探测 |
| `ROUTER_MAX_RETRIES` | `2` | 首包前跨渠道故障转移最大重试次数（`0..10`，`0` 表示禁用故障转移重试） |
| `ROUTER_FAILOVER_TIMEOUT_SECONDS` | `30.0` | 单次请求首包前跨渠道故障转移总超时预算（秒，`>0` 且 `<=3600.0`） |
| `LOG_WRITER_BATCH_SIZE` | `200` | 请求日志批写 Worker 单批攒批条数上限（`1..2000`） |
| `LOG_WRITER_FLUSH_INTERVAL_MS` | `1000` | 请求日志批写 Worker 内存缓冲最大刷盘间隔（毫秒，`50..60000`） |
| `LOG_WRITER_CLAIM_IDLE_MS` | `60000` | 请求日志 Pending 消息允许被 `XAUTOCLAIM` 接管的最小空闲毫秒数（`100..3600000`） |
| `LOG_WRITER_AUTOCLAIM_INTERVAL_SECONDS` | `30` | 请求日志批写 Worker 运行期定期执行 `XAUTOCLAIM` 的间隔（秒） |
| `LOG_WRITER_MAX_DELIVERIES` | `3` | 请求日志批次最大投递/重试次数（`1..100`），超过后告警丢弃并 `XACK` |

以上变量均已同步写入 `.env.example` 与 `docker-compose.yml` 的 `gateway` / `workers` 环境。

### 8. 管理端审计日志、用量统计报表与 Prometheus `/metrics` 可观测（M5）

#### 管理端请求审计日志与按天/按模型统计报表（`api/admin/analytics.py`，`DEV_SPEC.md` 6.11.3）

所有管理端分析接口均受 `AdminAPIRoute` 管理员 Bearer Token 鉴权保护：

| 接口 | 说明 |
| :--- | :--- |
| `GET /admin/tenants/{tenant_id}/ledgers` · `GET /admin/ledgers` | 指定租户（不存在返 `404`）或全局资金变动流水游标分页查询（`WHERE id < cursor ORDER BY id DESC`；租户账单分页带 `change_type` 命中 `idx_tenant_type_id`，无 `change_type` 命中 `idx_tenant_id_id`） |
| `GET /admin/tenants/{tenant_id}/request-logs` · `GET /admin/request-logs` | 指定租户（不存在返 `404`）或全局请求调用审计日志游标分页查询，支持 `tenant_id`、`model`（二进制大小写敏感）、`status_code`（`100..599`）、`start_time` / `end_time`（UTC ISO8601，起止倒置返 `422`）、`cursor` 与 `limit`（`1..100`）；租户请求日志游标分页无时间条件命中 `idx_reqlog_tenant_id_id` |
| `GET /admin/tenants/{tenant_id}/analytics/usage` · `GET /admin/analytics/usage` | 按 `(UTC 自然日, model)` 聚合统计报表，支持 `tenant_id`、`model`、`start_date` / `end_date`（`YYYY-MM-DD` UTC，含；倒置返 `422`）。内部将日期区间转写为半开区间 `[start_dt, end_next_day_dt)`（不在 `WHERE` 对列套 `DATE()`），指定 `tenant_id` 命中 `idx_tenant_created` 范围扫描、全局跨租户命中 `idx_reqlog_created_model` 范围扫描，返回分桶 `items`（总请求、成功/错误/故障转移请求数、输入/输出 Token、总消费微元、平均延迟、可空平均 TTFT）与全局汇总 `summary` |

#### 运维探针与 Prometheus `/metrics` 指标（`api/ops.py`，`DEV_SPEC.md` 6.11.4）

- `GET /healthz`：进程存活探针。
- `GET /readyz`：依赖就绪探针（并发探测 MySQL `SELECT 1` 与 Redis `PING`）。
- `GET /metrics`：标准 Prometheus 文本指标端点，严格遵守**低基数标签原则**（绝不将 `request_id`、`api_key_id`、`tenant_id` 或未匹配原始路径写入 Label）：
  - **进程内实时指标**：`fluxgate_http_requests_total{method,route,status}`、`fluxgate_http_request_duration_seconds{method,route}`、`fluxgate_proxy_requests_total{model,channel_id,outcome,status}`、`fluxgate_proxy_ttft_seconds{model,channel_id}`、`fluxgate_router_failover_total{model,from_channel_id,reason}`、`fluxgate_circuit_breaker_transitions_total{channel_id,to_state}`、`fluxgate_ratelimit_rejected_total{dimension}`、`fluxgate_quota_rejected_total{reason}`。
  - **Redis 实时抓取与跨进程对账指标**（`1s` 超时尽力采集，Redis 故障时置 `fluxgate_redis_scrape_up=0` 仍正常返回 `200`）：Stream 积压与 Pending 条数（`fluxgate_stream_backlog_entries`、`fluxgate_stream_pending_entries`）、熔断器当前状态（`fluxgate_circuit_breaker_state`）以及由 `metrics:reconciler` 桥接的对账累计回收/漂移发现/漂移修复与最大偏差指标（`fluxgate_reconciler_*`）。

### 9. 快速初始化演示环境与 Locust 压测（M6）

项目内置完整的控制面初始化造数工具、Locust 混合流式压测套件、一键全链路实测运行器与 MySQL 8.0 慢 SQL `EXPLAIN ANALYZE` 审计工具（详见 [压测与 SQL 调优实测报告 (docs/BENCHMARK_REPORT.md)](./docs/BENCHMARK_REPORT.md)）。

#### 一键初始化演示环境与交互式 / 无头 Locust 压测

```powershell
$env:PYTHONPATH = "$PWD\src;$PWD"

# 1. 通过管理端 API 一键初始化模型定价、主/备 Mock 渠道映射、租户充值与 API Key（控制台默认脱敏展示）
python scripts/seed_demo.py `
  --gateway-url http://127.0.0.1:8000 `
  --primary-upstream-url http://127.0.0.1:8001 `
  --tenants 4 `
  --balance-micros 500000000 `
  --output-json benchmarks/results/demo_seed.json

# 2A. 启动 Locust Web UI（默认 http://127.0.0.1:8089，70% SSE 流式 + 25% 同步 JSON + 5% /v1/models）
$env:BENCH_SEED_FILE = "benchmarks/results/demo_seed.json"
locust -f benchmarks/locustfile.py --host http://127.0.0.1:8000

# 2B. 或以 Headless 模式执行命令行并发压测（独立统计 SSE 首包延迟 chat_sse_ttft）
python -m locust -f benchmarks/locustfile.py --headless `
  --host http://127.0.0.1:8000 -u 50 -r 50 --run-time 12s
```

#### 一键复现全套实测矩阵与慢 SQL `EXPLAIN ANALYZE` 审计

> **非空库/Redis 安全门禁说明**：`explain_audit.py` 与 `run_benchmark.py` 默认均会检查 MySQL 7 张业务表（`run_benchmark.py` 同时检查 Redis 业务前缀 `auth:`/`quota:`/`stream:`/`rl:`/`conc:`/`cb:` 等）是否为空；若检测到已有数据且未显式传入 `--force-clean`，脚本会立即拒绝执行且绝不清空既有数据。推荐在独立空的测试容器上运行，或确认可清空后显式附加 `--force-clean`。

```powershell
# 在已启动独立空的 MySQL 8.0 + Redis 7 并执行 alembic upgrade head 的环境下：
conda activate fluxgate
$env:PYTHONPATH = "$PWD\src;$PWD"

# 实测 A：60,000+ 行多租户倾斜数据集下对比 0002 与 0003 复合索引的 EXPLAIN / EXPLAIN ANALYZE
python scripts/explain_audit.py --rows 60000 --output benchmarks/results/explain_audit.json

# 实测 B：自动拉起隔离网关 + 后台三 Worker + 主备 Mock 上游，运行四大实测套件并自动清理测试数据
# （传 --quick 可在约 10~15s 内完成快速冒烟验证；非空测试库需显式附加 --force-clean）
python scripts/run_benchmark.py --output benchmarks/results/latest_benchmark.json
```

#### 本机全规模真实实测亮点摘要

> 硬件与运行基准：`Intel Core i7-13700H`（14C/20T, 16 GB RAM）· `Windows 11` + `Docker Desktop 29.9.3` · 单进程 `Uvicorn` 网关 + 独立后台 `workers` 进程 + 双 `mock_upstream`（`first_token_delay_ms=5`）· `Python 3.12.16` · `MySQL 8.0.46` · `Redis 7.4.12` · `Locust 2.47.0`。完整原始数据见 [`benchmarks/results/latest_benchmark.json`](./benchmarks/results/latest_benchmark.json) 与 [`benchmarks/results/explain_audit.json`](./benchmarks/results/explain_audit.json)。

| 实测维度 | 实测场景与负载配置 | 核心真实指标结果 |
| :--- | :--- | :--- |
| **混合负载稳态吞吐** | Locust `20 / 50 / 100` 并发阶梯（70% SSE 流式 + 25% 同步 + 5% `/v1/models`，零等待） | `20u` 达单进程峰值 **`125.697 QPS`**（整体 P50 `158.169ms`、P95 `197.341ms`、P99 `216.661ms`；`chat_sse_ttft` P50 `160.0ms`、P95 `200.0ms`、P99 `210.0ms`）；全阶梯累计 `3,750` 次 HTTP 请求**错误率 `0.00%`**，`3,829` 笔代理对话异步排空 **100% 零丢账** |
| **多维原子限流精准度** | RPM（限 `20` 发 `50`）、TPM（桶容 `339` 发 `10×113`）、并发流租约（限 `4` 发 `16` SSE） | RPM **`20` 放行 / `30` 拦截 (`429`)**、TPM **`3` 放行 / `7` 拦截 (`429`)**、并发流 **`4` 放行 / `12` 拦截 (`429`)**，三维拦截准确率均 **`100.0%`**，流结束后 `ZCARD conc:tenant == 0` 零租约泄漏 |
| **紧预算“零超扣”证明** | `5` 租户（初始各 `1,177` 微元，单次 `max_freeze=290` 微元）并发抢购 `150` 混合请求 | `30` 成功 (`200`) / `120` 拦截 (`402 insufficient_quota`)；`10ms` 高频在途采样 `383` 次最低热余额 **`7` 微元（负值次数 `0`）**；落库后 `MySQL.balance == Redis.balance == 277`，三方账实偏差 **`0` 微元**，`Reconciler` 巡检 `12` 活跃租户漂移数 **`0`** |
| **无感故障转移与熔断自愈** | 主渠道注入 `100% HTTP 500`（阈值 `5`、冷却 `3s`）及恢复后 `20` 并发冲击 `HALF_OPEN` | 故障期 `25/25` 与恢复期 `20/20` **客户端成功率 `100.0%`**；前 `5` 笔首包前切备（`fallback_count=1`）触发 `OPEN` 后主渠道零流量（后 `20` 笔 `fallback_count=0`）；冷却到期 `20` 并发下**严格仅放行 `1` 个探测请求**恢复 `CLOSED` |
| **慢 SQL 复合索引调优** | `60,001` 行 `quota_ledgers` + `60,050` 行 `request_logs`（`0002` vs `0003` `EXPLAIN ANALYZE`） | Q1 充值水位点查 `28.1000ms → 0.0068ms`（**`4,114.20x`**，覆盖索引 `rows=1`）；Q2 按类型账单分页 `14.1000ms → 0.0102ms`（**`1,382.35x`**）；Q3 低频租户日志分页 `0.0608ms → 0.0335ms`（**`1.81x`**，消除 `Using filesort`）；Q4 跨租户聚合 `12.3000ms → 3.7100ms`（**`3.32x`**，扫描行降 `93.33%`） |

### 10. 与下游 `MODULAR-RAG-MCP-SERVER` 零侵入 YAML 闭环联调（M7）

项目内置面向下游可插拔 RAG 系统 `MODULAR-RAG-MCP-SERVER` 的标准脱敏配置模板 [`examples/rag_mcp/settings.fluxgate.yaml`](./examples/rag_mcp/settings.fluxgate.yaml) 与一键闭环演示运行器 [`scripts/demo_rag_mcp.py`](./scripts/demo_rag_mcp.py)（详见 [M7 上下游 RAG-MCP 闭环联调指南 (docs/M7_RAG_MCP_INTEGRATION.md)](./docs/M7_RAG_MCP_INTEGRATION.md)）：

- **100% 零代码侵入与只读安全隔离**：仅通过外部 YAML 将 `llm.provider: "openai"`、`llm.base_url: "http://127.0.0.1:18000/v1"`、`llm.api_key: "fg-..."` 与 `rerank.provider: "llm"` 指向 FluxGate；`demo_rag_mcp.py` 全程在 `tempfile.TemporaryDirectory()` 内生成运行时 YAML、重定向 `observability.trace_file` 与 `vector_store.persist_directory` 并启用 `-B` 零字节码调用，确保对下游仓库目录树零新建、零修改。
- **四大上下游协同验证场景**（本地自动探测真实 `RAG_MCP` 环境执行 `real_modular_rag_mcp`，CI 无下游仓库时自动切换协议等价的 `standalone_yaml_client`）：
  1. **YAML 零代码对话接入**：`load_settings(runtime_yaml)` → `LLMFactory.create(settings).chat(...)` 返回补全内容与精确 `usage`；
  2. **知识摄取并发链路（C5 + C6）**：`ChunkRefiner`（`ThreadPoolExecutor` 多线程并发润色）与 `MetadataEnricher`（结构化 `Title` / `Summary` / `Tags` 抽取）经 FluxGate 完成并发调用与预冻结结算；
  3. **查询重排容灾（B7.7 × M5 故障转移）**：主渠道注入 `HTTP 500` 期间运行 `LLMReranker.rerank(...)`，FluxGate 在首包前共享同一 `Reservation` 无感切换备用渠道返回合法 JSON 评分数组，使下游重排零报错成功且准确记录 `fallback_count >= 1`；
  4. **紧配额 `402` 零透支拦截 × 下游优雅降级 + 第 1.3 节账实核验**：仅充值 `1` 微元的受限租户触发 FluxGate `402 insufficient_quota`（上游零泄漏），`ChunkRefiner` 自动捕获 `OpenAILLMError` 优雅回退至规则清理（`refined_by == "rule"`），最后排空后台 Worker 并联合 `/admin/tenants/{id}/ledgers`、`/request-logs`、`/analytics/usage`、`/metrics` 与 `Reconciler` 100% 验证账实零偏差。
- **本机真实双项目闭环实测结论**（详见 [`benchmarks/results/m7_rag_mcp_demo.json`](./benchmarks/results/m7_rag_mcp_demo.json)）：在 `FluxGate Python 3.12.16` × `RAG_MCP Python 3.10.20` + `MySQL 8.0.46` + `Redis 7.4.12` 真实闭环（`driver_mode="real_modular_rag_mcp"`，总耗时 `14.336s`）下，主租户 `7` 笔 LLM 调用（含 `LLMReranker` 主渠道 `500` 首包前无感切备 `1` 笔）精准扣费 `281` 微元（期末 `MySQL == Redis == 99,999,719` 微元），紧配额租户 `3` 次 `402` 零泄漏拦截并 100% 回退 `refined_by="rule"`（期末余额保持 `1` 微元），`Reconciler` 核验 `reclaimed=0`、`drift=0`、第 `1.3` 节资金不变式最大偏差 **`0` 微元**，且下游仓库 `677` 个文件零变动。

```powershell
# 在已启动空的 MySQL 8.0 + Redis 7 并执行 alembic upgrade head 的环境下：
$env:PYTHONPATH = "$PWD\src;$PWD"
python scripts/demo_rag_mcp.py --output benchmarks/results/m7_rag_mcp_demo.json
```

---

## 代码检查与测试

激活 `fluxgate` Conda 环境后执行：

```powershell
conda activate fluxgate

# 代码风格与格式检查
python -m ruff check .
python -m ruff format --check .

# 静态类型检查（strict 模式，自动覆盖 src / tests / mock_upstream / benchmarks / scripts）
python -m mypy

# 运行单元测试（无需启动 Docker 依赖）
python -m pytest -m "not integration and not e2e"

# 运行集成与端到端测试（需先通过 dev_up.ps1 启动真实 MySQL 8.0 与 Redis 7；含官方 openai SDK 联调）
python -m pytest -m "integration or e2e"
```

> **集成测试约定**：会话开始时自动 `alembic upgrade head`，用例间只按表 `DELETE` 业务数据、只清理测试使用的 Redis Key 前缀（`auth:`/`rl:`/`conc:`/`quota:`/`cb:`/`metrics:`/`stream:`/`channel:`/`test:`，不执行 `flushdb`），**不会**在结束时 `downgrade base`——跑完后本地库仍在 head 可直接启动网关；仅 `test_storage_and_migrations.py` 的迁移专项测试会回退/重建，并在结束后恢复到 head。连接串取自 `MYSQL_DSN` / `REDIS_URL`（CI 的 `integration` 作业使用 `services` 启动的 `mysql:8.0` 与 `redis:7`）。

---

## 文档导航

- [开发规格说明书 (DEV_SPEC.md)](./DEV_SPEC.md)
- [系统架构全景设计文档 (docs/ARCHITECTURE.md)](./docs/ARCHITECTURE.md)
- [全链路性能实测与慢 SQL 调优报告 (docs/BENCHMARK_REPORT.md)](./docs/BENCHMARK_REPORT.md)
- [M7 与 MODULAR-RAG-MCP-SERVER 零侵入闭环联调指南 (docs/M7_RAG_MCP_INTEGRATION.md)](./docs/M7_RAG_MCP_INTEGRATION.md)
