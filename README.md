# FluxGate

**FluxGate** 是基于 Python 3.12（`FastAPI` + `MySQL 8.0` + `Redis 7`）构建的**高并发大模型统一 API 网关与流式计费调度系统**。

核心设计涵盖兼容 OpenAI Chat Completions 的同步/SSE 流式代理、多级缓存鉴权、多维原子限流（RPM / TPM / 并发租约）、基于 Redis + Lua 的零超扣预冻结与多退少补结算、Redis Stream 异步落库与对账兜底，以及分布式熔断与首包前故障转移。完整架构、数据模型与里程碑规划请参阅 [DEV_SPEC.md](./DEV_SPEC.md)。

---

## 环境要求

- **Python**：3.12（推荐使用 Anaconda 环境 `fluxgate`，路径 `H:\Anaconda\envs\fluxgate`，固定 `>=3.12,<3.13`）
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
> - 渠道 `base_url` 的 SSRF 静态防护：任何环境拒绝链路本地/云元数据 IP 字面量（`169.254.0.0/16`、`fe80::/10`）、歧义数字主机与含 `..` 的路径；`ALLOW_PRIVATE_UPSTREAM_URLS`（`dev`/`test` 默认 `true`，`prod` 默认 `false`）为 `false` 时还会拒绝回环/私网/`localhost`。DNS 解析后的二次校验由 M2 出站层负责。
> - 请求体大小限制：纯 ASGI 中间件同时检查 `Content-Length` 并对流式分块累计计数，超过 `MAX_REQUEST_BODY_BYTES`（默认 1 MiB）返回 `413`（OpenAI 兼容错误体）。应用关闭了尾斜杠重定向（`/admin/tenants/` 不再 `307`）。
> - `docker-compose.yml` 的 `gateway` / `workers` 透传 `APP_ENV`（默认 `dev`）、连接池与 TTL 变量；`ADMIN_BOOTSTRAP_TOKEN` / `FERNET_KEY` **没有回退值**（留空时 dev 下 `/admin/*` 一律 401），请在 `.env` 或环境中显式提供。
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

---

## 代码检查与测试

在 `fluxgate` Conda 环境下（或直接通过 `H:\Anaconda\envs\fluxgate\python.exe -m ...` 调用）：

```powershell
# 代码风格与格式检查
ruff check .
ruff format --check .

# 静态类型检查（strict 模式）
mypy src tests

# 运行单元测试（无需启动 Docker 依赖）
pytest -m "not integration and not e2e"

# 运行集成测试（需先通过 dev_up.ps1 启动真实 MySQL 8.0 与 Redis 7）
pytest -m integration
```

> **集成测试约定**：会话开始时自动 `alembic upgrade head`，用例间只按表 `DELETE` 业务数据、只清理测试使用的 Redis Key 前缀（`quota:`/`auth:`/`channel:`/`test:`，不执行 `flushdb`），**不会**在结束时 `downgrade base`——跑完后本地库仍在 head 可直接启动网关；仅 `test_storage_and_migrations.py` 的迁移专项测试会回退/重建，并在结束后恢复到 head。连接串取自 `MYSQL_DSN` / `REDIS_URL`（CI 的 `integration` 作业使用 `services` 启动的 `mysql:8.0` 与 `redis:7`）。

---

## 文档导航

- [开发规格说明书 (DEV_SPEC.md)](./DEV_SPEC.md)
