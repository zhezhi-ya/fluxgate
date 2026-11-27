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

### 2. 启动基础存储依赖（MySQL 8.0 + Redis 7）

```powershell
docker compose up -d mysql redis
# 或使用辅助脚本（自动等待健康检查通过）：
powershell -ExecutionPolicy Bypass -File .\scripts\dev_up.ps1
```

停止依赖可使用：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\dev_down.ps1
```

### 3. 启动网关服务

```powershell
# 在已激活的 conda 环境 fluxgate 中运行：
uvicorn fluxgate.main:app --reload --host 127.0.0.1 --port 8000
```

验证存活探针：

```powershell
curl http://127.0.0.1:8000/healthz
# {"status":"ok"}
```

---

## 代码检查与测试

在 `fluxgate` Conda 环境下（或直接通过 `H:\Anaconda\envs\fluxgate\Scripts\` 调用）：

```powershell
# 代码风格与格式检查
ruff check .
ruff format --check .

# 静态类型检查
mypy src

# 运行单元测试（无需启动 Docker 依赖）
pytest -m "not integration and not e2e"
```

---

## 文档导航

- [开发规格说明书 (DEV_SPEC.md)](./DEV_SPEC.md)
