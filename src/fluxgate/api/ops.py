"""运维探针路由：``/healthz`` 存活探针、``/readyz`` 就绪探针与 ``/metrics`` 指标暴露
（对应 DEV_SPEC 第 5、6.5、6.11.4 章）。
"""

import inspect
import logging

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from fluxgate.core.observability.metrics import render_prometheus_metrics, scrape_redis_metrics
from fluxgate.errors import build_error_payload

logger = logging.getLogger(__name__)

router = APIRouter(tags=["ops"])


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    """存活探针端点（不依赖任何外部存储服务）。"""
    return {"status": "ok"}


@router.get("/readyz", response_model=None)
async def readyz(request: Request) -> JSONResponse:
    """就绪探针端点：检查 MySQL SELECT 1 与 Redis PING，任一失败返回 503。"""
    mysql_ok = False
    redis_ok = False

    engine: object = getattr(request.app.state, "mysql_engine", None)
    if isinstance(engine, AsyncEngine):
        try:
            async with engine.connect() as conn:
                val = (await conn.execute(text("SELECT 1"))).scalar()
                mysql_ok = val == 1
        except Exception:
            logger.warning("MySQL readiness check failed", exc_info=True)

    redis_client: object = getattr(request.app.state, "redis", None)
    if isinstance(redis_client, Redis):
        try:
            ping_res = redis_client.ping()
            pong = await ping_res if inspect.isawaitable(ping_res) else bool(ping_res)
            redis_ok = bool(pong)
        except Exception:
            logger.warning("Redis readiness check failed", exc_info=True)

    checks = {
        "mysql": "ok" if mysql_ok else "unavailable",
        "redis": "ok" if redis_ok else "unavailable",
    }
    if mysql_ok and redis_ok:
        return JSONResponse(status_code=200, content={"status": "ok", "checks": checks})

    return JSONResponse(
        status_code=503,
        content={
            **build_error_payload(
                "Service dependencies are not ready",
                error_type="service_unavailable",
                code="dependency_unavailable",
                param=None,
            ),
            "status": "unavailable",
            "checks": checks,
        },
    )


async def metrics(request: Request) -> Response:
    """Prometheus 指标端点（无需鉴权；Redis 故障时置 ``fluxgate_redis_scrape_up=0`` 返 200）。"""
    redis_client: object = getattr(request.app.state, "redis", None)
    await scrape_redis_metrics(redis_client, timeout_s=1.0)
    payload, content_type = render_prometheus_metrics()
    return Response(content=payload, media_type=content_type)


router.add_route("/metrics", metrics, methods=["GET"], include_in_schema=False)


__all__ = ["router"]
