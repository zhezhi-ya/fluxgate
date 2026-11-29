"""数据面 API Key 鉴权（DEV_SPEC 6.1、6.8、6.9.1；M3 内部走 L1/L2 多级缓存，对外契约不变）。

对外契约（M3 只替换内部实现，签名保持稳定）::

    await KeyAuthenticator(session_factory).authenticate(raw_key) -> AuthContext

``KeyAuthenticator`` 是**进程级单例**：由 ``main.lifespan`` 创建并挂在
``app.state.key_authenticator``，``api/deps.get_auth_context`` 复用它（M3 的 L1 ``TTLCache`` /
``Singleflight`` / Pub/Sub 失效监听都挂在这个实例上，每请求新建实例会让它们全部失效）。
``AuthContext`` 含租户并发上限 ``concurrency_limit``，
与鉴权同一次查询（``api_keys JOIN tenants``）取出。

错误码（OpenAI 兼容错误体，由 ``errors.py`` 统一渲染）：

- 缺失 / 格式错误 / 未知 / 已吊销（``is_active=false``）→ 401 ``invalid_api_key``（消息完全相同，
  不泄露 Key 是否存在）；
- 已过期 → 401 ``api_key_expired``；
- 租户 ``status!=active``（或租户记录缺失）→ 403 ``tenant_suspended`` / 401 ``invalid_api_key``。

鉴权用**独立短会话**：查询完成立即归还 MySQL 连接，绝不在整个流式响应期间占用连接。
"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.core.auth.auth_cache import AuthCache, KeyFact, TenantFact
from fluxgate.core.auth.key_hasher import API_KEY_PREFIX_TAG, hash_api_key
from fluxgate.errors import (
    AuthenticationError,
    PermissionDeniedError,
    ServiceUnavailableError,
)
from fluxgate.storage.mysql.models import ApiKey, Tenant, TenantStatus

logger = logging.getLogger(__name__)

# 明文 Key 为 "fg-" + token_urlsafe(32)（约 46 字符）；超长直接拒绝，避免对巨大头做哈希
MAX_RAW_KEY_LENGTH = 256
_INVALID_KEY_MESSAGE = "Incorrect API key provided"


@dataclass(slots=True, frozen=True)
class AuthContext:
    """鉴权通过后的调用方身份与限额（供 M3 限流 / M4 计费使用）。"""

    tenant_id: int
    api_key_id: int
    rpm_limit: int
    tpm_limit: int
    # 租户级并发活跃流上限（tenants.concurrency_limit；M3 的 rate_limit.lua 使用）
    concurrency_limit: int


def _invalid_key() -> AuthenticationError:
    return AuthenticationError(
        _INVALID_KEY_MESSAGE,
        code="invalid_api_key",
        headers={"WWW-Authenticate": "Bearer"},
    )


def parse_bearer_token(authorization: str | None) -> str:
    """从 ``Authorization`` 头取出 Bearer 令牌；缺失/格式错误统一抛 401 ``invalid_api_key``。"""
    if not authorization:
        raise _invalid_key()
    scheme, _, token = authorization.partition(" ")
    token = token.strip()
    if scheme.lower() != "bearer" or not token:
        raise _invalid_key()
    if len(token) > MAX_RAW_KEY_LENGTH or not token.isascii() or " " in token:
        raise _invalid_key()
    if not token.startswith(API_KEY_PREFIX_TAG):
        raise _invalid_key()
    return token


def _to_utc_epoch(dt: datetime | None) -> float | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC).timestamp()
    return dt.astimezone(UTC).timestamp()


def _decide(key_fact: KeyFact | None, tenant_fact: TenantFact | None) -> AuthContext:
    """由“事实”得出结论；缓存命中路径与直查路径共用，保证错误响应完全一致。

    检查顺序与 M2 一致：Key 不存在/已吊销/租户缺失 -> 401 ``invalid_api_key``；已过期 -> 401
    ``api_key_expired``（每次对**当前时间**判断）；租户非 active -> 403 ``tenant_suspended``。
    """
    if key_fact is None or not key_fact.is_active or tenant_fact is None:
        raise _invalid_key()
    if key_fact.expires_at is not None and key_fact.expires_at <= datetime.now(UTC).timestamp():
        raise AuthenticationError(
            "API key has expired",
            code="api_key_expired",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if tenant_fact.status != TenantStatus.ACTIVE.value:
        raise PermissionDeniedError("Tenant is suspended", code="tenant_suspended")
    return AuthContext(
        tenant_id=key_fact.tenant_id,
        api_key_id=key_fact.key_id,
        rpm_limit=key_fact.rpm_limit,
        tpm_limit=key_fact.tpm_limit,
        concurrency_limit=tenant_fact.concurrency_limit,
    )


class KeyAuthenticator:
    """API Key 鉴权器：L1 -> L2 -> Singleflight/锁 -> MySQL（无 ``cache`` 时即 M2 直查）。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        cache: AuthCache | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._cache = cache

    @property
    def cache(self) -> AuthCache | None:
        return self._cache

    async def authenticate(self, raw_key: str) -> AuthContext:
        """校验明文 Key 并返回 ``AuthContext``；失败抛对应的 ``AppError``。"""
        if (
            not raw_key
            or len(raw_key) > MAX_RAW_KEY_LENGTH
            or not raw_key.isascii()
            or " " in raw_key
            or not raw_key.startswith(API_KEY_PREFIX_TAG)
        ):
            raise _invalid_key()

        key_hash = hash_api_key(raw_key)
        cache = self._cache
        if cache is None:
            direct_key, direct_tenant = await self._query_key(key_hash)
            return _decide(direct_key, direct_tenant)

        key_fact = await cache.get_key_fact(key_hash, lambda: self._query_key(key_hash))
        tenant_fact: TenantFact | None = None
        if key_fact is not None and key_fact.is_active:
            tenant_id = key_fact.tenant_id
            tenant_fact = await cache.get_tenant_fact(
                tenant_id, lambda: self._query_tenant(tenant_id)
            )
        return _decide(key_fact, tenant_fact)

    async def _query_key(self, key_hash: str) -> tuple[KeyFact | None, TenantFact | None]:
        """一次 ``api_keys LEFT JOIN tenants`` 取 Key+租户事实（独立短会话，查完即归还）。"""
        try:
            async with self._session_factory() as session:
                row = (
                    await session.execute(
                        select(
                            ApiKey.id,
                            ApiKey.tenant_id,
                            ApiKey.rpm_limit,
                            ApiKey.tpm_limit,
                            ApiKey.expires_at,
                            ApiKey.is_active,
                            Tenant.status,
                            Tenant.concurrency_limit,
                        )
                        .select_from(ApiKey)
                        .join(Tenant, Tenant.id == ApiKey.tenant_id, isouter=True)
                        .where(ApiKey.key_hash == key_hash)
                    )
                ).one_or_none()
        except (SQLAlchemyError, OSError):
            logger.error("API key lookup failed: database unavailable", exc_info=True)
            raise ServiceUnavailableError("Authentication backend is unavailable") from None
        if row is None:
            return None, None
        key_fact = KeyFact(
            key_id=row.id,
            tenant_id=row.tenant_id,
            rpm_limit=row.rpm_limit,
            tpm_limit=row.tpm_limit,
            expires_at=_to_utc_epoch(row.expires_at),
            is_active=bool(row.is_active),
        )
        tenant_fact = (
            None
            if row.status is None
            else TenantFact(status=row.status, concurrency_limit=row.concurrency_limit)
        )
        return key_fact, tenant_fact

    async def _query_tenant(self, tenant_id: int) -> TenantFact | None:
        try:
            async with self._session_factory() as session:
                row = (
                    await session.execute(
                        select(Tenant.status, Tenant.concurrency_limit).where(
                            Tenant.id == tenant_id
                        )
                    )
                ).one_or_none()
        except (SQLAlchemyError, OSError):
            logger.error("Tenant lookup failed: database unavailable", exc_info=True)
            raise ServiceUnavailableError("Authentication backend is unavailable") from None
        if row is None:
            return None
        return TenantFact(status=row.status, concurrency_limit=row.concurrency_limit)


__all__ = [
    "MAX_RAW_KEY_LENGTH",
    "AuthContext",
    "KeyAuthenticator",
    "parse_bearer_token",
]
