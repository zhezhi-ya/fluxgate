"""数据面 API Key 鉴权（DEV_SPEC 6.1、6.8；M2 直查 MySQL，M3 在内部加 L1/L2 缓存）。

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


class KeyAuthenticator:
    """基于 MySQL 直查的 API Key 鉴权器。"""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def authenticate(self, raw_key: str) -> AuthContext:
        """校验明文 Key 并返回 ``AuthContext``；失败抛对应的 ``AppError``。"""
        if (
            not raw_key
            or len(raw_key) > MAX_RAW_KEY_LENGTH
            or not raw_key.isascii()
            or not raw_key.startswith(API_KEY_PREFIX_TAG)
        ):
            raise _invalid_key()

        key_hash = hash_api_key(raw_key)
        try:
            async with self._session_factory() as session:
                row = (
                    await session.execute(
                        select(ApiKey, Tenant.status, Tenant.concurrency_limit)
                        .join(Tenant, Tenant.id == ApiKey.tenant_id, isouter=True)
                        .where(ApiKey.key_hash == key_hash)
                    )
                ).one_or_none()
        except SQLAlchemyError:
            logger.error("API key lookup failed: database unavailable", exc_info=True)
            raise ServiceUnavailableError("Authentication backend is unavailable") from None

        if row is None:
            raise _invalid_key()
        api_key, tenant_status, concurrency_limit = row
        if not api_key.is_active or tenant_status is None:
            raise _invalid_key()
        expires_at = api_key.expires_at
        if expires_at is not None and expires_at <= datetime.now(UTC):
            raise AuthenticationError(
                "API key has expired",
                code="api_key_expired",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if tenant_status != TenantStatus.ACTIVE.value:
            raise PermissionDeniedError("Tenant is suspended", code="tenant_suspended")

        return AuthContext(
            tenant_id=api_key.tenant_id,
            api_key_id=api_key.id,
            rpm_limit=api_key.rpm_limit,
            tpm_limit=api_key.tpm_limit,
            concurrency_limit=concurrency_limit,
        )


__all__ = [
    "MAX_RAW_KEY_LENGTH",
    "AuthContext",
    "KeyAuthenticator",
    "parse_bearer_token",
]
