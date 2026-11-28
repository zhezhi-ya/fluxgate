"""上游供应商协议适配器抽象（DEV_SPEC 5、6.8）。

适配器只负责**构造上游请求**（URL / 头 / 体）；传输、超时、SSE 解析与错误映射由
``stream_proxy`` 统一处理。适配器永远只拿到 ``UpstreamChannel`` 的必要字段，不接触客户端请求头。
"""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True, frozen=True)
class UpstreamRequest:
    """已构造完毕、可直接发往上游的请求（``body`` 为序列化后的 JSON 字节）。"""

    url: str
    headers: Mapping[str, str]
    body: bytes
    stream: bool
    # 仅用于日志/调试；不含密钥
    meta: Mapping[str, Any] = field(default_factory=dict)


class ProviderAdapter(ABC):
    """供应商协议适配器接口。"""

    provider_type: str

    @abstractmethod
    def build_request(
        self,
        *,
        base_url: str,
        api_key: str,
        upstream_model: str,
        payload: Mapping[str, Any],
    ) -> UpstreamRequest:
        """根据**已白名单化**的客户端负载构造上游请求。

        ``payload`` 来自请求体校验后的白名单字段（``model`` 为逻辑名，需替换为
        ``upstream_model``）。
        ``api_key`` 为解密后的渠道密钥，只能出现在上游 ``Authorization`` 头中。
        """
