"""上游供应商协议适配器包（对应 DEV_SPEC 第 5、6.4、6.8 节）。"""

from fluxgate.core.proxy.adapters.base import ProviderAdapter, UpstreamRequest
from fluxgate.core.proxy.adapters.mock_adapter import MockAdapter
from fluxgate.core.proxy.adapters.openai_compat import OpenAICompatAdapter
from fluxgate.errors import ServiceUnavailableError

_ADAPTERS: dict[str, ProviderAdapter] = {
    OpenAICompatAdapter.provider_type: OpenAICompatAdapter(),
    MockAdapter.provider_type: MockAdapter(),
}


def get_adapter(provider_type: str) -> ProviderAdapter:
    """按渠道 ``provider_type`` 取适配器；未知类型属于渠道配置错误 → 503（不泄露细节）。"""
    adapter = _ADAPTERS.get(provider_type)
    if adapter is None:
        raise ServiceUnavailableError("Upstream channel is misconfigured")
    return adapter


__all__ = [
    "MockAdapter",
    "OpenAICompatAdapter",
    "ProviderAdapter",
    "UpstreamRequest",
    "get_adapter",
]
