"""Mock 上游适配器。

Mock LLM 与 OpenAI 协议完全一致（DEV_SPEC 6.7.1），仅是对 OpenAI 兼容适配器的薄封装。

注意：Mock 的 ``X-Mock-Config`` 头仅用于 Mock 自身测试，网关**不得**透传
（适配器不转发任何客户端头）。
"""

from fluxgate.core.proxy.adapters.openai_compat import OpenAICompatAdapter


class MockAdapter(OpenAICompatAdapter):
    """``provider_type="mock"`` 的适配器。"""

    provider_type = "mock"
