"""渠道负载均衡、三态熔断与首包前故障转移模块（对应 DEV_SPEC 第 6.4、6.8 节）。"""

from fluxgate.core.router.channel_selector import (
    ChannelSelection,
    RandomSource,
    list_available_models,
    select_channel,
)

__all__ = ["ChannelSelection", "RandomSource", "list_available_models", "select_channel"]
