"""渠道负载均衡、分布式三态熔断与首包前故障转移模块（对应 DEV_SPEC 第 6.4、6.8、6.11 节）。"""

from fluxgate.core.router.channel_selector import (
    Candidate,
    ChannelSelection,
    RandomSource,
    list_available_models,
    pick_candidate,
    select_channel,
)
from fluxgate.core.router.circuit_breaker import (
    AcquireTicket,
    CircuitBreaker,
    cb_channel_key,
    cb_failures_key,
    compute_probe_lease_ms,
    compute_state_ttl_ms,
)
from fluxgate.core.router.failover_executor import (
    AttemptSpec,
    FailoverPlan,
    FailoverSession,
    FailureDisposition,
    PreparedCandidate,
    classify_failure_disposition,
    prepare_failover_plan,
)
from fluxgate.core.router.load_balancer import (
    iter_weighted_priority,
    load_candidates,
    order_candidates,
)

__all__ = [
    "AcquireTicket",
    "AttemptSpec",
    "Candidate",
    "ChannelSelection",
    "CircuitBreaker",
    "FailoverPlan",
    "FailoverSession",
    "FailureDisposition",
    "PreparedCandidate",
    "RandomSource",
    "cb_channel_key",
    "cb_failures_key",
    "classify_failure_disposition",
    "compute_probe_lease_ms",
    "compute_state_ttl_ms",
    "iter_weighted_priority",
    "list_available_models",
    "load_candidates",
    "order_candidates",
    "pick_candidate",
    "prepare_failover_plan",
    "select_channel",
]
