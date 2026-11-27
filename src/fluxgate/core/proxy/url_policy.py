"""上游渠道 URL 的 SSRF 静态防护策略（M1 范围：仅校验 IP 字面量主机，DNS 解析后校验属于 M2）。

规则（见 DEV_SPEC 9 章强约束 6 与 M1 评审【一般-3】）：

1. **任何环境**都拒绝链路本地 / 云元数据网段的 IP 字面量：``169.254.0.0/16``、``fe80::/10``
   （含 IPv4 映射写法 ``::ffff:169.254.169.254``）以及常见云厂商元数据地址
   （``100.100.100.200``、``fd00:ec2::254``）。
2. **任何环境**都拒绝歧义数字主机（十进制整数 ``2852039166``、十六进制 ``0xa9fea9fe``、
   八进制/省略段 ``0251.0376.0251.0376``、``169.254.43518`` 等）：libc 会把它们解析成真实 IP，
   却能绕过上面的字面量检查。
3. ``allow_private=False``（prod 默认）时，额外拒绝 ``localhost`` / ``*.localhost`` 与所有
   非全局 IP 字面量（回环、私网、未指定、保留、CGNAT 等）。

主机名（非 IP 字面量）在 M1 不做解析；M2 的 ``httpx`` 出站层必须在 DNS 解析后再次校验目标 IP
（防 DNS rebinding），本模块不实现。
"""

import ipaddress
import re

_NUMERIC_HOST_RE = re.compile(r"^(?:0[xX][0-9a-fA-F]+|\d+)(?:\.(?:0[xX][0-9a-fA-F]+|\d+)){0,3}$")

# 无条件封禁的云元数据地址（多数落在链路本地之外：阿里云在 CGNAT 段，AWS IPv6 IMDS 在 ULA 段）
_METADATA_ADDRESSES: frozenset[ipaddress.IPv4Address | ipaddress.IPv6Address] = frozenset(
    {
        ipaddress.ip_address("169.254.169.254"),
        ipaddress.ip_address("100.100.100.200"),
        ipaddress.ip_address("fd00:ec2::254"),
    }
)


def _parse_ip_literal(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    candidate = host.split("%", 1)[0]  # 去掉 IPv6 zone id（fe80::1%eth0）
    try:
        ip = ipaddress.ip_address(candidate)
    except ValueError:
        return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def validate_upstream_host(host: str, *, allow_private: bool) -> None:
    """校验上游主机名/IP 字面量；不允许时抛出 ``ValueError``。"""
    normalized = host.strip().rstrip(".").lower()
    if not normalized:
        raise ValueError("base_url must include a valid host")

    ip = _parse_ip_literal(normalized)
    if ip is None:
        if _NUMERIC_HOST_RE.fullmatch(normalized):
            raise ValueError(
                "base_url host must not use an ambiguous numeric IP form; "
                "write the address in canonical dotted-quad notation"
            )
        if not allow_private and (
            normalized == "localhost"
            or normalized.endswith(".localhost")
            or normalized == "localhost.localdomain"
        ):
            raise ValueError("base_url must not point to localhost/private addresses")
        return

    if ip.is_link_local or ip in _METADATA_ADDRESSES:
        raise ValueError("base_url must not point to link-local or cloud metadata addresses")
    if not allow_private and not ip.is_global:
        raise ValueError("base_url must not point to loopback/private/reserved addresses")


__all__ = ["validate_upstream_host"]
