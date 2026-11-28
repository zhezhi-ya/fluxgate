"""上游渠道 URL 的 SSRF 校验策略（静态校验与连接时校验共用同一套函数 ``validate_upstream_host``）。

规则（见 DEV_SPEC 9 章强约束 6 与 M1/M2 评审）：

1. **任何环境**都拒绝链路本地 / 云元数据网段的地址：``169.254.0.0/16``、``fe80::/10``、
   常见云厂商元数据地址（``100.100.100.200``、``fd00:ec2::254``）。
   **IPv6 内嵌的 IPv4 同样逐一校验**：
   IPv4 映射 ``::ffff:0:0/96``、NAT64 ``64:ff9b::/96`` 与 ``64:ff9b:1::/48``
   （RFC 6052/8215，含各前缀长度布局）、
   SIIT ``::ffff:0:0:0/96``、IPv4 兼容 ``::/96``、6to4 ``2002::/16``、Teredo ``2001::/32``
   （服务器与客户端地址）。外层 IPv6 与全部内嵌 IPv4 任一命中即拒绝。
2. **任何环境**都拒绝歧义数字主机（十进制整数 ``2852039166``、十六进制 ``0xa9fea9fe``、
   八进制/省略段 ``0251.0376.0251.0376``、``169.254.43518`` 等）：libc 会把它们解析成真实 IP，
   却能绕过上面的字面量检查。非 ASCII 主机名先做 IDNA 归一化（全角句号 ``。`` 等会被还原为 ``.``），
   无法归一化的直接拒绝，保证静态校验与 httpx 实际连接的主机一致。
3. ``allow_private=False``（prod 默认）时，额外拒绝 ``localhost`` / ``*.localhost``、所有非全局
   IP 字面量（回环、私网、未指定、保留、CGNAT 等）、任一内嵌 IPv4 非全局的地址，以及 NAT64 前缀
   ``64:ff9b::/96`` 与 ``64:ff9b:1::/48`` 本身（即使内嵌公网地址）。

主机名（非 IP 字面量）在静态校验阶段不解析；M2 的 ``httpx`` 出站层在**连接时**解析 DNS 并对每个结果
再次调用本模块（防 DNS rebinding），见 ``safe_network``。
"""

import ipaddress
import re

_NUMERIC_HOST_RE = re.compile(r"^(?:0[xX][0-9a-fA-F]+|\d+)(?:\.(?:0[xX][0-9a-fA-F]+|\d+)){0,3}$")

_IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address

# 无条件封禁的云元数据地址（多数落在链路本地之外：阿里云在 CGNAT 段，AWS IPv6 IMDS 在 ULA 段）
_METADATA_ADDRESSES: frozenset[_IPAddress] = frozenset(
    {
        ipaddress.ip_address("169.254.169.254"),
        ipaddress.ip_address("100.100.100.200"),
        ipaddress.ip_address("fd00:ec2::254"),
    }
)

# 低 32 位内嵌 IPv4 的 IPv6 网段
_IPV4_COMPATIBLE = ipaddress.IPv6Network("::/96")
_SIIT_TRANSLATED = ipaddress.IPv6Network("::ffff:0:0:0/96")
_NAT64_WELL_KNOWN = ipaddress.IPv6Network("64:ff9b::/96")
# RFC 8215 本地使用前缀：运营商可在其中以 /48../96 任一长度划分 NAT64 前缀
_NAT64_LOCAL_USE = ipaddress.IPv6Network("64:ff9b:1::/48")
_NAT64_LOCAL_PREFIX_LENGTHS = (48, 56, 64, 96)


def _bits(value: int, start: int, length: int) -> int:
    return (value >> (128 - start - length)) & ((1 << length) - 1)


def _rfc6052_embedded(value: int, prefix_length: int) -> ipaddress.IPv4Address:
    """按 RFC 6052 §2.2 从 IPv6 地址取出内嵌 IPv4（位 64..71 为保留的 u 字节，需跳过）。"""
    if prefix_length == 48:
        v4 = (_bits(value, 48, 16) << 16) | _bits(value, 72, 16)
    elif prefix_length == 56:
        v4 = (_bits(value, 56, 8) << 24) | _bits(value, 72, 24)
    elif prefix_length == 64:
        v4 = _bits(value, 72, 32)
    elif prefix_length == 96:
        v4 = _bits(value, 96, 32)
    else:  # pragma: no cover - 仅内部调用
        raise ValueError(f"unsupported NAT64 prefix length {prefix_length}")
    return ipaddress.IPv4Address(v4)


def embedded_ipv4_addresses(ip: ipaddress.IPv6Address) -> list[ipaddress.IPv4Address]:
    """返回 IPv6 地址以任何已知方式内嵌/承载的全部 IPv4 地址（保序去重）。"""
    found: list[ipaddress.IPv4Address] = []
    value = int(ip)

    def add(candidate: ipaddress.IPv4Address | None) -> None:
        if candidate is not None and candidate not in found:
            found.append(candidate)

    add(ip.ipv4_mapped)
    if ip in _IPV4_COMPATIBLE or ip in _SIIT_TRANSLATED or ip in _NAT64_WELL_KNOWN:
        add(ipaddress.IPv4Address(value & 0xFFFFFFFF))
    if ip in _NAT64_LOCAL_USE:
        for prefix_length in _NAT64_LOCAL_PREFIX_LENGTHS:
            add(_rfc6052_embedded(value, prefix_length))
    add(ip.sixtofour)
    teredo = ip.teredo
    if teredo is not None:
        for endpoint in teredo:  # (服务器, 客户端)
            add(endpoint)
    return found


def _normalize_host(host: str) -> str:
    """去空白/尾点/小写；非 ASCII 主机名做 IDNA 归一化（全角句号等 → ``.``），失败即拒绝。"""
    normalized = host.strip().rstrip(".").lower()
    if normalized and not normalized.isascii():
        try:
            normalized = normalized.encode("idna").decode("ascii").lower()
        except UnicodeError:
            raise ValueError("base_url host is not a valid (IDNA-encodable) host name") from None
        normalized = normalized.rstrip(".")
    return normalized


def normalize_host_to_ascii(host: str) -> str:
    """供管理端写入前归一化主机：与 ``validate_upstream_host`` 使用同一归一化函数。"""
    return _normalize_host(host)


def _parse_ip_literal(host: str) -> _IPAddress | None:
    candidate = host.split("%", 1)[0]  # 去掉 IPv6 zone id（fe80::1%eth0）
    try:
        ip = ipaddress.ip_address(candidate)
    except ValueError:
        return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped  # IPv4 映射地址就是该 IPv4 本身
    return ip


def _is_blocked_everywhere(ip: _IPAddress) -> bool:
    return ip.is_link_local or ip in _METADATA_ADDRESSES


def validate_upstream_host(host: str, *, allow_private: bool) -> None:
    """校验上游主机名/IP 字面量；不允许时抛出 ``ValueError``。"""
    normalized = _normalize_host(host)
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

    embedded = embedded_ipv4_addresses(ip) if isinstance(ip, ipaddress.IPv6Address) else []
    candidates: list[_IPAddress] = [ip, *embedded]
    if any(_is_blocked_everywhere(candidate) for candidate in candidates):
        raise ValueError("base_url must not point to link-local or cloud metadata addresses")
    if not allow_private:
        if isinstance(ip, ipaddress.IPv6Address) and (
            ip in _NAT64_WELL_KNOWN or ip in _NAT64_LOCAL_USE
        ):
            raise ValueError("base_url must not point to loopback/private/reserved addresses")
        if not all(candidate.is_global for candidate in candidates):
            raise ValueError("base_url must not point to loopback/private/reserved addresses")


__all__ = ["embedded_ipv4_addresses", "normalize_host_to_ascii", "validate_upstream_host"]
