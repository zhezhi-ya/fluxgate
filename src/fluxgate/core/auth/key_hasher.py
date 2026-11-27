"""API Key 生成、前缀提取与 SHA-256 哈希工具（对应 DEV_SPEC 第 6.1、6.6.1 章）。

供控制面签发密钥（M1）与数据面多级缓存鉴权（M3）共同复用：
- 明文格式：``fg-`` + ``secrets.token_urlsafe(32)``（≥32 字节高熵随机串）。
- 前缀格式：明文前 8 位（如 ``fg-AbCdE``），用于管理端展示与快速检索。
- 哈希格式：``SHA-256(raw.encode("utf-8")).hexdigest()``（64 位小写十六进制），库内唯一存储。
"""

import hashlib
import hmac
import secrets
from typing import NamedTuple

API_KEY_PREFIX_TAG = "fg-"
API_KEY_TOKEN_BYTES = 32
KEY_PREFIX_LENGTH = 8
KEY_HASH_LENGTH = 64


class GeneratedApiKey(NamedTuple):
    """新签发 API Key 的三元组（支持按元组解包或属性名访问）。"""

    raw_key: str
    key_prefix: str
    key_hash: str


def hash_api_key(raw: str) -> str:
    """计算原始 API Key 明文的 64 位小写十六进制 SHA-256 摘要。"""
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def generate_api_key() -> GeneratedApiKey:
    """生成高熵 API Key 并返回 ``(raw_key, key_prefix, key_hash)``。"""
    raw_key = f"{API_KEY_PREFIX_TAG}{secrets.token_urlsafe(API_KEY_TOKEN_BYTES)}"
    key_prefix = raw_key[:KEY_PREFIX_LENGTH]
    key_hash = hash_api_key(raw_key)
    return GeneratedApiKey(
        raw_key=raw_key,
        key_prefix=key_prefix,
        key_hash=key_hash,
    )


def verify_api_key_hash(raw: str, expected_hash: str) -> bool:
    """以常量时间比较校验原始 API Key 是否匹配目标 SHA-256 哈希。"""
    return hmac.compare_digest(hash_api_key(raw), expected_hash)


__all__ = [
    "API_KEY_PREFIX_TAG",
    "API_KEY_TOKEN_BYTES",
    "GeneratedApiKey",
    "KEY_HASH_LENGTH",
    "KEY_PREFIX_LENGTH",
    "generate_api_key",
    "hash_api_key",
    "verify_api_key_hash",
]
