"""上游渠道密钥 Fernet 对称加解密与脱敏工具（对应 DEV_SPEC 第 6.1、6.6.1 章）。

安全约束：
1. 主密钥取自 ``get_settings().fernet_key``（32 字节 URL-safe Base64）。
2. 主密钥为空或格式非法时**严禁静默降级为明文存储**，立即抛出 ``CryptoConfigurationError``
   （继承自 ``ServiceUnavailableError``，映射为 HTTP 503 ``service_unavailable``），
   且异常信息不泄漏密钥。
3. ``mask_secret(plain)``：长度 ``>= 8`` 时返回 ``****`` + 末 4 位；长度 ``< 8`` 时仅返回 ``****``。
"""

import base64
import binascii

from cryptography.fernet import Fernet, InvalidToken

from fluxgate.config import Settings, get_settings
from fluxgate.errors import ServiceUnavailableError

MASK_PREFIX = "****"
MIN_PARTIAL_MASK_LENGTH = 8
VISIBLE_SUFFIX_LENGTH = 4


class CryptoConfigurationError(ServiceUnavailableError):
    """Fernet 主密钥未配置或格式非法异常（HTTP 503 service_unavailable）。"""


class CryptoDecryptionError(ServiceUnavailableError):
    """密文损坏或主密钥不匹配导致的解密失败异常（HTTP 503 service_unavailable）。"""


def _build_fernet(settings: Settings | None = None) -> Fernet:
    """校验并返回 Fernet 实例；任何配置问题均转换为不含敏感值的 CryptoConfigurationError。"""
    cfg = settings if settings is not None else get_settings()
    raw_key = cfg.fernet_key.get_secret_value()
    if not raw_key or not raw_key.strip():
        raise CryptoConfigurationError("Encryption master key (FERNET_KEY) is not configured")

    if raw_key != raw_key.strip() or "+" in raw_key or "/" in raw_key:
        raise CryptoConfigurationError("Encryption master key (FERNET_KEY) is invalid")

    try:
        key_bytes = raw_key.encode("ascii")
        decoded = base64.urlsafe_b64decode(key_bytes)
        if len(decoded) != 32 or base64.urlsafe_b64encode(decoded) != key_bytes:
            raise CryptoConfigurationError("Encryption master key (FERNET_KEY) is invalid")
        return Fernet(key_bytes)
    except CryptoConfigurationError:
        raise
    except (UnicodeEncodeError, binascii.Error, ValueError):
        raise CryptoConfigurationError("Encryption master key (FERNET_KEY) is invalid") from None


def encrypt_secret(plain: str, *, settings: Settings | None = None) -> str:
    """使用主密钥对明文做 Fernet 对称加密，返回 ASCII 密文字符串。"""
    fernet = _build_fernet(settings)
    return fernet.encrypt(plain.encode("utf-8")).decode("ascii")


def decrypt_secret(ciphertext: str, *, settings: Settings | None = None) -> str:
    """使用主密钥解密 Fernet 密文并还原 UTF-8 明文字符串。"""
    fernet = _build_fernet(settings)
    if not ciphertext:
        raise CryptoDecryptionError("Stored encrypted secret is empty")
    try:
        return fernet.decrypt(ciphertext.encode("ascii")).decode("utf-8")
    except (InvalidToken, UnicodeEncodeError, UnicodeDecodeError, ValueError):
        raise CryptoDecryptionError("Failed to decrypt stored secret") from None


def mask_secret(plain: str) -> str:
    """对密钥明文脱敏：长度 >= 8 返回 ``****`` + 末 4 位，不足 8 仅返回 ``****``。"""
    if len(plain) < MIN_PARTIAL_MASK_LENGTH:
        return MASK_PREFIX
    return f"{MASK_PREFIX}{plain[-VISIBLE_SUFFIX_LENGTH:]}"


__all__ = [
    "CryptoConfigurationError",
    "CryptoDecryptionError",
    "MASK_PREFIX",
    "MIN_PARTIAL_MASK_LENGTH",
    "VISIBLE_SUFFIX_LENGTH",
    "decrypt_secret",
    "encrypt_secret",
    "mask_secret",
]
