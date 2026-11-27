"""crypto 单元测试：Fernet 加解密往返、空/非法主密钥报错不泄漏密钥、mask_secret 边界。"""

import base64
from pathlib import Path

import pytest
from cryptography.fernet import Fernet

from fluxgate.config import Settings
from fluxgate.core.crypto import (
    CryptoConfigurationError,
    CryptoDecryptionError,
    decrypt_secret,
    encrypt_secret,
    mask_secret,
)
from fluxgate.errors import ServiceUnavailableError

pytestmark = pytest.mark.unit


def _make_settings(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    fernet_key: str,
) -> Settings:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("FERNET_KEY", fernet_key)
    return Settings()


def test_encrypt_decrypt_roundtrip_and_probabilistic_ciphertext(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """验证合法主密钥下加解密往返一致、密文不同于明文且每次加密随机 IV 不同。"""
    key = Fernet.generate_key().decode("ascii")
    settings = _make_settings(monkeypatch, tmp_path, key)

    for plain in ("sk-live-abcdef1234567890", "中文密钥-🚀-test", "", "short"):
        enc1 = encrypt_secret(plain, settings=settings)
        enc2 = encrypt_secret(plain, settings=settings)
        assert enc1 != plain
        assert enc1 != enc2
        assert decrypt_secret(enc1, settings=settings) == plain
        assert decrypt_secret(enc2, settings=settings) == plain


@pytest.mark.parametrize(
    "bad_key",
    [
        "",
        "    ",
        "bad-secret-master-key-material-do-not-leak",
        base64.urlsafe_b64encode(b"16-byte-secret!!").decode("ascii"),
        base64.b64encode(b"\xfb\xff" * 16).decode("ascii"),
    ],
)
def test_missing_or_invalid_master_key_raises_503_without_leaking_key(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    bad_key: str,
) -> None:
    """主密钥为空或非法时严禁明文直存，必须抛出 503 CryptoConfigurationError 且不泄漏密钥。"""
    settings = _make_settings(monkeypatch, tmp_path, bad_key)
    plain_secret = "sk-sensitive-upstream-key-9999"

    with pytest.raises(CryptoConfigurationError) as enc_exc:
        encrypt_secret(plain_secret, settings=settings)

    assert isinstance(enc_exc.value, ServiceUnavailableError)
    assert enc_exc.value.status_code == 503
    assert enc_exc.value.error_type == "service_unavailable"
    assert enc_exc.value.code == "service_unavailable"
    assert plain_secret not in str(enc_exc.value)
    if bad_key.strip():
        assert bad_key.strip() not in str(enc_exc.value)

    with pytest.raises(CryptoConfigurationError) as dec_exc:
        decrypt_secret("gAAAAABm...", settings=settings)

    assert dec_exc.value.status_code == 503
    if bad_key.strip():
        assert bad_key.strip() not in str(dec_exc.value)


def test_decrypt_tampered_or_wrong_key_raises_decryption_error_without_leak(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """使用错误密钥或损坏密文解密时应抛出 503 CryptoDecryptionError 且不泄漏密文或密钥。"""
    key1 = Fernet.generate_key().decode("ascii")
    key2 = Fernet.generate_key().decode("ascii")
    settings1 = _make_settings(monkeypatch, tmp_path, key1)
    ciphertext = encrypt_secret("sk-upstream-secret-value", settings=settings1)

    settings2 = _make_settings(monkeypatch, tmp_path, key2)
    with pytest.raises(CryptoDecryptionError) as wrong_key_exc:
        decrypt_secret(ciphertext, settings=settings2)
    assert wrong_key_exc.value.status_code == 503
    assert key2 not in str(wrong_key_exc.value)
    assert ciphertext not in str(wrong_key_exc.value)

    with pytest.raises(CryptoDecryptionError):
        decrypt_secret("", settings=settings1)

    with pytest.raises(CryptoDecryptionError):
        decrypt_secret("not-a-fernet-token", settings=settings1)


@pytest.mark.parametrize(
    ("plain", "expected_masked"),
    [
        ("", "****"),
        ("a", "****"),
        ("1234", "****"),
        ("1234567", "****"),  # 长度 7 (< 8) -> 仅 ****
        ("12345678", "****5678"),  # 长度 8 (>= 8) -> **** + 末 4 位
        ("sk-abcdef9876", "****9876"),
    ],
)
def test_mask_secret_boundaries(plain: str, expected_masked: str) -> None:
    """验证 mask_secret 在长度 <8 与 >=8 边界上的脱敏表现。"""
    assert mask_secret(plain) == expected_masked
