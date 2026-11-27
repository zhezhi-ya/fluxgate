"""key_hasher 单元测试：格式、前缀、SHA-256 哈希长度、固定测试向量与唯一性抽样。"""

import hashlib
import re

import pytest

from fluxgate.core.auth.key_hasher import (
    API_KEY_PREFIX_TAG,
    KEY_HASH_LENGTH,
    KEY_PREFIX_LENGTH,
    GeneratedApiKey,
    generate_api_key,
    hash_api_key,
    verify_api_key_hash,
)

pytestmark = pytest.mark.unit

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_RAW_KEY_RE = re.compile(r"^fg-[A-Za-z0-9_-]{43}$")


def test_generate_api_key_format_prefix_and_hash() -> None:
    """验证生成密钥的元组解包、fg- 前缀、8 位 key_prefix 与 64 位小写十六进制哈希。"""
    result = generate_api_key()
    assert isinstance(result, tuple)
    assert isinstance(result, GeneratedApiKey)

    raw_key, key_prefix, key_hash = result
    assert raw_key.startswith(API_KEY_PREFIX_TAG)
    assert _RAW_KEY_RE.fullmatch(raw_key) is not None
    assert len(key_prefix) == KEY_PREFIX_LENGTH
    assert key_prefix == raw_key[:KEY_PREFIX_LENGTH]
    assert key_prefix.startswith(API_KEY_PREFIX_TAG)

    assert len(key_hash) == KEY_HASH_LENGTH
    assert _HEX64_RE.fullmatch(key_hash) is not None
    assert key_hash == hash_api_key(raw_key)
    assert key_hash != raw_key


@pytest.mark.parametrize(
    ("raw_input", "expected_sha256"),
    [
        (
            "fg-fixed-vector-test-key-00000000000000000000",
            hashlib.sha256(b"fg-fixed-vector-test-key-00000000000000000000").hexdigest(),
        ),
        (
            "abc",
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
        (
            "",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
    ],
)
def test_hash_api_key_fixed_vectors(raw_input: str, expected_sha256: str) -> None:
    """验证固定输入向量的 SHA-256 输出稳定一致且为 64 位小写十六进制。"""
    digest = hash_api_key(raw_input)
    assert digest == expected_sha256
    assert len(digest) == 64
    assert digest == digest.lower()
    assert verify_api_key_hash(raw_input, expected_sha256) is True
    assert verify_api_key_hash(raw_input + "x", expected_sha256) is False


def test_generate_api_key_uniqueness_sampling() -> None:
    """抽样生成 500 个密钥，验证明文与哈希均无碰撞重复。"""
    sample_size = 500
    generated = [generate_api_key() for _ in range(sample_size)]
    raw_keys = {item.raw_key for item in generated}
    key_hashes = {item.key_hash for item in generated}
    assert len(raw_keys) == sample_size
    assert len(key_hashes) == sample_size
