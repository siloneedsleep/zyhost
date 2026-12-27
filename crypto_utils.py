"""AES-256-GCM crypto tuong thich 100% voi Web Moonys (src/lib/silo-zone-crypto.ts)."""
from __future__ import annotations

import hashlib
import os
import re

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

SILO_AAD = b"silo_zone_v1"
_HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_HEX24_RE = re.compile(r"^[0-9a-fA-F]{24}$")
_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")
_TOKEN_LIKE_RE = re.compile(r"[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{20,}")


def derive_silo_aes_key(raw_key: str) -> bytes:
    """Dan xuat khoa 32-byte giong het deriveSiloAesKey ben Node.js."""
    cleaned = (raw_key or "").strip()
    if not cleaned:
        raise ValueError("Chua cau hinh SILO_ENCRYPTION_KEY.")
    if _HEX64_RE.match(cleaned):
        return bytes.fromhex(cleaned)
    return hashlib.sha256(cleaned.encode("utf-8")).digest()


def encrypt_silo_secret(plaintext: str, raw_key: str | None = None) -> str:
    """Ma hoa chuoi sang dinh dang v1:<iv_hex>:<ciphertext_tag_hex>."""
    key_str = os.getenv("SILO_ENCRYPTION_KEY", "") if raw_key is None else raw_key
    key = derive_silo_aes_key(key_str)
    iv = os.urandom(12)
    aesgcm = AESGCM(key)
    ct_and_tag = aesgcm.encrypt(iv, plaintext.encode("utf-8"), SILO_AAD)
    return f"v1:{iv.hex()}:{ct_and_tag.hex()}"


def decrypt_silo_secret(encoded: str, raw_key: str | None = None) -> str:
    """Giai ma chuoi v1:<iv_hex>:<ciphertext_tag_hex> bang AES-256-GCM + AAD."""
    trimmed = (encoded or "").strip()
    parts = trimmed.split(":")
    if len(parts) != 3 or parts[0] != "v1":
        raise ValueError("Dinh dang ban ma Silo Zone khong hop le.")
    _, iv_hex, payload_hex = parts
    if not _HEX24_RE.match(iv_hex):
        raise ValueError("IV ban ma Silo Zone khong hop le.")
    if not _HEX_RE.match(payload_hex) or len(payload_hex) % 2 != 0:
        raise ValueError("Payload ban ma Silo Zone khong hop le.")
    payload = bytes.fromhex(payload_hex)
    if len(payload) < 16:
        raise ValueError("Ban ma Silo Zone thieu authentication tag.")
    key_str = os.getenv("SILO_ENCRYPTION_KEY", "") if raw_key is None else raw_key
    key = derive_silo_aes_key(key_str)
    iv = bytes.fromhex(iv_hex)
    aesgcm = AESGCM(key)
    decrypted = aesgcm.decrypt(iv, payload, SILO_AAD)
    return decrypted.decode("utf-8")


def redact_secret(text: str, secrets: tuple[str, ...] = ()) -> str:
    """An toan bo token, cookie hoac MONGO_URI truoc khi ghi log / last_error."""
    out = str(text or "")
    for sec in secrets:
        if sec and len(sec) >= 8 and sec in out:
            out = out.replace(sec, "[REDACTED]")
    out = _TOKEN_LIKE_RE.sub("[REDACTED_TOKEN]", out)
    out = re.sub(r"mongodb(\+srv)?://[^\s]+", "mongodb://[REDACTED]", out)
    return out[:300]
