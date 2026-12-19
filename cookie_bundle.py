"""Шифрование cookies для хранения защищённой сборки в репозитории.

Репозиторий публичный, поэтому свежие cookies нельзя коммитить открытым
текстом. Шифруем их ключом, производным от секрета Render (MAX_BOT_TOKEN):
на хостинге секрет уже есть в окружении, а в git попадает только шифртекст.
"""

from __future__ import annotations

import base64
import hashlib
import os

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

_PREFIX = b"youmax-cookies-v1\0"


def derive_key(token: str) -> bytes:
    if not token:
        raise ValueError("пустой ключ шифрования cookies")
    return hashlib.sha256(_PREFIX + token.encode("utf-8")).digest()


def encrypt_cookies(token: str, payload: bytes) -> str:
    """Возвращает base64(nonce || AES-GCM ciphertext+tag)."""
    nonce = os.urandom(12)
    ciphertext = AESGCM(derive_key(token)).encrypt(nonce, payload, None)
    return base64.b64encode(nonce + ciphertext).decode("ascii")


def decrypt_cookies(token: str, blob: str) -> bytes:
    raw = base64.b64decode("".join(blob.split()), validate=True)
    if len(raw) < 12 + 16:
        raise ValueError("шифртекст cookies слишком короткий")
    return AESGCM(derive_key(token)).decrypt(raw[:12], raw[12:], None)
