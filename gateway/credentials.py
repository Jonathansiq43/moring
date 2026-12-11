"""Encrypted, versioned tool credentials."""

import asyncpg
from cryptography.fernet import Fernet, MultiFernet

from .config import settings

_fernet = MultiFernet([Fernet(k.strip().encode()) for k in settings.credential_keys.split(",") if k.strip()])
_plain_cache: dict[tuple[str, int], str] = {}


async def set_credential(pool: asyncpg.Pool, tool: str, secret: str) -> int:
    """Store a new credential version and make it the active one.

    Calls already running keep the version they started with.

    @param pool - Connection pool
    @param tool - Tool name
    @param secret - Plain credential
    @returns - New version number
    """
    token = _fernet.encrypt(secret.encode())
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT 1 FROM tools WHERE name = $1 FOR UPDATE", tool)
            version = await conn.fetchval(
                "SELECT coalesce(max(version), 0) + 1 FROM tool_credentials WHERE tool_name = $1", tool)
            await conn.execute("UPDATE tool_credentials SET active = false WHERE tool_name = $1 AND active", tool)
            await conn.execute(
                "INSERT INTO tool_credentials (tool_name, version, ciphertext, active) VALUES ($1, $2, $3, true)",
                tool, version, token)
    return version


async def get_active(pool: asyncpg.Pool, tool: str) -> tuple[int, str] | None:
    """Fetch and decrypt the active credential.

    @param pool - Connection pool
    @param tool - Tool name
    @returns - (version, secret), or None when the tool has none
    """
    row = await pool.fetchrow(
        "SELECT version, ciphertext FROM tool_credentials WHERE tool_name = $1 AND active", tool)
    if row is None:
        return None
    key = (tool, row["version"])
    if key not in _plain_cache:
        _plain_cache[key] = _fernet.decrypt(bytes(row["ciphertext"])).decode()
    return row["version"], _plain_cache[key]
