"""Connection pool and schema setup."""

import json
from pathlib import Path

import asyncpg

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


class _Connection(asyncpg.Connection):
    """Pool connection that skips the reset query on release."""

    def get_reset_query(self) -> str:
        """No reset query: the gateway keeps no session state (advisory locks are transaction-scoped).
        Open transactions are still rolled back on release.

        @returns - Empty query
        """
        return ""


async def _init_conn(conn: asyncpg.Connection) -> None:
    """Decode jsonb columns to Python objects.

    @param conn - New pool connection
    """
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str, size: int) -> asyncpg.Pool:
    """Open the pool and apply the schema.

    @param dsn - Postgres address
    @param size - Max pool connections
    @returns - Ready pool
    """
    pool = await asyncpg.create_pool(dsn, min_size=2, max_size=size, init=_init_conn,
                                     connection_class=_Connection)
    async with pool.acquire() as conn:
        async with conn.transaction():
            # Two gateways starting together must not race on CREATE TABLE.
            await conn.execute("SELECT pg_advisory_xact_lock(424242)")
            await conn.execute(SCHEMA)
    return pool
