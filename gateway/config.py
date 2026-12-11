"""Settings read from environment variables."""

import os
from dataclasses import dataclass, field


def _env_float(name: str, default: float) -> float:
    """Read a float env var.

    @param name - Variable name
    @param default - Value when unset
    @returns - Parsed value
    """
    return float(os.environ.get(name, default))


def _env_int(name: str, default: int) -> int:
    """Read an int env var.

    @param name - Variable name
    @param default - Value when unset
    @returns - Parsed value
    """
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    """Gateway settings; every field maps to one env var."""

    database_url: str = field(default_factory=lambda: os.environ.get(
        "DATABASE_URL", "postgresql://gateway:gateway@localhost:5432/gateway"))
    # Default per-attempt tool timeout in seconds; a tool can override it.
    tool_timeout_s: float = field(default_factory=lambda: _env_float("TOOL_TIMEOUT_S", 5.0))
    max_attempts: int = field(default_factory=lambda: _env_int("MAX_ATTEMPTS", 3))
    backoff_base_s: float = field(default_factory=lambda: _env_float("BACKOFF_BASE_S", 0.2))
    backoff_max_s: float = field(default_factory=lambda: _env_float("BACKOFF_MAX_S", 2.0))
    rate_limit: int = field(default_factory=lambda: _env_int("RATE_LIMIT", 10))
    rate_window_s: float = field(default_factory=lambda: _env_float("RATE_WINDOW_S", 60.0))
    breaker_threshold: int = field(default_factory=lambda: _env_int("BREAKER_THRESHOLD", 5))
    breaker_cooldown_s: float = field(default_factory=lambda: _env_float("BREAKER_COOLDOWN_S", 10.0))
    # Extra lease time on top of timeout + backoff before a running call counts as orphaned.
    lease_grace_s: float = field(default_factory=lambda: _env_float("LEASE_GRACE_S", 2.0))
    worker_poll_s: float = field(default_factory=lambda: _env_float("WORKER_POLL_S", 0.25))
    approval_ttl_s: float = field(default_factory=lambda: _env_float("APPROVAL_TTL_S", 300.0))
    max_body_bytes: int = field(default_factory=lambda: _env_int("MAX_BODY_BYTES", 262144))
    max_json_depth: int = field(default_factory=lambda: _env_int("MAX_JSON_DEPTH", 32))
    default_max_output_bytes: int = field(default_factory=lambda: _env_int("MAX_OUTPUT_BYTES", 65536))
    # Comma separated host:port pairs the URL guard lets through (test webhook receivers).
    url_allowlist: tuple[str, ...] = field(default_factory=lambda: tuple(
        h.strip().lower() for h in os.environ.get("URL_GUARD_ALLOWLIST", "").split(",") if h.strip()))
    webhook_secret: str = field(default_factory=lambda: os.environ.get("WEBHOOK_SECRET", "dev-webhook-secret"))
    webhook_max_attempts: int = field(default_factory=lambda: _env_int("WEBHOOK_MAX_ATTEMPTS", 8))
    # Fernet key(s), comma separated, newest first.
    credential_keys: str = field(default_factory=lambda: os.environ.get(
        "CREDENTIAL_KEYS", "8hJ0yq9sYjFZbB7uX0n0m8QvGx3kz7Y8dJ2Vw1uK3cE="))
    seed_file: str = field(default_factory=lambda: os.environ.get("SEED_FILE", ""))
    sync_wait_s: float = field(default_factory=lambda: _env_float("SYNC_WAIT_S", 30.0))
    db_pool_size: int = field(default_factory=lambda: _env_int("DB_POOL_SIZE", 20))
    # POST /calls requests one process works on at once before it answers 503 overloaded; 0 = no limit.
    max_inflight_calls: int = field(default_factory=lambda: _env_int("MAX_INFLIGHT_CALLS", 256))

    def lease_s(self, timeout_s: float) -> float:
        """Lease length for one attempt.

        @param timeout_s - Tool timeout for the attempt
        @returns - Seconds the lease should last
        """
        return timeout_s + self.backoff_max_s + self.lease_grace_s


settings = Settings()
