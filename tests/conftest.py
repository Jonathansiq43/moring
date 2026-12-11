"""Test harness: real Postgres, stub tools and gateway processes we can kill.

Postgres comes from TEST_DATABASE_URL (Compose) or an embedded pgserver (local run).
"""

import os
import socket
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import asyncpg
import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
# Test traffic is all local; an HTTP proxy from the environment must not sit in the middle.
os.environ["NO_PROXY"] = os.environ["no_proxy"] = "*"
WEBHOOK_SECRET = "test-webhook-secret"

# Short timeouts so retries, leases and breakers play out in seconds.
TEST_ENV = {
    "TOOL_TIMEOUT_S": "2",
    "MAX_ATTEMPTS": "3",
    "BACKOFF_BASE_S": "0.1",
    "BACKOFF_MAX_S": "0.4",
    "LEASE_GRACE_S": "0.5",
    "BREAKER_THRESHOLD": "3",
    "BREAKER_COOLDOWN_S": "1.5",
    "WORKER_POLL_S": "0.1",
    "APPROVAL_TTL_S": "3",
    "WEBHOOK_SECRET": WEBHOOK_SECRET,
    "SYNC_WAIT_S": "15",
}


def free_port() -> int:
    """A free local TCP port.

    @returns - Port number
    """
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_http(url: str, proc: subprocess.Popen, log: Path, timeout: float = 40) -> None:
    """Wait until url answers 200.

    @param url - Health URL
    @param proc - Process serving it
    @param log - Its log file, shown on failure
    @param timeout - Seconds to wait
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"process exited:\n{log.read_text()[-3000:]}")
        try:
            if httpx.get(url, timeout=1).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{url} not ready:\n{log.read_text()[-3000:]}")


class Proc:
    """A uvicorn process with its own port and log file."""

    def __init__(self, app: str, env: dict, log_dir: Path, name: str):
        """Configure it; call start() to run.

        @param app - ASGI app path
        @param env - Extra environment
        @param log_dir - Where logs go
        @param name - Log file prefix
        """
        self.app = app
        self.env = {**os.environ, "PYTHONPATH": str(ROOT), **env}
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log = log_dir / f"{name}-{self.port}.log"
        self.proc: subprocess.Popen | None = None

    def start(self) -> "Proc":
        """Start and wait for /health.

        @returns - self
        """
        out = open(self.log, "ab")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", self.app, "--host", "127.0.0.1", "--port", str(self.port),
             "--no-access-log"], cwd=ROOT, env=self.env, stdout=out, stderr=subprocess.STDOUT)
        wait_http(self.url + "/health", self.proc, self.log)
        return self

    def kill(self) -> None:
        """Hard kill (SIGKILL / TerminateProcess): no cleanup runs."""
        if self.proc and self.proc.poll() is None:
            if os.name == "nt":
                # A venv python.exe on Windows is a launcher; the server is its child.
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(self.proc.pid)], capture_output=True)
            else:
                self.proc.kill()
            self.proc.wait(10)


@pytest.fixture(scope="session")
def log_dir(tmp_path_factory) -> Path:
    """Folder for process logs.

    @param tmp_path_factory - pytest factory
    """
    return tmp_path_factory.mktemp("logs")


@pytest.fixture(scope="session")
def admin_url(tmp_path_factory) -> str:
    """URL of a Postgres server we may create databases on."""
    url = os.environ.get("TEST_DATABASE_URL")
    if url:
        yield url
        return
    import pgserver
    server = pgserver.get_server(str(ROOT / ".pgdata-test"), cleanup_mode="stop")
    yield server.get_uri()


def _db_url(admin: str, name: str) -> str:
    """Same server, other database.

    @param admin - Admin URL
    @param name - Database name
    @returns - URL
    """
    base, _, _ = admin.rpartition("/")
    return f"{base}/{name}"


@pytest.fixture(scope="session")
def make_db(admin_url):
    """Factory: create a fresh empty database and return its URL."""
    import asyncio

    def make(name: str) -> str:
        """Drop and recreate a database.

        @param name - Database name
        @returns - URL
        """
        async def go():
            """Run the DDL."""
            conn = await asyncpg.connect(admin_url)
            try:
                await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
                await conn.execute(f'CREATE DATABASE "{name}"')
            finally:
                await conn.close()
        # A thread, because async tests call this from inside a running loop.
        with ThreadPoolExecutor(1) as ex:
            ex.submit(asyncio.run, go()).result()
        return _db_url(admin_url, name)
    return make


@pytest.fixture(scope="session")
def stubs(log_dir):
    """Stub tools process."""
    p = Proc("stubs.app:app", {"WEBHOOK_SECRET": WEBHOOK_SECRET}, log_dir, "stubs").start()
    yield p
    p.kill()


@pytest.fixture(scope="session")
def spawn(stubs, log_dir):
    """Factory for gateway processes; all are killed at the end."""
    procs: list[Proc] = []

    def make(db_url: str, start: bool = True, **env) -> Proc:
        """Build (and start) a gateway.

        @param db_url - Database URL
        @param start - Start it now
        @param env - Extra env overrides
        @returns - Proc
        """
        full = {**TEST_ENV, "DATABASE_URL": db_url, "URL_GUARD_ALLOWLIST": f"127.0.0.1:{stubs.port}", **env}
        p = Proc("gateway.main:app", {k: str(v) for k, v in full.items()}, log_dir, "gateway")
        procs.append(p)
        return p.start() if start else p
    yield make
    for p in procs:
        p.kill()


@pytest.fixture(scope="session")
def db_url(make_db) -> str:
    """Main test database."""
    return make_db("gwtest")


@pytest.fixture(scope="session")
def gateway(spawn, db_url) -> Proc:
    """The shared gateway most tests use."""
    return spawn(db_url)


@pytest.fixture
async def client(gateway):
    """Async HTTP client for the shared gateway."""
    async with httpx.AsyncClient(base_url=gateway.url, timeout=30) as c:
        yield c


@pytest.fixture
async def db(db_url):
    """Direct database connection, for tampering and inspection."""
    conn = await asyncpg.connect(db_url)
    yield conn
    await conn.close()


def uid(prefix: str) -> str:
    """Unique, valid tool or agent name.

    @param prefix - Readable prefix
    @returns - Name
    """
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


class Stubs:
    """Helpers for talking to the stub tools."""

    def __init__(self, url: str):
        """Point at the stubs process.

        @param url - Stubs base URL
        """
        self.url = url

    async def stats(self, bucket: str) -> dict:
        """Counters for a bucket.

        @param bucket - Bucket name
        @returns - Stats
        """
        async with httpx.AsyncClient() as c:
            return (await c.get(f"{self.url}/_stats", params={"bucket": bucket})).json()

    async def config(self, bucket: str, **cfg) -> None:
        """Set bucket config.

        @param bucket - Bucket name
        @param cfg - Config values
        """
        async with httpx.AsyncClient() as c:
            (await c.post(f"{self.url}/_config", params={"bucket": bucket}, json=cfg)).raise_for_status()

    async def webhooks(self, bucket: str) -> list[dict]:
        """Webhook deliveries received.

        @param bucket - Bucket name
        @returns - Deliveries
        """
        async with httpx.AsyncClient() as c:
            return (await c.get(f"{self.url}/webhooks/received", params={"bucket": bucket})).json()["deliveries"]


@pytest.fixture(scope="session")
def stub(stubs) -> Stubs:
    """Stub helper."""
    return Stubs(stubs.url)


SCHEMAS = {
    "echo": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
    "slow": {"type": "object"},
    "flaky": {"type": "object"},
    "pii": {"type": "object"},
    "hostile": {"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]},
    "destructive": {"type": "object", "properties": {"record_id": {"type": "string"}}, "required": ["record_id"]},
}


async def make_tool(c: httpx.AsyncClient, stubs_url: str, kind: str, agents: list[str] | None = None,
                    **overrides) -> str:
    """Register a uniquely named tool pointing at a stub bucket of its own, and grant it to agents.

    @param c - Client for the gateway
    @param stubs_url - Stubs base URL
    @param kind - Stub route: echo, slow, flaky, pii, hostile, destructive
    @param agents - Agents allowed to call it
    @param overrides - Tool fields to override
    @returns - Tool name (also the stub bucket)
    """
    name = uid(kind)
    body = {"name": name, "url": f"{stubs_url}/{kind}?bucket={name}", "input_schema": SCHEMAS[kind],
            "risk": "destructive" if kind == "destructive" else "read", **overrides}
    r = await c.post("/tools", json=body)
    assert r.status_code == 201, r.text
    for a in agents or []:
        current = (await c.get(f"/agents/{a}/permissions")).json()["tools"]
        r = await c.put(f"/agents/{a}/permissions", json={"tools": current + [name]})
        assert r.status_code == 200, r.text
    return name


async def call(c: httpx.AsyncClient, agent: str, tool: str, inp: dict, key: str | None = None,
               **extra) -> httpx.Response:
    """POST /calls.

    @param c - Gateway client
    @param agent - Agent ID
    @param tool - Tool name
    @param inp - Input
    @param key - Idempotency key
    @param extra - mode, webhook_url
    @returns - Response
    """
    headers = {"X-Agent-Id": agent}
    if key:
        headers["Idempotency-Key"] = key
    return await c.post("/calls", json={"tool": tool, "input": inp, **extra}, headers=headers)


async def wait_final(c: httpx.AsyncClient, agent: str, call_id: str, timeout: float = 20) -> dict:
    """Poll a call until it is final.

    @param c - Gateway client
    @param agent - Owning agent
    @param call_id - Call ID
    @param timeout - Seconds
    @returns - Final call view
    """
    import asyncio
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = await c.get(f"/calls/{call_id}", headers={"X-Agent-Id": agent})
        body = r.json()
        if body["status"] in ("succeeded", "failed", "rejected", "expired"):
            return body
        await asyncio.sleep(0.1)
    raise AssertionError(f"call {call_id} not final: {body}")
