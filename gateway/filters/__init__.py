"""Filter registry. To add a filter: write a Filter subclass and add it to REGISTRY."""

from typing import Any

from ..errors import ApiError
from .base import Filter, FilterContext, FilterResult
from .injection import InjectionCheck
from .pii import PiiMask
from .secrets import CredentialRedaction
from .size_limit import SizeLimit
from .untrusted_output import UntrustedOutput
from .url_guard import UrlGuard

REGISTRY: dict[str, Filter] = {f.name: f for f in (
    SizeLimit(), UrlGuard(), InjectionCheck(), PiiMask(), UntrustedOutput(),
)}
# Run for every tool, whatever its config says.
ALWAYS_OUTPUT: list[Filter] = [CredentialRedaction()]
DEFAULT_FILTERS = ["size_limit", "url_guard", "injection", "pii_mask", "untrusted_output"]


class FilterBlocked(ApiError):
    """A filter refused the call."""

    def __init__(self, name: str, reason: str, status: int, events: list[dict]):
        """Build the error.

        @param name - Filter name
        @param reason - Why it blocked
        @param status - HTTP status to return
        @param events - All filter events so far, for the audit log
        """
        code = "unsafe_output" if status == 502 else "blocked_by_filter"
        super().__init__(status, code, f"blocked by {name}", {"filter": name, "reason": reason})
        self.events = events


def unknown_filters(names: list[str]) -> list[str]:
    """Names that aren't registered.

    @param names - Filter names from a tool config
    @returns - The unknown ones
    """
    return [n for n in names if n not in REGISTRY]


async def run_stage(stage: str, tool: dict, value: Any, secrets: list[str] | None = None
                    ) -> tuple[Any, list[dict], list[dict]]:
    """Run a tool's filters for one stage. Fails closed: a crashing filter denies the call.

    @param stage - "input" or "output"
    @param tool - Tool row
    @param value - Input or output to check
    @param secrets - Credentials to redact on output
    @returns - (possibly changed value, audit events, flags for the agent)
    """
    chosen = [REGISTRY[n] for n in tool["filters"] if n in REGISTRY and REGISTRY[n].stage == stage]
    if stage == "output":
        chosen = ALWAYS_OUTPUT + chosen
    events: list[dict] = []
    flags: list[dict] = []
    for f in chosen:
        try:
            res: FilterResult = await f.run(FilterContext(tool=tool, value=value, secrets=secrets or []))
        except Exception as exc:  # noqa: BLE001
            events.append({"filter": f.name, "action": "error", "reason": type(exc).__name__})
            err = ApiError(500, "filter_error", f"filter {f.name} failed; call denied", {"filter": f.name})
            err.events = events  # type: ignore[attr-defined]
            raise err from exc
        if res.action == "block":
            events.append({"filter": f.name, "action": "blocked", "reason": res.reason})
            raise FilterBlocked(f.name, res.reason, res.status, events)
        if res.action == "modify":
            value = res.value
            events.append({"filter": f.name, "action": "modified", "reason": res.reason})
        elif res.action == "flag":
            events.append({"filter": f.name, "action": "flagged", "reason": res.reason})
            flags.append({"filter": f.name, "reason": res.reason})
    return value, events, flags
