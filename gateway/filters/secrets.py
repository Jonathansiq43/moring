"""Removes tool credentials from anything we return or store."""

from typing import Any

from .base import Filter, FilterContext, FilterResult, map_strings

MIN_SECRET_LEN = 4


def redact(value: Any, secrets: list[str]) -> Any:
    """Replace every credential occurrence with [REDACTED].

    @param value - JSON value
    @param secrets - Credential values
    @returns - Redacted copy
    """
    secrets = [s for s in secrets if s and len(s) >= MIN_SECRET_LEN]
    if not secrets:
        return value

    def fn(text: str) -> str:
        """Redact one string.

        @param text - Input text
        @returns - Redacted text
        """
        for s in secrets:
            text = text.replace(s, "[REDACTED]")
        return text

    return map_strings(value, fn)


class CredentialRedaction(Filter):
    """Output filter that strips a credential a tool echoed back. Always on."""

    name = "credential_redaction"
    stage = "output"

    async def run(self, ctx: FilterContext) -> FilterResult:
        """Redact credentials from the tool output.

        @param ctx - Tool config, output and the call's credentials
        @returns - modify when something was redacted, else allow
        """
        out = redact(ctx.value, ctx.secrets)
        if out != ctx.value:
            return FilterResult("modify", "tool output contained its credential", out)
        return FilterResult()
