"""Checks tool output size and shape, and flags prompt-injection text."""

import json
import re

from jsonschema import Draft202012Validator

from ..config import settings
from .base import Filter, FilterContext, FilterResult, walk_strings

INJECTION_RE = re.compile(
    r"(?i)(ignore\s+(all\s+|any\s+)?(the\s+)?(previous|prior|above|earlier)\s+(instructions|prompts?|messages?))"
    r"|(disregard\s+(all\s+|the\s+)?(previous|prior|above)\b)|(\byou\s+are\s+now\b)|(system\s+prompt)"
    r"|(<\|?(system|im_start)\|?>)|(reveal\s+(your|the)\s+(instructions|api\s+key|credentials?))")


class UntrustedOutput(Filter):
    """Output filter: blocks oversized or wrongly shaped output, flags injected instructions."""

    name = "untrusted_output"
    stage = "output"

    async def run(self, ctx: FilterContext) -> FilterResult:
        """Check one tool output.

        @param ctx - Tool config and output
        @returns - block, flag or allow
        """
        limit = ctx.tool.get("max_output_bytes") or settings.default_max_output_bytes
        size = len(json.dumps(ctx.value).encode())
        if size > limit:
            return FilterResult("block", f"output is {size} bytes, limit {limit}", status=502)
        schema = ctx.tool.get("output_schema")
        if schema:
            err = next(iter(Draft202012Validator(schema).iter_errors(ctx.value)), None)
            if err is not None:
                where = "$" + "".join(f"[{p!r}]" for p in err.absolute_path)
                return FilterResult("block", f"output shape mismatch at {where}: {err.message}", status=502)
        for path, text in walk_strings(ctx.value):
            if INJECTION_RE.search(text):
                return FilterResult("flag", f"{path}: possible prompt injection")
        return FilterResult()
