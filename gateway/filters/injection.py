"""Blocks inputs with path traversal, shell or SQL injection patterns."""

import re
from urllib.parse import unquote

from .base import Filter, FilterContext, FilterResult, walk_strings

PATTERNS = {
    "path_traversal": re.compile(r"(?i)(\.\.[/\\])|(%2e%2e(%2f|%5c|/|\\))|(^|[\s\"'])/etc/(passwd|shadow)\b"),
    "shell": re.compile(
        r"(?i)((;|&&|\|\||\||\n)\s*(rm|cat|curl|wget|bash|sh|nc|ncat|python3?|perl|chmod|chown|kill|whoami|id|env)\b)"
        r"|(\$\([^)]*\))|(`[^`]+`)"),
    "sql": re.compile(
        r"(?i)(['\"]\s*(or|and)\s+['\"]?\w+['\"]?\s*=\s*['\"]?\w+)|(\bunion\s+(all\s+)?select\b)"
        r"|(;\s*(drop|delete|truncate|alter|insert|update)\s)|('\s*--)|(\bor\s+1\s*=\s*1\b)"),
}


class InjectionCheck(Filter):
    """Input filter for injection patterns."""

    name = "injection"
    stage = "input"

    async def run(self, ctx: FilterContext) -> FilterResult:
        """Block on the first matching pattern.

        @param ctx - Tool config and input
        @returns - block or allow
        """
        for path, text in walk_strings(ctx.value):
            for variant in _decoded(text):
                for kind, pattern in PATTERNS.items():
                    if pattern.search(variant):
                        return FilterResult("block", f"{path}: {kind} pattern")
        return FilterResult()


def _decoded(text: str) -> list[str]:
    """The text plus its URL-decoded forms, so %2e%2e%2f and ..%2f match like ../.

    @param text - Input string
    @returns - Distinct variants to scan
    """
    variants = [text]
    for _ in range(2):
        nxt = unquote(variants[-1])
        if nxt == variants[-1]:
            break
        variants.append(nxt)
    return variants
