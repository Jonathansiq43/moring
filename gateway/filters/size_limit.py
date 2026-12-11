"""Rejects request bodies that are too big or nested too deep, before JSON parsing."""

from .base import Filter, FilterContext, FilterResult


def json_depth_exceeds(raw: bytes, max_depth: int) -> bool:
    """Scan raw JSON for nesting deeper than max_depth without parsing it.

    @param raw - Request body
    @param max_depth - Deepest allowed nesting
    @returns - True when the body nests too deep
    """
    depth = 0
    in_str = False
    escaped = False
    for b in raw:
        if in_str:
            if escaped:
                escaped = False
            elif b == 0x5C:  # backslash
                escaped = True
            elif b == 0x22:  # quote
                in_str = False
        elif b == 0x22:
            in_str = True
        elif b in (0x5B, 0x7B):  # [ {
            depth += 1
            if depth > max_depth:
                return True
        elif b in (0x5D, 0x7D):  # ] }
            depth -= 1
    return False


class SizeLimit(Filter):
    """Listed so tools can name it; it always runs in the request middleware."""

    name = "size_limit"
    stage = "request"

    async def run(self, ctx: FilterContext) -> FilterResult:
        """No-op here; see the middleware in main.py.

        @param ctx - Unused
        @returns - allow
        """
        return FilterResult()
