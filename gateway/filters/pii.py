"""Masks emails and phone numbers."""

import re
from typing import Any

from .base import Filter, FilterContext, FilterResult, map_strings

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
# Digit runs with separators; the lookarounds keep UUID segments and timestamps out.
PHONE_RE = re.compile(r"(?<![\w-])\+?\(?\d[\d\s().-]{5,}\d(?![\w-])")
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
IPV4_RE = re.compile(r"\d{1,3}(\.\d{1,3}){3}")


def _phone(m: re.Match) -> str:
    """Replace a phone-looking match, leaving dates and IPs alone.

    @param m - Regex match
    @returns - Replacement text
    """
    text = m.group(0)
    digits = sum(c.isdigit() for c in text)
    has_sep = text.startswith("+") or any(c in text for c in " ()-.")
    if not 7 <= digits <= 15 or not has_sep or DATE_RE.fullmatch(text) or IPV4_RE.fullmatch(text):
        return text
    return "[PHONE]"


def mask_text(text: str) -> str:
    """Mask emails and phone numbers in one string.

    @param text - Input text
    @returns - Masked text
    """
    return PHONE_RE.sub(_phone, EMAIL_RE.sub("[EMAIL]", text))


def mask_value(value: Any) -> Any:
    """Mask every string inside a JSON value.

    @param value - JSON value
    @returns - Masked copy
    """
    return map_strings(value, mask_text)


class PiiMask(Filter):
    """Output filter that masks personal data before it reaches the agent."""

    name = "pii_mask"
    stage = "output"

    async def run(self, ctx: FilterContext) -> FilterResult:
        """Mask the tool output.

        @param ctx - Tool config and output
        @returns - modify when something was masked, else allow
        """
        masked = mask_value(ctx.value)
        if masked != ctx.value:
            return FilterResult("modify", "masked emails/phone numbers", masked)
        return FilterResult()
