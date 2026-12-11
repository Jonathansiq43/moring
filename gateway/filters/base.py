"""Filter interface and helpers shared by all filters."""

from dataclasses import dataclass, field
from typing import Any, Callable, Iterator


@dataclass
class FilterContext:
    """What a filter gets to look at."""

    tool: dict
    value: Any
    secrets: list[str] = field(default_factory=list)


@dataclass
class FilterResult:
    """A filter's verdict: allow, modify, flag or block."""

    action: str = "allow"
    reason: str = ""
    value: Any = None
    status: int = 400


class Filter:
    """Base class. Subclasses set name/stage and implement run()."""

    name = ""
    stage = ""  # "input" or "output"

    async def run(self, ctx: FilterContext) -> FilterResult:
        """Inspect (and maybe change) the value.

        @param ctx - Tool config and the value to check
        @returns - The verdict
        """
        raise NotImplementedError


def walk_strings(value: Any, path: str = "$") -> Iterator[tuple[str, str]]:
    """Yield (json path, string) for every string in a JSON value, keys included.

    @param value - JSON value
    @param path - Path of value
    @returns - Iterator of (path, text)
    """
    if isinstance(value, str):
        yield path, value
    elif isinstance(value, dict):
        for k, v in value.items():
            yield f"{path}.{k}", str(k)
            yield from walk_strings(v, f"{path}.{k}")
    elif isinstance(value, list):
        for i, v in enumerate(value):
            yield from walk_strings(v, f"{path}[{i}]")


def map_strings(value: Any, fn: Callable[[str], str]) -> Any:
    """Return a copy of a JSON value with fn applied to every string value.

    @param value - JSON value
    @param fn - String transform
    @returns - Transformed copy
    """
    if isinstance(value, str):
        return fn(value)
    if isinstance(value, dict):
        return {k: map_strings(v, fn) for k, v in value.items()}
    if isinstance(value, list):
        return [map_strings(v, fn) for v in value]
    return value
