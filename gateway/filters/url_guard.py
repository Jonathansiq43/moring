"""Blocks URLs that point at internal addresses or use non-web schemes (SSRF)."""

import asyncio
import ipaddress
import re
import socket
from urllib.parse import urlsplit

from ..config import settings
from .base import Filter, FilterContext, FilterResult, walk_strings

URL_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9+.\-]*://[^\s\"'<>]+")
BAD_SCHEME_RE = re.compile(
    r"(?i)(?:^|[\s\"'(<])(?:(?:file|gopher|dict|ftp|ldap|jar|netdoc|smb|sftp|tftp):/|data:[\w.+-]+/)")
BLOCKED_NAMES = {"localhost", "metadata", "metadata.google.internal", "instance-data"}
BLOCKED_SUFFIXES = (".localhost", ".internal", ".local", ".localdomain")
DNS_TIMEOUT_S = 2.0


def _parse_ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Parse an IP literal, including legacy IPv4 forms like 0x7f.1 or 2130706433.

    @param host - Hostname from the URL
    @returns - The address, or None when host is a name
    """
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        pass
    if re.fullmatch(r"[0-9a-fA-FxX.]+", host) and any(c.isdigit() for c in host):
        try:
            return ipaddress.IPv4Address(socket.inet_aton(host))
        except OSError:
            return None
    return None


def ip_is_internal(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """True for anything that isn't a public unicast address.

    @param ip - Address to check
    @returns - Whether to block it
    """
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    return not ip.is_global or ip.is_multicast


async def check_url(url: str, resolve: bool = True) -> str | None:
    """Check one URL.

    @param url - URL text
    @param resolve - Resolve hostnames and check every address
    @returns - Block reason, or None when the URL is fine
    """
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").rstrip(".").lower()
        port = parts.port or (443 if parts.scheme.lower() == "https" else 80)
    except ValueError:
        return "unparseable url"
    if parts.scheme.lower() not in ("http", "https"):
        return f"scheme '{parts.scheme}' not allowed"
    if not host:
        return "url has no host"
    if f"{host}:{port}" in settings.url_allowlist:
        return None
    if host in BLOCKED_NAMES or host.endswith(BLOCKED_SUFFIXES):
        return f"internal hostname '{host}'"
    ip = _parse_ip(host)
    if ip is not None:
        return f"internal address {ip}" if ip_is_internal(ip) else None
    if not resolve:
        return None
    try:
        infos = await asyncio.wait_for(
            asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM), DNS_TIMEOUT_S)
    except (OSError, asyncio.TimeoutError):
        return f"cannot resolve '{host}'"
    for info in infos:
        addr = ipaddress.ip_address(info[4][0].split("%")[0])
        if ip_is_internal(addr):
            return f"'{host}' resolves to internal address {addr}"
    return None


class UrlGuard(Filter):
    """Input filter for SSRF."""

    name = "url_guard"
    stage = "input"

    async def run(self, ctx: FilterContext) -> FilterResult:
        """Block the call if any string in the input holds a bad URL.

        @param ctx - Tool config and input
        @returns - block or allow
        """
        for path, text in walk_strings(ctx.value):
            if BAD_SCHEME_RE.search(text):
                return FilterResult("block", f"{path}: non-web scheme")
            for url in URL_RE.findall(text):
                reason = await check_url(url)
                if reason:
                    return FilterResult("block", f"{path}: {reason}")
        return FilterResult()
