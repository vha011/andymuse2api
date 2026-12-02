"""Per-account proxy helpers.

An account's ``proxy`` is a URL such as ``http://user:pass@1.2.3.4:8080``,
``http://1.2.3.4:8080`` or ``socks5://1.2.3.4:1080``. Chromium takes the server
part per browser context (``Target.createBrowserContext.proxyServer``); credentials
are answered through ``Fetch.authRequired``. Chromium cannot authenticate to a SOCKS
proxy, so SOCKS URLs must not carry credentials (use an IP-whitelisted SOCKS proxy
or an HTTP proxy with a username/password instead).
"""

from __future__ import annotations

import time
import urllib.parse
from dataclasses import dataclass

from ..errors import InvalidRequest

SCHEMES = ("http", "https", "socks5", "socks5h", "socks4")
IP_CHECK_URL = "https://api.ipify.org?format=json"


@dataclass(frozen=True)
class ProxySpec:
    scheme: str
    host: str
    port: int
    username: str = ""
    password: str = ""

    @property
    def server(self) -> str:
        """``scheme://host:port`` without credentials, as Chromium expects it."""
        scheme = "socks5" if self.scheme == "socks5h" else self.scheme
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"{scheme}://{host}:{self.port}"

    @property
    def has_auth(self) -> bool:
        return bool(self.username or self.password)

    @property
    def url(self) -> str:
        """Full URL with credentials, for httpx."""
        host = f"[{self.host}]" if ":" in self.host else self.host
        cred = ""
        if self.has_auth:
            cred = (urllib.parse.quote(self.username, safe="") + ":"
                    + urllib.parse.quote(self.password, safe="") + "@")
        return f"{self.scheme}://{cred}{host}:{self.port}"


def parse_proxy(value: str | None) -> ProxySpec | None:
    """Parse and validate a proxy URL; ``None``/empty means "no proxy".

    Also accepts the common ``host:port:user:pass`` and ``host:port`` shorthands
    (treated as HTTP)."""
    if value is None:
        return None
    value = value.strip()
    if not value:
        return None
    if "://" not in value:
        parts = value.split(":")
        if len(parts) == 2:
            value = f"http://{parts[0]}:{parts[1]}"
        elif len(parts) == 4:
            user, pw = (urllib.parse.quote(p, safe="") for p in parts[2:])
            value = f"http://{user}:{pw}@{parts[0]}:{parts[1]}"
        else:
            raise InvalidRequest("proxy must look like http://user:pass@host:port or host:port:user:pass")
    u = urllib.parse.urlsplit(value)
    scheme = (u.scheme or "").lower()
    if scheme not in SCHEMES:
        raise InvalidRequest(f"proxy scheme must be one of {', '.join(SCHEMES)}")
    try:
        port = u.port
    except ValueError:
        raise InvalidRequest("proxy port is not a number") from None
    if not u.hostname or not port:
        raise InvalidRequest("proxy needs a host and a port")
    user = urllib.parse.unquote(u.username or "")
    pw = urllib.parse.unquote(u.password or "")
    if scheme.startswith("socks") and (user or pw):
        raise InvalidRequest(
            "Chromium cannot log in to a SOCKS proxy; use an IP-whitelisted SOCKS proxy "
            "or an HTTP proxy with username/password")
    return ProxySpec(scheme, u.hostname, port, user, pw)


def normalize_proxy(value: str | None) -> str:
    spec = parse_proxy(value)
    return spec.url if spec else ""


def mask_proxy(value: str | None) -> str:
    """The proxy URL with its password hidden (for API responses and the dashboard)."""
    try:
        spec = parse_proxy(value)
    except InvalidRequest:
        return "(invalid)"
    if spec is None:
        return ""
    if not spec.has_auth:
        return spec.server
    host = f"[{spec.host}]" if ":" in spec.host else spec.host
    return f"{spec.scheme}://{spec.username}:***@{host}:{spec.port}"


async def check_proxy(value: str, *, timeout: float = 15.0) -> dict:
    """Fetch the public IP seen through ``value``. Never raises for network errors."""
    import httpx

    spec = parse_proxy(value)
    started = time.monotonic()
    try:
        async with httpx.AsyncClient(proxy=spec.url if spec else None, timeout=timeout,
                                     trust_env=spec is None) as client:
            resp = await client.get(IP_CHECK_URL)
            resp.raise_for_status()
            ip = resp.json().get("ip")
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:300],
                "proxy": mask_proxy(value)}
    return {"ok": True, "ip": ip, "latency_ms": int((time.monotonic() - started) * 1000),
            "proxy": mask_proxy(value)}
