"""Signed webhook delivery for finished tasks.

Each finished task with a ``webhook_url`` gets one POST with the task view as JSON::

    {"event": "video.succeeded", "task": {...same body as GET /v1/videos/{id}...}}

Headers::

    X-Muse2API-Event:     video.succeeded | video.failed | image.succeeded | ...
    X-Muse2API-Task:      task_xxx
    X-Muse2API-Timestamp: unix seconds
    X-Muse2API-Signature: v1=<hex HMAC-SHA256(secret, f"{timestamp}.{raw body}")>

Any 2xx answer counts as delivered; other answers and network errors are retried
with backoff (10s, 30s, 90s, 5m, 15m). The state is kept on the task, so a restart
resumes pending deliveries.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import json
import logging
import socket
import time
import urllib.parse
from collections.abc import Callable

from ..errors import InvalidRequest
from .tasks import Task, task_view

log = logging.getLogger(__name__)

_DELAYS = (0, 10, 30, 90, 300, 900, 1800)


def sign(secret: str, timestamp: int | str, body: bytes) -> str:
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256)
    return "v1=" + mac.hexdigest()


def verify(secret: str, timestamp: str, body: bytes, signature: str, *, tolerance: float = 600) -> bool:
    """Reference check for receivers (also used by the tests)."""
    try:
        if abs(time.time() - int(timestamp)) > tolerance:
            return False
    except ValueError:
        return False
    return hmac.compare_digest(sign(secret, timestamp, body), signature)


def validate_webhook_url(url: str | None) -> str | None:
    if not url:
        return None
    url = url.strip()
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise InvalidRequest("webhook_url must be an http(s) URL")
    return url


async def _assert_allowed_host(hostname: str, allow_private: bool) -> None:
    if allow_private:
        return
    infos = await asyncio.get_running_loop().getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if ip.version == 6 and ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        if (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
                or ip.is_reserved or ip.is_unspecified):
            raise InvalidRequest(
                "webhook host resolves to a private address; set MUSE2API_WEBHOOK_ALLOW_PRIVATE=true "
                "to allow it (e.g. for a Tailscale/WireGuard peer)")


class WebhookSender:
    def __init__(self, secret: str, *, persist: Callable[[], None], timeout: float = 15.0,
                 max_attempts: int = 6, allow_private: bool = False) -> None:
        self.secret = secret
        self.persist = persist
        self.timeout = timeout
        self.max_attempts = max(1, min(max_attempts, len(_DELAYS)))
        self.allow_private = allow_private
        self._jobs: dict[str, asyncio.Task] = {}

    def __call__(self, task: Task) -> None:
        if not task.webhook_url or task.id in self._jobs:
            return
        job = asyncio.create_task(self._deliver(task))
        self._jobs[task.id] = job
        job.add_done_callback(lambda _: self._jobs.pop(task.id, None))

    async def _deliver(self, task: Task) -> None:
        import httpx

        state = task.webhook or {"state": "pending", "attempts": 0}
        task.webhook = state
        event = f"{task.kind}.{task.status.value}"
        body = json.dumps({"event": event, "task": task_view(task)}, ensure_ascii=False).encode()
        url = task.webhook_url or ""
        while state.get("state") == "pending" and state.get("attempts", 0) < self.max_attempts:
            await asyncio.sleep(_DELAYS[state.get("attempts", 0)])
            state["attempts"] = state.get("attempts", 0) + 1
            ts = int(time.time())
            headers = {
                "Content-Type": "application/json",
                "User-Agent": "muse2api-webhook/1",
                "X-Muse2API-Event": event,
                "X-Muse2API-Task": task.id,
                "X-Muse2API-Timestamp": str(ts),
                "X-Muse2API-Signature": sign(self.secret, ts, body),
            }
            try:
                await _assert_allowed_host(urllib.parse.urlparse(url).hostname or "", self.allow_private)
                async with httpx.AsyncClient(timeout=self.timeout, follow_redirects=False) as client:
                    resp = await client.post(url, content=body, headers=headers)
                state["last_status"] = resp.status_code
                if 200 <= resp.status_code < 300:
                    state["state"] = "delivered"
                    state["delivered_at"] = time.time()
                    state.pop("last_error", None)
                else:
                    state["last_error"] = f"HTTP {resp.status_code}"
            except InvalidRequest as exc:
                state["state"] = "failed"
                state["last_error"] = exc.message
            except Exception as exc:  # noqa: BLE001
                state["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
            if state["state"] == "pending" and state["attempts"] >= self.max_attempts:
                state["state"] = "failed"
            self.persist()
        if state.get("state") == "failed":
            log.warning("webhook for %s failed: %s", task.id, state.get("last_error"))

    async def shutdown(self) -> None:
        for job in list(self._jobs.values()):
            job.cancel()
        if self._jobs:
            await asyncio.gather(*self._jobs.values(), return_exceptions=True)
