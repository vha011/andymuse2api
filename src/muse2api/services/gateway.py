"""Gateway: runs driver calls on pooled accounts with automatic failover."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import TypeVar

from ..accounts.model import Account
from ..accounts.pool import AccountPool, Lease, PinRequest, note_capability
from ..accounts import preflight
from ..drivers.base import ChatRequest, ImageRequest, MediaResult, MuseDriver, VideoRequest
from ..errors import UpstreamCapabilityError, UpstreamError
from .request_log import note_account

log = logging.getLogger(__name__)
T = TypeVar("T")

_ANONYMOUS = Account(id="anonymous", label="driver without accounts")


class Gateway:
    def __init__(self, pool: AccountPool, driver: MuseDriver, *, max_failover: int = 2) -> None:
        self.pool = pool
        self.driver = driver
        self.max_failover = max_failover

    @asynccontextmanager
    async def _lease(self, exclude: list[str], hint: str | None,
                     kind: str | None = None,
                     pin: PinRequest | None = None) -> AsyncIterator[Lease]:
        if not self.driver.requires_account and not self.pool.all():
            note_account(_ANONYMOUS.id)
            yield Lease(_ANONYMOUS)
            return
        async with self.pool.lease(exclude=exclude, hint=hint, kind=kind, pin=pin) as lease:
            note_account(lease.account.id)
            await preflight.maybe_preflight(self.pool, self.driver, lease.account)
            yield lease

    def _should_retry(self, exc: UpstreamError, attempt: int, tried: list[str],
                      kind: str | None = None, pin: PinRequest | None = None) -> bool:
        # With no other account to switch to, a retry would only replace the real
        # error with "no usable account in pool". A pin's failover allowlist
        # narrows what counts as an alternative.
        only = None
        if pin is not None:
            only = self.pool._failover_allowed_ids(pin, self.pool.resolve_pin(pin))
        return (exc.retryable and attempt < self.max_failover
                and self.pool.has_alternative(tried, kind, only))

    async def chat_stream(self, req: ChatRequest,
                          pin: PinRequest | None = None) -> AsyncIterator[str]:
        tried: list[str] = []
        for attempt in range(self.max_failover + 1):
            async with self._lease(tried, req.conversation_hint, pin=pin) as lease:
                emitted = False
                try:
                    async for delta in self.driver.chat_stream(lease.account, req):
                        emitted = True
                        yield delta
                    if lease.account.id != _ANONYMOUS.id:
                        await preflight.persist_harvested_cookies(self.pool, self.driver, lease.account)
                    return
                except UpstreamError as exc:
                    lease.fail(exc)
                    tried.append(lease.account.id)
                    # Once text reached the client we cannot transparently switch accounts.
                    if emitted or not self._should_retry(exc, attempt, tried, pin=pin):
                        raise
                    log.warning("chat failed on %s (%s), failing over", lease.account.id, exc)

    async def _run(self, fn: Callable[[Account], Awaitable[T]], hint: str | None = None,
                   kind: str | None = None, pin: PinRequest | None = None) -> T:
        tried: list[str] = []
        for attempt in range(self.max_failover + 1):
            async with self._lease(tried, hint, kind, pin) as lease:
                try:
                    result = await fn(lease.account)
                except UpstreamError as exc:
                    if isinstance(exc, UpstreamCapabilityError) and lease.account.id != _ANONYMOUS.id:
                        # The account cannot do this kind at all: remember it
                        # so the pool routes this kind elsewhere from now on.
                        note_capability(lease.account, kind, False)
                    lease.fail(exc)
                    tried.append(lease.account.id)
                    if not self._should_retry(exc, attempt, tried, kind, pin):
                        raise
                    log.warning("call failed on %s (%s), failing over", lease.account.id, exc)
                else:
                    if lease.account.id != _ANONYMOUS.id:
                        note_capability(lease.account, kind, True)
                        await preflight.persist_harvested_cookies(self.pool, self.driver, lease.account)
                    return result
        raise AssertionError("unreachable")

    async def generate_image(self, req: ImageRequest,
                             pin: PinRequest | None = None) -> list[MediaResult]:
        return await self._run(lambda acc: self.driver.generate_image(acc, req),
                               kind="image", pin=pin)

    async def generate_video(self, req: VideoRequest,
                             pin: PinRequest | None = None) -> MediaResult:
        # A video grown from a first frame is a different capability upstream
        # than text-to-video: accounts exist that allow one but not the other.
        kind = "motion" if req.first_frame is not None else "video"
        return await self._run(lambda acc: self.driver.generate_video(acc, req),
                               kind=kind, pin=pin)
