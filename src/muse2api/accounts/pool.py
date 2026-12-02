"""Account pool: scheduling, per-account concurrency limits, health state and failover.

Usage::

    async with pool.lease(exclude={...}, hint=conversation_key) as lease:
        ... use lease.account ...
        lease.fail(exc)   # optional; success is recorded automatically otherwise
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from typing import Protocol

from ..errors import NoAccountAvailable, UpstreamAuthError, UpstreamQuotaError, UpstreamTimeout
from .model import CAPABILITY_KINDS, Account, AccountStatus
from .quota import exhausted_until, mark_exhausted, used_pct
from .store import AccountStore

log = logging.getLogger(__name__)

WAKE_BLOCK_KIND = "video"
WAKE_BLOCK_SECONDS = 600
"""How long an account whose VM wake was not confirmed is skipped for video: a video
on a VM that is not RUNNING stalls for minutes."""


def _kind_blocked_until(acc: Account, kind: str) -> float:
    return float((acc.meta.get("kind_blocked_until") or {}).get(kind, 0.0))


def note_wake(acc: Account, session_meta: dict) -> None:
    """Apply the VM wake outcome of one session renewal (``session_meta`` is that
    renewal's ``SessionInfo.meta``) through the per-kind block in
    ``meta["kind_blocked_until"]``: an unconfirmed wake blocks video for
    ``WAKE_BLOCK_SECONDS``; a confirmed one lifts that block again, but never a
    longer block set for another reason."""
    ok = session_meta.get("vm_wake_ok")
    if ok is None:  # no wake attempted this time
        return
    now = time.time()
    blocks = {k: t for k, t in (acc.meta.get("kind_blocked_until") or {}).items() if t > now}
    ours = acc.meta.pop("wake_blocked_until", None)
    if not ok:
        until = now + WAKE_BLOCK_SECONDS
        if blocks.get(WAKE_BLOCK_KIND, 0.0) < until:
            blocks[WAKE_BLOCK_KIND] = until
            acc.meta["wake_blocked_until"] = until
            log.warning("account %s vm wake not confirmed (state %s); no video on it for %ds",
                        acc.id, session_meta.get("vm_state_after"), WAKE_BLOCK_SECONDS)
    elif ours is not None and blocks.get(WAKE_BLOCK_KIND) == ours:
        del blocks[WAKE_BLOCK_KIND]
    acc.meta["kind_blocked_until"] = blocks


def note_capability(acc: Account, kind: str | None, ok: bool) -> None:
    """Record what a finished call taught us about an account's capabilities.

    A success proves the kind works, but only fills in an *unknown* flag (an
    explicit admin flag is never overwritten by a success). A capability
    failure (``UpstreamCapabilityError``) is stronger evidence: it sets the
    flag to ``False`` and remembers in ``meta['capability_learned']`` that the
    gateway learned it, so an account reset clears learned flags but keeps
    the ones the admin set on purpose."""
    if kind is None or kind not in CAPABILITY_KINDS:
        return
    if ok:
        if kind not in acc.capabilities:
            acc.capabilities[kind] = True
            log.info("account %s capability '%s' confirmed", acc.id, kind)
        return
    if acc.capabilities.get(kind) is not False:
        acc.capabilities[kind] = False
        learned = dict(acc.meta.get("capability_learned") or {})
        learned[kind] = time.time()
        acc.meta["capability_learned"] = learned
        log.warning("account %s marked incapable of '%s'; that work now routes elsewhere",
                    acc.id, kind)


# ---------------------------------------------------------------- strategies
class Strategy(Protocol):
    def choose(self, candidates: list[Account], hint: str | None) -> Account: ...


class RoundRobinStrategy:
    def __init__(self) -> None:
        self._counter = itertools.count()

    def choose(self, candidates: list[Account], hint: str | None) -> Account:
        ordered = sorted(candidates, key=lambda a: a.id)
        return ordered[next(self._counter) % len(ordered)]


class LRUStrategy:
    def choose(self, candidates: list[Account], hint: str | None) -> Account:
        return min(candidates, key=lambda a: a.last_used_at)


class AffinityStrategy:
    """Sticks a hint (e.g. conversation id / user id) to the account that served it last,
    so a driver can reuse warm browser tabs or upstream threads. Falls back to LRU."""

    def __init__(self, max_entries: int = 4096) -> None:
        self._map: dict[str, str] = {}
        self._max = max_entries
        self._fallback = LRUStrategy()

    def choose(self, candidates: list[Account], hint: str | None) -> Account:
        if hint and (acc_id := self._map.get(hint)):
            for acc in candidates:
                if acc.id == acc_id:
                    return acc
        acc = self._fallback.choose(candidates, hint)
        if hint:
            if len(self._map) >= self._max:
                self._map.pop(next(iter(self._map)))
            self._map[hint] = acc.id
        return acc


class QuotaStrategy:
    """Prefer the account with the most weekly quota left (unknown counts as unused),
    then the least recently used one, so the pool drains evenly over the week."""

    def choose(self, candidates: list[Account], hint: str | None) -> Account:
        return min(candidates, key=lambda a: (round((used_pct(a) or 0.0) / 5), a.last_used_at))


STRATEGIES: dict[str, type] = {
    "quota": QuotaStrategy,
    "round_robin": RoundRobinStrategy,
    "lru": LRUStrategy,
    "affinity": AffinityStrategy,
}


# ---------------------------------------------------------------- pinning
from dataclasses import dataclass, field as _dc_field


@dataclass
class PinRequest:
    """A caller's primary-account pin (round 15: 1 bot = 1 primary account).

    ``account_ref`` is an account id or its exact label (case-insensitive);
    resolution happens against the live pool on every acquire, so a pin set
    before the account is imported starts working once it exists.
    ``key_label`` is only used for the structured failover log line.
    ``kinds`` restricts pinning to those work kinds; empty pins every kind
    (``kind=None`` calls, i.e. chat, count as kind ``"chat"``)."""

    account_ref: str
    key_label: str = ""
    kinds: list[str] = _dc_field(default_factory=list)
    # Failover allowlist: account ids or labels this key may fail over to.
    # Empty = whole pool. Non-empty = failover NEVER leaves this set (the
    # primary itself is always implicitly allowed).
    failover: list[str] = _dc_field(default_factory=list)

    def applies_to(self, kind: str | None) -> bool:
        if not self.kinds:
            return True
        return (kind or "chat") in self.kinds


# ---------------------------------------------------------------- lease
class Lease:
    def __init__(self, account: Account) -> None:
        self.account = account
        self.error: BaseException | None = None

    def fail(self, exc: BaseException) -> None:
        self.error = exc


# ---------------------------------------------------------------- pool
class AccountPool:
    def __init__(
        self,
        store: AccountStore,
        *,
        strategy: str = "lru",
        max_concurrency: int = 1,
        cooldown: float = 120.0,
        acquire_timeout: float = 60.0,
        quota_aware: bool = True,
        quota_stop_pct: float = 98.0,
        quota_fallback: float = 6 * 3600.0,
    ) -> None:
        self.store = store
        self.strategy: Strategy = STRATEGIES[strategy]()
        self.max_concurrency = max(1, max_concurrency)
        self.cooldown = cooldown
        self.acquire_timeout = acquire_timeout
        self.quota_aware = quota_aware
        self.quota_stop_pct = quota_stop_pct
        self.quota_fallback = quota_fallback
        self._accounts: dict[str, Account] = {}
        self._inflight: dict[str, int] = defaultdict(int)
        self._cond = asyncio.Condition()
        self._pin_warned: set[str] = set()
        """Pin refs already warned about (missing/disabled target): warn once each."""

    # ---- lifecycle / CRUD ----
    async def load(self) -> None:
        self._accounts = {a.id: a for a in await self.store.load()}
        log.info("loaded %d account(s)", len(self._accounts))

    async def persist(self) -> None:
        await self.store.save(list(self._accounts.values()))

    def all(self) -> list[Account]:
        return list(self._accounts.values())

    def get(self, account_id: str) -> Account | None:
        return self._accounts.get(account_id)

    async def upsert(self, account: Account) -> Account:
        async with self._cond:
            self._accounts[account.id] = account
            self._cond.notify_all()
        await self.persist()
        return account

    async def remove(self, account_id: str) -> bool:
        async with self._cond:
            removed = self._accounts.pop(account_id, None) is not None
        if removed:
            await self.persist()
        return removed

    def _out_of_quota(self, acc: Account, now: float) -> bool:
        return self.quota_aware and exhausted_until(
            acc, self.quota_stop_pct, self.quota_fallback, now) is not None

    def usable_now(self) -> list[Account]:
        """Accounts that could take work right now (busy ones included)."""
        now = time.time()
        return [a for a in self._accounts.values()
                if a.is_available(now) and not self._out_of_quota(a, now)]

    def capacity(self) -> int:
        """How many requests the pool can run at once right now."""
        return len(self.usable_now()) * self.max_concurrency

    def stats(self) -> dict[str, int]:
        now = time.time()
        return {
            "total": len(self._accounts),
            "available": sum(1 for a in self._accounts.values() if a.is_available(now)),
            "invalid": sum(1 for a in self._accounts.values() if a.status == AccountStatus.INVALID),
            "out_of_quota": sum(1 for a in self._accounts.values()
                                if a.meta.get("quota_exhausted_until", 0) > now
                                or (a.is_available(now) and self._out_of_quota(a, now))),
            "inflight": sum(self._inflight.values()),
            "capacity": self.capacity(),
        }

    # ---- scheduling ----
    def _kind_blocked(self, kind: str | None, now: float) -> set[str]:
        """Ids of accounts still blocked for ``kind`` (see ``note_wake``). Empty when
        every usable account is blocked: a block must never make the kind unusable
        altogether, so then everyone gets tried again."""
        if kind is None:
            return set()
        usable = [a for a in self._accounts.values()
                  if a.enabled and a.status != AccountStatus.INVALID]
        blocked = {a.id for a in usable if _kind_blocked_until(a, kind) > now}
        return set() if len(blocked) == len(usable) else blocked

    def _candidates(
        self, exclude: Iterable[str], kind: str | None = None
    ) -> tuple[list[Account], bool, float | None]:
        """Returns (free candidates, whether a usable account is merely busy, and the
        earliest time a cooling account comes back, if any)."""
        now = time.time()
        excluded = set(exclude) | self._kind_blocked(kind, now)
        free, busy, back_at = [], False, None
        for acc in self._accounts.values():
            if acc.id in excluded or not acc.enabled or acc.status == AccountStatus.INVALID:
                continue
            if not acc.capable_for(kind):
                # Capability flags are explicit routing facts, not load: the
                # account does not count as busy or cooling for this kind.
                continue
            if not acc.is_available(now):  # cooling down
                back_at = acc.cooldown_until if back_at is None else min(back_at, acc.cooldown_until)
                continue
            if self.quota_aware and (until := exhausted_until(
                    acc, self.quota_stop_pct, self.quota_fallback, now)) is not None:
                back_at = until if back_at is None else min(back_at, until)
                continue
            if self._inflight[acc.id] >= self.max_concurrency:
                busy = True
                continue
            free.append(acc)
        return free, busy, back_at

    def has_alternative(self, exclude: Iterable[str], kind: str | None = None,
                        only: set[str] | None = None) -> bool:
        """Whether an enabled, valid account exists outside ``exclude`` (busy or cooling counts)
        that is not blocked for ``kind`` and is capable of it. ``only`` (a pin's
        failover allowlist) restricts the search to those account ids."""
        excluded = set(exclude) | self._kind_blocked(kind, time.time())
        return any(a.id not in excluded and a.enabled and a.status != AccountStatus.INVALID
                   and a.capable_for(kind) and (only is None or a.id in only)
                   for a in self._accounts.values())

    def _capability_starved(self, kind: str | None) -> bool:
        """The pool has accounts, but every enabled, valid one is flagged
        incapable of ``kind`` — waiting or retrying can never help."""
        if kind is None:
            return False
        usable = [a for a in self._accounts.values()
                  if a.enabled and a.status != AccountStatus.INVALID]
        return bool(usable) and not any(a.capable_for(kind) for a in usable)

    # ---- pinning (round 15) ----
    def _resolve_ref(self, ref: str) -> Account | None:
        """Resolve one account ref: exact id first, then exact label
        (case-insensitive). None when it matches nothing."""
        ref = ref.strip()
        if not ref:
            return None
        if (acc := self._accounts.get(ref)) is not None:
            return acc
        folded = ref.casefold()
        for acc in self._accounts.values():
            if acc.label and acc.label.casefold() == folded:
                return acc
        return None

    def resolve_pin(self, pin: PinRequest | None) -> Account | None:
        """Resolve a pin's primary ref to a live account (see ``_resolve_ref``)."""
        if pin is None:
            return None
        return self._resolve_ref(pin.account_ref)

    def _failover_allowed_ids(self, pin: PinRequest, primary: Account | None) -> set[str] | None:
        """Ids a pinned call may be served by, or None for "whole pool".

        The primary is always allowed; every allowlist ref that resolves adds
        its account. Unresolvable refs are ignored (they may be imported later)."""
        if not pin.failover:
            return None
        allowed = {acc.id for ref in pin.failover if (acc := self._resolve_ref(ref))}
        if primary is not None:
            allowed.add(primary.id)
        return allowed

    def _pin_block_reason(self, pin: PinRequest, primary: Account | None,
                          exclude: tuple[str, ...], kind: str | None,
                          now: float) -> str | None:
        """Why the primary cannot take this call right now, or None when it can
        (it may still be busy; the caller treats busy as "wait", not failover)."""
        if primary is None:
            return "primary_not_found"
        if primary.id in exclude:
            return "primary_failed"
        if not primary.enabled or primary.status == AccountStatus.INVALID:
            return "primary_unavailable"
        if not primary.capable_for(kind):
            return "primary_incapable"
        if not primary.is_available(now):  # cooling down after an error
            return "primary_cooling"
        if self._out_of_quota(primary, now):
            return "primary_quota_paused"
        if primary.id in self._kind_blocked(kind, now):
            return "primary_kind_blocked"
        return None

    def _pin_warn_once(self, pin: PinRequest, primary_id: str, reason: str) -> None:
        marker = f"{pin.key_label}|{pin.account_ref}|{reason}"
        if marker not in self._pin_warned:
            self._pin_warned.add(marker)
            log.warning("pin_warning key_label=%s primary_ref=%s primary_id=%s reason=%s "
                        "(treating key as unpinned)", pin.key_label, pin.account_ref,
                        primary_id, reason)

    async def acquire(
        self, *, exclude: Iterable[str] = (), hint: str | None = None,
        kind: str | None = None, pin: PinRequest | None = None
    ) -> Account:
        exclude = tuple(exclude)
        if pin is not None and not pin.applies_to(kind):
            pin = None
        deadline = time.monotonic() + self.acquire_timeout
        async with self._cond:
            while True:
                # Round-15 pinning: a usable primary takes the call before the
                # strategy ever sees the candidate list. A primary that is
                # merely busy (all slots in flight) makes the call WAIT on the
                # normal queue below instead of jumping to another account;
                # only a primary that cannot serve (missing / disabled /
                # invalid / cooling / quota-paused / incapable / already
                # failed on this request) falls over to rotation, with a
                # structured log line naming key, primary, reason, chosen.
                primary = self.resolve_pin(pin) if pin is not None else None
                pin_reason = (self._pin_block_reason(pin, primary, exclude, kind, time.time())
                              if pin is not None else None)
                pin_busy = (pin is not None and pin_reason is None
                            and self._inflight[primary.id] >= self.max_concurrency)
                free, busy, back_at = self._candidates(exclude, kind)
                if pin is not None:
                    allowed = self._failover_allowed_ids(pin, primary)
                    if allowed is not None:
                        # Failover allowlist: rotation candidates outside the
                        # set are invisible to this key, primary included out.
                        free = [a for a in free if a.id in allowed]
                if pin is not None and pin_reason is None and not pin_busy:
                    self._inflight[primary.id] += 1
                    primary.last_used_at = time.time()
                    return primary
                if pin_busy:
                    free, busy = [], True  # wait for the primary's slot
                if free:
                    acc = self.strategy.choose(free, hint)
                    if pin is not None and pin_reason is not None:
                        if pin_reason in ("primary_not_found", "primary_unavailable"):
                            self._pin_warn_once(pin, primary.id if primary else "-", pin_reason)
                        log.warning(
                            "pin_failover key_label=%s primary_id=%s reason=%s chosen=%s kind=%s",
                            pin.key_label, primary.id if primary else pin.account_ref,
                            pin_reason, acc.id, kind or "chat")
                    self._inflight[acc.id] += 1
                    acc.last_used_at = time.time()
                    return acc
                remaining = deadline - time.monotonic()
                back_in = None if back_at is None else back_at - time.time()
                if not busy and back_in is None:
                    if self._capability_starved(kind):
                        raise NoAccountAvailable(
                            f"no account in the pool can do '{kind}' "
                            "(capability routing: every account is flagged incapable of it)")
                    raise NoAccountAvailable("no usable account in pool")
                if remaining <= 0 or (not busy and back_in > remaining):
                    # Nothing frees up before the deadline; say why instead of waiting in vain.
                    reason = "busy" if busy else "cooling down"
                    raise NoAccountAvailable(f"all accounts are {reason}, try again later")
                # Wake on release, or when the soonest cooldown ends (nothing notifies that).
                wait = remaining if back_in is None else min(remaining, max(back_in, 0.05))
                try:
                    await asyncio.wait_for(self._cond.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    continue

    async def release(self, account: Account, error: BaseException | None = None) -> None:
        async with self._cond:
            self._inflight[account.id] = max(0, self._inflight[account.id] - 1)
            self._apply_result(account, error)
            self._cond.notify_all()
        await self.persist()

    def _apply_result(self, acc: Account, error: BaseException | None) -> None:
        if error is None:
            acc.success_count += 1
            acc.last_error = None
            if acc.status == AccountStatus.COOLING:
                acc.status = AccountStatus.ACTIVE
            return
        acc.fail_count += 1
        acc.last_error = str(error)[:500]
        if isinstance(error, UpstreamAuthError):
            acc.status = AccountStatus.INVALID
            log.warning("account %s marked invalid: %s", acc.id, error)
        elif isinstance(error, UpstreamQuotaError):
            until = mark_exhausted(acc, max(self.quota_fallback, self.cooldown, 3600))
            log.warning("account %s out of quota, paused until %s", acc.id,
                        time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(until)))
        elif isinstance(error, UpstreamTimeout):
            # muse.ai being slow says nothing about the account; cooling it down
            # would only fail the other requests running on it in parallel.
            pass
        elif getattr(error, "retryable", False):
            acc.status = AccountStatus.COOLING
            acc.cooldown_until = time.time() + self.cooldown

    @asynccontextmanager
    async def lease(
        self, *, exclude: Iterable[str] = (), hint: str | None = None,
        kind: str | None = None, pin: PinRequest | None = None
    ) -> AsyncIterator[Lease]:
        acc = await self.acquire(exclude=exclude, hint=hint, kind=kind, pin=pin)
        lease = Lease(acc)
        try:
            yield lease
        except (asyncio.CancelledError, GeneratorExit):
            # Client went away; not the account's fault.
            raise
        except BaseException as exc:
            lease.error = lease.error or exc
            raise
        finally:
            await self.release(acc, lease.error)
