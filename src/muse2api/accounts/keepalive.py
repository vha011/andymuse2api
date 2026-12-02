"""Background session keepalive.

muse.ai sessions expire unless refreshed; this loop renews each account and
merges refreshed cookies back into the pool. Drivers that do not support
renewal simply raise ``FeatureNotImplemented`` and the loop skips them.

Two rules keep unattended accounts alive for the long haul without hammering
upstream (a metronome of session calls is itself a bot signal):

* **Renew by deadline, not by metronome.** The loop still wakes on its
  interval, but that is only a local clock check: an account is renewed
  upstream solely when its stored session-cookie expiry is actually close
  (``renew_before_s``), and never more often than ``min_gap_s``. In steady
  state an account costs roughly one upstream renewal per cookie lifetime.
* **No instant death, and death is not final.** One auth rejection at
  renewal time can be an upstream hiccup, so it only starts a retry streak
  with growing backoff. The account is marked ``INVALID`` only after
  ``invalid_after`` consecutive failures spread over at least
  ``invalid_min_span_s``. An account invalidated this way keeps being
  probed (at the capped backoff) and revives itself on the first success.
  Accounts invalidated any other way (e.g. a session rejected mid-request)
  are never probed: they need fresh cookies.

Per-account bookkeeping lives in ``acc.meta``: ``renew_attempt_at``,
``renewed_at``, ``renew_fail_count``, ``renew_fail_first_at``,
``renew_next_at`` and ``invalid_by_renewal``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass

from ..drivers.base import MuseDriver
from ..errors import FeatureNotImplemented, UpstreamAuthError
from .model import Account, AccountStatus
from .pool import AccountPool, note_wake

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RenewalPolicy:
    renew_before_s: float = 12 * 3600
    """Renew once the session deadline is at most this far away."""
    min_gap_s: float = 3600
    """Never renew an account upstream more often than this (retries excluded)."""
    retry_base_s: float = 600
    retry_max_s: float = 3600
    """Auth-failure retries back off from base, doubling, capped at max."""
    invalid_after: int = 5
    invalid_min_span_s: float = 4 * 3600
    """Invalidation needs at least this many consecutive auth failures AND
    a streak at least this long, so a brief upstream wobble cannot kill an
    account."""


DEFAULT_POLICY = RenewalPolicy()

#: meta keys owned by this module (cleared together on reset / fresh cookies).
RENEWAL_META_KEYS = (
    "renew_attempt_at", "renew_fail_count", "renew_fail_first_at",
    "renew_next_at", "invalid_by_renewal",
)


def clear_renewal_state(acc: Account) -> None:
    for key in RENEWAL_META_KEYS:
        acc.meta.pop(key, None)


def _session_deadline(acc: Account) -> float | None:
    """When this account's session dies if nothing renews it, from the stored
    cookie expiries. Use the earliest known expiry among core session cookies
    (``hatch_sess``, ``hatch_vml``) so a 24h ``hatch_vml`` is never masked by a
    multi-week ``hatch_sess``; fall back to the earliest expiry we know.
    ``None`` when nothing is known (treat as due)."""
    exps = acc.cookie_expires or {}
    session_exps = [float(exps[name]) for name in ("hatch_sess", "hatch_vml") if exps.get(name)]
    if session_exps:
        return min(session_exps)
    if exps:
        return float(min(exps.values()))
    return None


def renewal_due(acc: Account, now: float, policy: RenewalPolicy = DEFAULT_POLICY) -> bool:
    """Whether the keepalive loop should spend an upstream renewal on this
    account at ``now``. Purely local: reads only stored state."""
    meta = acc.meta
    next_at = float(meta.get("renew_next_at") or 0)
    if next_at:
        return now >= next_at  # a retry or revival probe is scheduled
    if acc.status == AccountStatus.INVALID:
        return False
    last = float(meta.get("renew_attempt_at") or 0)
    if last and now - last < policy.min_gap_s:
        return False
    deadline = _session_deadline(acc)
    if deadline is None:
        return True
    return deadline - now <= policy.renew_before_s


async def renew_account(pool: AccountPool, driver: MuseDriver, account_id: str,
                        policy: RenewalPolicy = DEFAULT_POLICY) -> dict:
    """Attempt one upstream renewal now (manual calls always attempt; the
    loop gates attempts through :func:`renewal_due`)."""
    acc = pool.get(account_id)
    if acc is None:
        return {"ok": False, "error": "not found"}
    now = time.time()
    acc.meta["renew_attempt_at"] = now
    try:
        info = await driver.renew_session(acc)
    except FeatureNotImplemented as exc:
        return {"ok": False, "error": exc.message}
    except UpstreamAuthError as exc:
        count = int(acc.meta.get("renew_fail_count") or 0) + 1
        first_at = float(acc.meta.get("renew_fail_first_at") or now)
        if count == 1:
            first_at = now
        delay = min(policy.retry_max_s, policy.retry_base_s * 2 ** (count - 1))
        acc.meta["renew_fail_count"] = count
        acc.meta["renew_fail_first_at"] = first_at
        acc.meta["renew_next_at"] = now + delay
        acc.last_error = exc.message
        invalid = (count >= policy.invalid_after
                   and now - first_at >= policy.invalid_min_span_s)
        if invalid and acc.status != AccountStatus.INVALID:
            acc.status = AccountStatus.INVALID
            acc.meta["invalid_by_renewal"] = True
            log.warning("account %s marked invalid: session renewal refused %d times "
                        "over %.1fh; slow revival probes continue", acc.id, count,
                        (now - first_at) / 3600)
        else:
            log.warning("account %s renewal refused (%d in a row); retry in %ds",
                        acc.id, count, delay)
        await pool.upsert(acc)
        return {"ok": False, "error": exc.message,
                "renew_fail_count": count, "invalid": invalid}

    acc.cookies.update(info.cookies)
    acc.cookie_expires.update(info.cookie_expires)
    acc.meta.update(info.meta)
    acc.meta["renewed_at"] = time.time()
    was_dead = acc.status == AccountStatus.INVALID and acc.meta.get("invalid_by_renewal")
    clear_renewal_state(acc)
    # Keep the attempt stamp: if upstream did not push the deadline out, the
    # min-gap rule is the only thing standing between us and a renewal hammer.
    acc.meta["renew_attempt_at"] = now
    if was_dead:
        acc.status = AccountStatus.ACTIVE
        acc.last_error = None
        log.warning("account %s revived itself: session renewal succeeded again", acc.id)
    note_wake(acc, info.meta)
    await pool.upsert(acc)
    return {"ok": info.ok, "meta": info.meta}


async def keepalive_loop(pool: AccountPool, driver: MuseDriver, interval: float,
                         policy: RenewalPolicy = DEFAULT_POLICY) -> None:
    log.info("keepalive loop started (tick=%ss, renew_before=%ss, min_gap=%ss)",
             interval, policy.renew_before_s, policy.min_gap_s)
    while True:
        await asyncio.sleep(interval)
        now = time.time()
        for acc in pool.all():
            if not acc.enabled:
                continue
            if acc.status == AccountStatus.INVALID and not acc.meta.get("invalid_by_renewal"):
                continue  # dead for a real reason; only fresh cookies revive it
            if not renewal_due(acc, now, policy):
                continue
            try:
                result = await renew_account(pool, driver, acc.id, policy)
                log.info("keepalive %s -> %s", acc.id, result.get("ok"))
            except Exception:  # noqa: BLE001
                log.exception("keepalive failed for %s", acc.id)
