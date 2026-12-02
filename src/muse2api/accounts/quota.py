"""Quota-aware scheduling helpers.

The browser driver reads Settings -> Usage and returns a snapshot like
``{"plan": "Free plan", "weekly_used_pct": 37.0, "resets_at": "Sep 30", "extra_left": None}``
(stored in ``account.meta["quota"]``). This module turns that snapshot into
scheduling facts: how much of the week is left, and until when an exhausted account
should be skipped.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from .model import Account, AccountStatus

log = logging.getLogger(__name__)

_MONTHS = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}
_EN = re.compile(r"([A-Za-z]{3})[a-z]*\.?\s+(\d{1,2})(?:st|nd|rd|th)?(?:,?\s+(\d{4}))?")
_ZH = re.compile(r"(?:(\d{4})年)?\s*(\d{1,2})月\s*(\d{1,2})[日号號]")
_ISO = re.compile(r"(\d{4})-(\d{2})-(\d{2})")


def parse_reset(text: Any, now: float | None = None) -> float | None:
    """Unix time of the weekly reset described by ``text`` ("Sep 30", "10月30日",
    "2026-10-30", or a unix timestamp). A date without a year is the next occurrence
    (today counts). Returns the start of that day in UTC, or None when unparseable."""
    if text is None or text == "":
        return None
    if isinstance(text, (int, float)):
        return float(text)
    text = str(text).strip()
    today = datetime.fromtimestamp(now or time.time(), tz=timezone.utc).date()
    year = month = day = None
    if m := _ISO.search(text):
        year, month, day = (int(g) for g in m.groups())
    elif m := _ZH.search(text):
        year = int(m.group(1)) if m.group(1) else None
        month, day = int(m.group(2)), int(m.group(3))
    elif (m := _EN.search(text)) and m.group(1).lower() in _MONTHS:
        month, day = _MONTHS[m.group(1).lower()], int(m.group(2))
        year = int(m.group(3)) if m.group(3) else None
    if month is None or day is None:
        return None
    try:
        if year is None:
            candidate = datetime(today.year, month, day, tzinfo=timezone.utc).date()
            if candidate < today - timedelta(days=1):
                candidate = datetime(today.year + 1, month, day, tzinfo=timezone.utc).date()
        else:
            candidate = datetime(year, month, day, tzinfo=timezone.utc).date()
    except ValueError:
        return None
    return datetime(candidate.year, candidate.month, candidate.day, tzinfo=timezone.utc).timestamp()


def used_pct(acc: Account) -> float | None:
    """Weekly usage in percent from the last snapshot (None when never read)."""
    q = acc.meta.get("quota") or {}
    pct = q.get("weekly_used_pct")
    if pct is None and q.get("media_limit"):
        pct = 100.0 * float(q.get("media_used") or 0) / float(q["media_limit"])
    try:
        return None if pct is None else float(pct)
    except (TypeError, ValueError):
        return None


def _has_extra(q: dict) -> bool:
    """Paid extra allowance left (e.g. "$4.20 left") keeps a 100% account usable."""
    extra = q.get("extra_left")
    return bool(extra) and bool(re.search(r"[1-9]", str(extra)))


def reset_at(acc: Account, now: float | None = None) -> float | None:
    return parse_reset((acc.meta.get("quota") or {}).get("resets_at"), now)


def exhausted_until(acc: Account, stop_pct: float, fallback: float,
                    now: float | None = None) -> float | None:
    """Until when the account is out of quota according to its last snapshot, or None
    when it still has room. A snapshot taken before the reset it names expires then."""
    now = now or time.time()
    q = acc.meta.get("quota") or {}
    pct = used_pct(acc)
    if pct is None or pct < stop_pct or _has_extra(q):
        return None
    checked = float(q.get("checked_at") or q.get("fetched_at") or 0)
    until = reset_at(acc, now)
    if until is None:
        until = (checked or now) + fallback
    if checked and until <= checked:
        return None  # stale snapshot from the previous week
    return until if until > now else None


def mark_exhausted(acc: Account, fallback: float, now: float | None = None) -> float:
    """Cool ``acc`` down until its quota resets (or ``fallback`` seconds). Returns the time."""
    now = now or time.time()
    until = reset_at(acc, now)
    if until is None or until <= now:
        until = now + fallback
    acc.status = AccountStatus.COOLING
    acc.cooldown_until = until
    acc.meta["quota_exhausted_until"] = until
    return until


async def quota_refresh_loop(pool, driver, interval: float, stop_pct: float,
                             fallback: float) -> None:
    """Read every account's quota every ``interval`` seconds, so scheduling can skip
    accounts that ran out and prefer the ones with most of the week left."""
    if not getattr(driver.capabilities, "quota", False):
        return
    log.info("quota refresh loop started (interval=%ss)", interval)
    await asyncio.sleep(min(60.0, interval))
    while True:
        for acc in pool.all():
            if not acc.enabled or acc.status == AccountStatus.INVALID:
                continue
            try:
                await refresh_account_quota(pool, driver, acc, stop_pct, fallback)
            except Exception as exc:  # noqa: BLE001  (busy tab, page change, ...)
                log.info("quota read for %s skipped: %s", acc.id, exc)
        await asyncio.sleep(interval)


async def refresh_account_quota(pool, driver, acc: Account, stop_pct: float,
                                fallback: float, *, force: bool = False) -> dict:
    if force and (forget := getattr(driver, "forget_quota", None)):
        forget(acc.id)
    snapshot = await driver.quota(acc)
    acc.meta["quota"] = {"checked_at": time.time(), **snapshot}
    until = exhausted_until(acc, stop_pct, fallback)
    if until is not None and (acc.status != AccountStatus.COOLING or acc.cooldown_until < until):
        acc.status = AccountStatus.COOLING
        acc.cooldown_until = until
        acc.meta["quota_exhausted_until"] = until
        log.warning("account %s at %.0f%% of its weekly quota; paused until %s",
                    acc.id, used_pct(acc) or 0, time.strftime("%Y-%m-%d %H:%M", time.gmtime(until)))
    elif until is None and acc.meta.get("quota_exhausted_until"):
        # A fresh reading shows room again (weekly reset or extra allowance).
        acc.meta.pop("quota_exhausted_until", None)
        if acc.status == AccountStatus.COOLING:
            acc.status = AccountStatus.ACTIVE
            acc.cooldown_until = 0.0
    await pool.upsert(acc)
    return acc.meta["quota"]
