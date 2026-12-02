"""Per-job session pre-flight with cookie write-back (EXPERIMENT, 2026-11-11).

For accounts flagged with ``meta["wb_preflight"] = True`` every gateway lease
first runs the driver's session renewal (HTTP ``GET /api/session`` with the
stored jar, Set-Cookie merged by ``upstream.muse.renew_session``) and — when
the renewal came back healthy and the jar actually changed — merges the
rotated jar back into the account record and persists it. That write-back is
the step 9Router's executor lacks: without it every process restart and every
cold start re-seeds from the frozen import snapshot, which is how the pool
died on 2026-11-10.

Guards (the experiment's three death modes):

* **D1 (no rotation upstream)** — every pre-flight logs whether any cookie
  actually changed (hashes + changed cookie *names* only), so a jar that
  never mutates is visible in the data instead of silently trusted.
* **D2 (concurrent jobs racing write-back)** — a per-account lock serialises
  pre-flight + write-back; the write happens only for a healthy renewal
  (the renew call raises on 401/403/other HTTP errors, so a returned
  ``SessionInfo`` means HTTP 200) whose payload carried a session status,
  and the store write itself is the store's atomic tmp+rename.
* **D3 (corrupt or rejected jar persisted)** — merges are update-only
  (cookies are never deleted, expiries only overwritten by newer ones,
  mirroring ``keepalive.renew_account``); a rejected session never writes;
  and the pre-write jar is snapshotted to ``data/jar-history/<account_id>/``
  (0600, last 5 kept) so any bad write is reversible by hand.

Pre-flight NEVER fails the job it precedes: every exception is logged to
``data/preflight-experiment.log`` (JSON lines, hashes only — never cookie
values) and swallowed. Accounts without the flag cost one dict lookup.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from ..drivers.base import MuseDriver
from ..errors import UpstreamAuthError
from .model import Account
from .pool import AccountPool

log = logging.getLogger(__name__)

FLAG = "wb_preflight"
"""``acc.meta`` key that opts one account into the experiment."""

_KEEP_VERSIONS = 5
_locks: dict[str, asyncio.Lock] = {}


def jar_fingerprint(cookies: dict[str, str], expires: dict[str, int]) -> str:
    """Stable hash of a jar (names, values, expiries) — for logs only."""
    payload = json.dumps(
        {"c": sorted(cookies.items()), "e": sorted(expires.items())},
        ensure_ascii=False, separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _changed_names(before: dict[str, str], after: dict[str, str]) -> list[str]:
    names = [k for k in set(before) | set(after) if before.get(k) != after.get(k)]
    return sorted(names)


def _data_dir(pool: AccountPool) -> Path:
    path = getattr(pool.store, "path", None)
    return Path(path).parent if path is not None else Path("data")


def _append_log(data_dir: Path, entry: dict) -> None:
    entry = {"ts": datetime.now(timezone.utc).isoformat(), **entry}
    try:
        with open(data_dir / "preflight-experiment.log", "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError:
        log.exception("preflight: cannot write experiment log")


def _snapshot_jar(data_dir: Path, acc: Account) -> None:
    """Keep the pre-write jar on disk (0600) so a bad write-back is reversible."""
    try:
        hdir = data_dir / "jar-history" / acc.id
        hdir.mkdir(parents=True, exist_ok=True)
        try:
            hdir.chmod(0o700)
        except OSError:
            pass
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
        target = hdir / f"{stamp}.json"
        payload = {
            "account_id": acc.id,
            "label": acc.label,
            "saved_at": time.time(),
            "reason": "pre-writeback",
            "jar_hash": jar_fingerprint(acc.cookies, acc.cookie_expires),
            "cookies": dict(acc.cookies),
            "cookie_expires": dict(acc.cookie_expires),
        }
        tmp = target.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.chmod(0o600)
        tmp.replace(target)
        versions = sorted(hdir.glob("*.json"))
        for old in versions[:-_KEEP_VERSIONS]:
            old.unlink(missing_ok=True)
    except OSError:
        log.exception("preflight: jar snapshot failed for %s", acc.id)


async def maybe_preflight(pool: AccountPool, driver: MuseDriver, acc: Account) -> None:
    """Renew ``acc``'s session and write the rotated jar back, when flagged.

    Called by the gateway on every lease; a no-op for unflagged accounts.
    Never raises.
    """
    if acc.meta.get(FLAG) is not True:
        return
    lock = _locks.setdefault(acc.id, asyncio.Lock())
    data_dir = _data_dir(pool)
    base = {"account_id": acc.id, "label": acc.label}
    async with lock:
        before_cookies = dict(acc.cookies)
        before_expires = dict(acc.cookie_expires)
        h_before = jar_fingerprint(before_cookies, before_expires)
        try:
            info = await driver.renew_session(acc)
        except UpstreamAuthError as exc:
            # D3: a rejected session must never reach the store.
            _append_log(data_dir, {**base, "event": "preflight",
                                   "result": "auth_rejected",
                                   "error": str(exc)[:200],
                                   "jar_before": h_before, "jar_after": h_before,
                                   "changed": False, "writeback": "skipped",
                                   "reason": "auth_rejected"})
            return
        except Exception as exc:  # noqa: BLE001 — pre-flight must not break jobs
            _append_log(data_dir, {**base, "event": "preflight",
                                   "result": f"error:{type(exc).__name__}",
                                   "error": str(exc)[:200],
                                   "jar_before": h_before, "jar_after": h_before,
                                   "changed": False, "writeback": "skipped",
                                   "reason": "preflight_error"})
            return

        status = (info.meta or {}).get("session_status")
        if not status:
            # HTTP 200 but no recognisable session payload: do not trust the jar.
            _append_log(data_dir, {**base, "event": "preflight",
                                   "result": "no_status",
                                   "session_status": None,
                                   "jar_before": h_before, "jar_after": h_before,
                                   "changed": False, "writeback": "skipped",
                                   "reason": "no_session_status_in_payload"})
            return

        merged_cookies = {**before_cookies, **info.cookies}
        merged_expires = {**before_expires, **info.cookie_expires}
        h_after = jar_fingerprint(merged_cookies, merged_expires)
        changed = h_after != h_before
        names = _changed_names(before_cookies, merged_cookies)
        if not changed:
            _append_log(data_dir, {**base, "event": "preflight", "result": "ok",
                                   "session_status": status,
                                   "jar_before": h_before, "jar_after": h_after,
                                   "changed": False, "writeback": "skipped",
                                   "reason": "jar_unchanged"})
            return

        _snapshot_jar(data_dir, acc)
        acc.cookies.update(info.cookies)
        acc.cookie_expires.update(info.cookie_expires)
        acc.meta["wb_last_writeback"] = {
            "at": time.time(), "session_status": status,
            "jar_before": h_before, "jar_after": h_after,
        }
        try:
            await pool.upsert(acc)
        except Exception as exc:  # noqa: BLE001
            _append_log(data_dir, {**base, "event": "preflight", "result": "ok",
                                   "session_status": status,
                                   "jar_before": h_before, "jar_after": h_after,
                                   "changed": True, "changed_cookies": names,
                                   "writeback": "failed",
                                   "reason": f"persist_error:{type(exc).__name__}"})
            return
        _append_log(data_dir, {**base, "event": "preflight", "result": "ok",
                               "session_status": status,
                               "jar_before": h_before, "jar_after": h_after,
                               "changed": True, "changed_cookies": names,
                               "writeback": "done", "reason": "jar_rotated"})
        log.info("preflight write-back %s: %d cookie(s) rotated (%s)",
                 acc.id, len(names), ", ".join(names))


async def persist_harvested_cookies(pool: AccountPool, driver: MuseDriver, acc: Account) -> bool:
    """Harvest rotated cookies from the live driver (e.g. Chromium CDP) and persist
    them to the account store if anything changed.

    Update-only merge with per-account locking and jar snapshot rollback. Never raises.
    """
    try:
        harvested = await driver.harvest_cookies(acc)
    except Exception:  # noqa: BLE001
        return False
    if not harvested:
        return False
    new_cookies, new_expires = harvested
    if not new_cookies:
        return False

    lock = _locks.setdefault(acc.id, asyncio.Lock())
    data_dir = _data_dir(pool)
    async with lock:
        before_cookies = dict(acc.cookies)
        before_expires = dict(acc.cookie_expires)
        h_before = jar_fingerprint(before_cookies, before_expires)

        merged_cookies = {**before_cookies, **new_cookies}
        merged_expires = dict(before_expires)
        for k, v in (new_expires or {}).items():
            # Update expiry when newer, or when the cookie value itself rotated.
            if v and (v > (before_expires.get(k) or 0) or before_cookies.get(k) != new_cookies.get(k)):
                merged_expires[k] = int(v)

        h_after = jar_fingerprint(merged_cookies, merged_expires)
        if h_after == h_before:
            return False

        names = _changed_names(before_cookies, merged_cookies)
        _snapshot_jar(data_dir, acc)
        acc.cookies.update(merged_cookies)
        acc.cookie_expires.update(merged_expires)
        acc.meta["last_browser_harvest_at"] = time.time()
        try:
            await pool.upsert(acc)
        except Exception:  # noqa: BLE001
            log.exception("cookie harvest persist failed for %s", acc.id)
            return False
        log.info("browser cookie harvest %s: persisted %d updated cookie(s) (%s)",
                 acc.id, len(names), ", ".join(names) or "expiry-only")
        return True
