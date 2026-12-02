"""Session hardening: deadline-driven renewal + no instant invalidation.

Covers the keepalive policy: upstream is only touched when the stored
session deadline is close (and never more often than the min gap), one auth
refusal at renewal starts a backoff streak instead of killing the account,
invalidation needs repeated failures spread over hours, and an account
invalidated by renewal probes on its own and revives on success.
"""
from __future__ import annotations

import asyncio
import contextlib
import time

import pytest

from muse2api.accounts import Account, AccountPool, AccountStatus, JsonAccountStore
from muse2api.accounts.keepalive import (
    RenewalPolicy,
    keepalive_loop,
    renew_account,
    renewal_due,
)
from muse2api.drivers.base import SessionInfo
from muse2api.drivers.mock import MockDriver
from muse2api.errors import UpstreamAuthError

H = 3600.0


class _RenewDriver(MockDriver):
    requires_account = True

    def __init__(self, mode: str = "ok", extend: bool = True):
        super().__init__(delay=0)
        self.mode = mode
        self.extend = extend
        self.calls: dict[str, int] = {}

    async def renew_session(self, account):
        self.calls[account.id] = self.calls.get(account.id, 0) + 1
        if self.mode == "auth":
            raise UpstreamAuthError("session rejected by upstream")
        expires = dict(account.cookie_expires)
        if self.extend:
            expires["hatch_sess"] = int(time.time() + 72 * H)
        return SessionInfo(ok=True, cookies={"hatch_sess": "rotated"},
                           cookie_expires=expires, meta={})


async def _pool(tmp_path, accounts: list[Account]) -> AccountPool:
    pool = AccountPool(JsonAccountStore(tmp_path / "acc.json"), acquire_timeout=0.2)
    for acc in accounts:
        await pool.upsert(acc)
    return pool


def _acc(aid: str, **kw) -> Account:
    kw.setdefault("cookies", {"hatch_sess": "x"})
    return Account(id=aid, **kw)


# ---------------------------------------------------------------- failures
async def test_first_auth_failure_does_not_invalidate(tmp_path):
    pool = await _pool(tmp_path, [_acc("a0")])
    driver = _RenewDriver(mode="auth")
    before = time.time()
    res = await renew_account(pool, driver, "a0")
    acc = pool.get("a0")
    assert res["ok"] is False and res["invalid"] is False
    assert acc.status == AccountStatus.ACTIVE
    assert acc.meta["renew_fail_count"] == 1
    # First retry is scheduled one base delay (600s) out.
    assert before + 590 <= acc.meta["renew_next_at"] <= time.time() + 610


async def test_backoff_doubles_and_caps(tmp_path):
    pool = await _pool(tmp_path, [_acc("a0")])
    driver = _RenewDriver(mode="auth")
    policy = RenewalPolicy(retry_base_s=100, retry_max_s=250)
    delays = []
    for _ in range(4):
        t0 = time.time()
        await renew_account(pool, driver, "a0", policy)
        delays.append(pool.get("a0").meta["renew_next_at"] - t0)
    assert delays[0] == pytest.approx(100, abs=3)
    assert delays[1] == pytest.approx(200, abs=3)
    assert delays[2] == pytest.approx(250, abs=3)  # capped
    assert delays[3] == pytest.approx(250, abs=3)


async def test_invalidation_needs_count_and_span(tmp_path):
    now = time.time()
    # Enough failures but too short a streak: still alive.
    pool = await _pool(tmp_path, [_acc("a0", meta={
        "renew_fail_count": 4, "renew_fail_first_at": now - 600})])
    res = await renew_account(pool, _RenewDriver(mode="auth"), "a0")
    assert res["invalid"] is False
    assert pool.get("a0").status == AccountStatus.ACTIVE

    # Enough failures spread over enough hours: invalid, but flagged as
    # renewal-caused so the loop keeps probing it.
    pool2 = await _pool(tmp_path / "p2", [_acc("a0", meta={
        "renew_fail_count": 4, "renew_fail_first_at": now - 5 * H})])
    res = await renew_account(pool2, _RenewDriver(mode="auth"), "a0")
    acc = pool2.get("a0")
    assert res["invalid"] is True
    assert acc.status == AccountStatus.INVALID
    assert acc.meta["invalid_by_renewal"] is True


async def test_success_revives_and_clears_streak(tmp_path):
    pool = await _pool(tmp_path, [_acc("a0",
                                       status=AccountStatus.INVALID,
                                       meta={"renew_fail_count": 7,
                                             "renew_fail_first_at": time.time() - 9 * H,
                                             "renew_next_at": time.time() - 1,
                                             "invalid_by_renewal": True})])
    res = await renew_account(pool, _RenewDriver(mode="ok"), "a0")
    acc = pool.get("a0")
    assert res["ok"] is True
    assert acc.status == AccountStatus.ACTIVE
    assert acc.cookies["hatch_sess"] == "rotated"
    assert "renew_fail_count" not in acc.meta
    assert "invalid_by_renewal" not in acc.meta
    assert acc.meta["renewed_at"] > 0


# ---------------------------------------------------------------- due gating
def test_renewal_due_rules():
    now = time.time()
    far = _acc("far", cookie_expires={"hatch_sess": int(now + 72 * H)})
    near = _acc("near", cookie_expires={"hatch_sess": int(now + 1 * H)})
    unknown = _acc("unknown")
    assert renewal_due(far, now) is False
    assert renewal_due(near, now) is True
    assert renewal_due(unknown, now) is True
    # Min gap: a near-deadline account renewed a minute ago waits.
    just = _acc("just", cookie_expires={"hatch_sess": int(now + 1 * H)},
                meta={"renew_attempt_at": now - 60})
    assert renewal_due(just, now) is False
    # A scheduled retry rules over everything else.
    retry = _acc("retry", cookie_expires={"hatch_sess": int(now + 72 * H)},
                 meta={"renew_next_at": now - 1})
    assert renewal_due(retry, now) is True
    notyet = _acc("notyet", meta={"renew_next_at": now + 600})
    assert renewal_due(notyet, now) is False


async def _run_loop(pool, driver, seconds=0.24):
    task = asyncio.create_task(keepalive_loop(pool, driver, 0.05))
    await asyncio.sleep(seconds)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_loop_touches_upstream_only_when_due(tmp_path):
    now = time.time()
    pool = await _pool(tmp_path, [
        _acc("far", cookie_expires={"hatch_sess": int(now + 72 * H)}),
        _acc("near", cookie_expires={"hatch_sess": int(now + 1 * H)}),
        _acc("dead", status=AccountStatus.INVALID,
             cookie_expires={"hatch_sess": int(now + 1 * H)}),
        _acc("probe", status=AccountStatus.INVALID,
             meta={"invalid_by_renewal": True, "renew_next_at": now - 1}),
    ])
    driver = _RenewDriver(mode="ok")
    await _run_loop(pool, driver)
    assert driver.calls.get("far", 0) == 0
    assert driver.calls.get("near", 0) >= 1
    assert driver.calls.get("dead", 0) == 0  # invalid for other reasons: hands off
    assert driver.calls.get("probe", 0) >= 1
    assert pool.get("probe").status == AccountStatus.ACTIVE  # self-revived


async def test_loop_min_gap_prevents_hammering(tmp_path):
    # Upstream renews the session but does NOT push the expiry out: without a
    # min gap the loop would renew on every tick.
    now = time.time()
    pool = await _pool(tmp_path, [
        _acc("a0", cookie_expires={"hatch_sess": int(now + 1 * H)})])
    driver = _RenewDriver(mode="ok", extend=False)
    await _run_loop(pool, driver, seconds=0.24)
    assert driver.calls.get("a0", 0) == 1


# ---------------------------------------------------------------- admin API
def test_renew_endpoint_and_reset_clears_state(client, admin):
    r = client.post("/admin/accounts",
                    json={"label": "x", "cookies": {"hatch_sess": "s"}}, headers=admin)
    acc_id = r.json()["account"]["id"]
    r = client.post(f"/admin/accounts/{acc_id}/renew", headers=admin)
    assert r.status_code == 200 and r.json()["ok"] is True

    acc = client.app.state.services.pool.get(acc_id)
    acc.meta.update({"renew_fail_count": 3, "renew_next_at": time.time() + 60,
                     "invalid_by_renewal": True})
    r = client.post(f"/admin/accounts/{acc_id}/reset", headers=admin)
    assert r.status_code == 200
    meta = r.json()["account"]["meta"]
    assert "renew_fail_count" not in meta
    assert "invalid_by_renewal" not in meta


def test_dashboard_has_session_health_ui(client):
    r = client.get("/dashboard")
    assert r.status_code == 200
    assert "sessionSection" in r.text
