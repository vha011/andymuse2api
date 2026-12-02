"""Session pre-flight write-back experiment (2026-11-11).

Pins the guards that keep per-job cookie write-back from becoming a new way
to kill accounts: unflagged accounts are never renewed, a rejected session
never reaches the store, an unchanged jar is not rewritten, a rotated jar is
merged update-only and persisted, and the pre-write jar is snapshotted for
rollback (last 5 kept).
"""

from __future__ import annotations

import json

from muse2api.accounts import Account, AccountPool, JsonAccountStore
from muse2api.accounts.preflight import jar_fingerprint, maybe_preflight
from muse2api.drivers.base import SessionInfo
from muse2api.drivers.mock import MockDriver
from muse2api.errors import UpstreamAuthError


class FakeDriver(MockDriver):
    def __init__(self, *, cookies=None, meta=None, exc=None) -> None:
        super().__init__(delay=0)
        self.calls = 0
        self._cookies = cookies or {}
        self._meta = meta if meta is not None else {"session_status": "assigned"}
        self._exc = exc

    async def renew_session(self, account: Account) -> SessionInfo:
        self.calls += 1
        if self._exc is not None:
            raise self._exc
        return SessionInfo(ok=True, cookies=dict(self._cookies), meta=dict(self._meta))


def _flagged(**kw) -> Account:
    acc = Account(id="t1", label="test", cookies={"hatch_sess": "old", "keep": "k"},
                  cookie_expires={"hatch_sess": 111}, **kw)
    acc.meta["wb_preflight"] = True
    return acc


async def _pool(tmp_path, acc: Account) -> AccountPool:
    pool = AccountPool(JsonAccountStore(tmp_path / "accounts.json"))
    await pool.upsert(acc)
    return pool


def _stored(tmp_path) -> dict:
    return json.loads((tmp_path / "accounts.json").read_text())[0]


def _log_lines(tmp_path) -> list[dict]:
    f = tmp_path / "preflight-experiment.log"
    return [json.loads(x) for x in f.read_text().splitlines()] if f.exists() else []


async def test_unflagged_account_is_untouched(tmp_path):
    acc = Account(id="t1", cookies={"hatch_sess": "old"})
    pool = await _pool(tmp_path, acc)
    driver = FakeDriver(cookies={"hatch_sess": "rotated"})
    await maybe_preflight(pool, driver, acc)
    assert driver.calls == 0
    assert _stored(tmp_path)["cookies"]["hatch_sess"] == "old"


async def test_rotated_jar_is_merged_and_persisted(tmp_path):
    acc = _flagged()
    pool = await _pool(tmp_path, acc)
    driver = FakeDriver(cookies={"hatch_sess": "rotated", "hatch_vml": "v"},
                        meta={"session_status": "assigned"})
    await maybe_preflight(pool, driver, acc)
    stored = _stored(tmp_path)
    assert stored["cookies"] == {"hatch_sess": "rotated", "keep": "k", "hatch_vml": "v"}
    assert acc.cookies["hatch_sess"] == "rotated"
    lines = _log_lines(tmp_path)
    assert lines[-1]["writeback"] == "done" and lines[-1]["changed"] is True
    assert lines[-1]["changed_cookies"] == ["hatch_sess", "hatch_vml"]
    snaps = list((tmp_path / "jar-history" / "t1").glob("*.json"))
    assert len(snaps) == 1
    snap = json.loads(snaps[0].read_text())
    assert snap["cookies"]["hatch_sess"] == "old"  # pre-write jar preserved


async def test_unchanged_jar_is_not_rewritten(tmp_path):
    acc = _flagged()
    pool = await _pool(tmp_path, acc)
    same = {"hatch_sess": "old", "keep": "k"}
    driver = FakeDriver(cookies=same)
    await maybe_preflight(pool, driver, acc)
    lines = _log_lines(tmp_path)
    assert lines[-1]["writeback"] == "skipped" and lines[-1]["reason"] == "jar_unchanged"
    assert not (tmp_path / "jar-history").exists()


async def test_auth_rejection_never_writes(tmp_path):
    acc = _flagged()
    pool = await _pool(tmp_path, acc)
    driver = FakeDriver(exc=UpstreamAuthError("session rejected by upstream (HTTP 401)"))
    await maybe_preflight(pool, driver, acc)
    assert _stored(tmp_path)["cookies"]["hatch_sess"] == "old"
    lines = _log_lines(tmp_path)
    assert lines[-1]["result"] == "auth_rejected" and lines[-1]["writeback"] == "skipped"


async def test_missing_session_status_never_writes(tmp_path):
    acc = _flagged()
    pool = await _pool(tmp_path, acc)
    driver = FakeDriver(cookies={"hatch_sess": "rotated"}, meta={})
    await maybe_preflight(pool, driver, acc)
    assert _stored(tmp_path)["cookies"]["hatch_sess"] == "old"
    assert _log_lines(tmp_path)[-1]["reason"] == "no_session_status_in_payload"


def test_fingerprint_is_value_sensitive():
    a = jar_fingerprint({"hatch_sess": "x"}, {})
    b = jar_fingerprint({"hatch_sess": "y"}, {})
    c = jar_fingerprint({"hatch_sess": "x"}, {"hatch_sess": 5})
    assert a != b and a != c
    assert a == jar_fingerprint({"hatch_sess": "x"}, {})


async def test_persist_harvested_cookies_updates_and_snapshots(tmp_path):
    from muse2api.accounts.preflight import persist_harvested_cookies

    acc = Account(id="h1", label="harvest",
                  cookies={"hatch_sess": "s1", "hatch_vml": "v1"},
                  cookie_expires={"hatch_sess": 1000, "hatch_vml": 200})
    pool = await _pool(tmp_path, acc)

    class HarvestDriver(MockDriver):
        async def harvest_cookies(self, account: Account):
            return ({"hatch_sess": "s1", "hatch_vml": "v2"},
                    {"hatch_sess": 1000, "hatch_vml": 900})

    changed = await persist_harvested_cookies(pool, HarvestDriver(delay=0), acc)
    assert changed is True
    stored = _stored(tmp_path)
    assert stored["cookies"]["hatch_vml"] == "v2"
    assert stored["cookie_expires"]["hatch_vml"] == 900
    assert "last_browser_harvest_at" in stored["meta"]
    assert len(list((tmp_path / "jar-history" / "h1").glob("*.json"))) == 1

    # Second call with identical jar is a no-op
    changed2 = await persist_harvested_cookies(pool, HarvestDriver(delay=0), acc)
    assert changed2 is False


def test_session_deadline_respects_short_lived_hatch_vml():
    import time
    from muse2api.accounts.keepalive import renewal_due

    now = time.time()
    # hatch_sess is 14 days away, but hatch_vml expires in 2h -> must be due!
    acc = Account(id="vml1", cookies={"hatch_sess": "s", "hatch_vml": "v"},
                  cookie_expires={"hatch_sess": int(now + 14 * 86400),
                                  "hatch_vml": int(now + 2 * 3600)})
    assert renewal_due(acc, now) is True
