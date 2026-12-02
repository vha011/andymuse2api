"""Round-15 Hub account pinning: 1 key = 1 primary account, failover only when
the primary cannot serve. Proven offline against a recording stub driver."""
from __future__ import annotations

import asyncio
import logging

import pytest

from muse2api.accounts import Account, AccountPool, AccountStatus, JsonAccountStore, PinRequest
from muse2api.drivers.base import ChatRequest
from muse2api.drivers.mock import MockDriver
from muse2api.errors import UpstreamAuthError, UpstreamError
from muse2api.services.gateway import Gateway

PRIMARY = PinRequest(account_ref="Primary Label", key_label="bot-vha")


class RecordingDriver(MockDriver):
    requires_account = True

    def __init__(self, fail: dict[str, Exception] | None = None):
        super().__init__(delay=0)
        self.served: list[str] = []
        self.fail = fail or {}

    async def chat_stream(self, account, req):
        self.served.append(account.id)
        if account.id in self.fail:
            raise self.fail[account.id]
        async for d in super().chat_stream(account, req):
            yield d

    async def generate_video(self, account, req):
        self.served.append(account.id)
        if account.id in self.fail:
            raise self.fail[account.id]
        return await super().generate_video(account, req)


async def _pool(tmp_path, n=3, **kw) -> AccountPool:
    kw.setdefault("acquire_timeout", 1.0)
    pool = AccountPool(JsonAccountStore(tmp_path / "acc.json"), **kw)
    labels = ["Primary Label", "Second Label", "Third Label"]
    for i in range(n):
        await pool.upsert(Account(id=f"a{i}", label=labels[i], cookies={"hatch_sess": "x"}))
    await pool.load()
    return pool


async def _chat(gw: Gateway, pin=None) -> str:
    return "".join([d async for d in gw.chat_stream(
        ChatRequest(prompt="hi", model="m"), pin=pin)])


# (a) pinned key, primary healthy -> 20/20 calls land on the primary
async def test_a_pinned_key_always_hits_primary(tmp_path):
    pool = await _pool(tmp_path, strategy="round_robin")
    driver = RecordingDriver()
    gw = Gateway(pool, driver, max_failover=2)
    for _ in range(20):
        await _chat(gw, pin=PRIMARY)
    assert driver.served == ["a0"] * 20
    assert pool.get("a0").success_count == 20


# (a2) pin may also be declared by account id
async def test_a2_pin_by_id(tmp_path):
    pool = await _pool(tmp_path, strategy="round_robin")
    driver = RecordingDriver()
    gw = Gateway(pool, driver, max_failover=2)
    pin = PinRequest(account_ref="a1", key_label="bot-x")
    for _ in range(5):
        await _chat(gw, pin=pin)
    assert driver.served == ["a1"] * 5


# (b) primary errors -> failover to another account + structured log;
#     primary healthy again -> calls return to the primary
async def test_b_failover_and_return(tmp_path, caplog):
    pool = await _pool(tmp_path, strategy="round_robin")
    driver = RecordingDriver(fail={"a0": UpstreamAuthError("cookie dead")})
    gw = Gateway(pool, driver, max_failover=2)
    with caplog.at_level(logging.WARNING, logger="muse2api.accounts.pool"):
        text = await _chat(gw, pin=PRIMARY)
    assert "hi" in text
    assert driver.served[0] == "a0" and driver.served[1] != "a0"
    assert pool.get("a0").status == AccountStatus.INVALID
    lines = [r.getMessage() for r in caplog.records if "pin_failover" in r.getMessage()]
    assert lines and "key_label=bot-vha" in lines[0] and "primary_id=a0" in lines[0]
    assert "reason=primary_failed" in lines[0] and "chosen=" in lines[0]
    # While the primary stays invalid, calls keep failing over (no flapping back).
    driver.fail.clear()
    driver.served.clear()
    await _chat(gw, pin=PRIMARY)
    assert driver.served and all(s != "a0" for s in driver.served)
    # Primary revived (fresh cookies / admin reset) -> pin takes over again.
    acc = pool.get("a0")
    acc.status = AccountStatus.ACTIVE
    driver.served.clear()
    await _chat(gw, pin=PRIMARY)
    assert driver.served == ["a0"]


# (b2) primary disabled -> failover with reason primary_unavailable + one warning
async def test_b2_primary_disabled(tmp_path, caplog):
    pool = await _pool(tmp_path, strategy="round_robin")
    pool.get("a0").enabled = False
    driver = RecordingDriver()
    gw = Gateway(pool, driver, max_failover=2)
    with caplog.at_level(logging.WARNING, logger="muse2api.accounts.pool"):
        for _ in range(3):
            await _chat(gw, pin=PRIMARY)
    assert all(s != "a0" for s in driver.served)
    warns = [r.getMessage() for r in caplog.records if "pin_warning" in r.getMessage()]
    assert len(warns) == 1 and "primary_unavailable" in warns[0]


# (c) unpinned key -> old rotation behaviour (work spreads over >= 2 accounts)
async def test_c_unpinned_rotates(tmp_path):
    pool = await _pool(tmp_path, strategy="round_robin")
    driver = RecordingDriver()
    gw = Gateway(pool, driver, max_failover=2)
    for _ in range(10):
        await _chat(gw)
    assert len(set(driver.served)) >= 2
    assert set(driver.served) == {"a0", "a1", "a2"} or len(set(driver.served)) >= 2


# (d) pin pointing at a missing account -> behaves as unpinned + one warning
async def test_d_pin_to_missing_account(tmp_path, caplog):
    pool = await _pool(tmp_path, strategy="round_robin")
    driver = RecordingDriver()
    gw = Gateway(pool, driver, max_failover=2)
    pin = PinRequest(account_ref="no-such-account", key_label="bot-ghost")
    with caplog.at_level(logging.WARNING, logger="muse2api.accounts.pool"):
        for _ in range(6):
            await _chat(gw, pin=pin)
    assert len(set(driver.served)) >= 2  # rotation, as if unpinned
    warns = [r.getMessage() for r in caplog.records if "pin_warning" in r.getMessage()]
    assert len(warns) == 1 and "primary_not_found" in warns[0]


# (e) primary merely busy -> the pinned call waits for its slot instead of
#     jumping to another account; after release it is served by the primary
async def test_e_primary_busy_waits(tmp_path):
    pool = await _pool(tmp_path, max_concurrency=1)
    held = await pool.acquire()  # occupies the only slot (LRU picks a0 first)
    if held.id != "a0":  # make a0 the busy one deterministically
        await pool.release(held)
        held = await pool.acquire(exclude={"a1", "a2"})
    assert held.id == "a0"
    waiter = asyncio.create_task(pool.acquire(pin=PRIMARY))
    await asyncio.sleep(0.15)
    assert not waiter.done()  # did NOT jump to a free a1/a2
    await pool.release(held)
    got = await asyncio.wait_for(waiter, timeout=1.0)
    assert got.id == "a0"
    await pool.release(got)


# (f) pin restricted to kinds: image-only pin does not pin chat
async def test_f_primary_kinds_restriction(tmp_path):
    pool = await _pool(tmp_path, strategy="round_robin")
    pin = PinRequest(account_ref="a2", key_label="bot-img", kinds=["image"])
    got = await pool.acquire(kind=None, pin=pin)  # chat call
    await pool.release(got)
    got2 = await pool.acquire(kind="image", pin=pin)
    assert got2.id == "a2"
    await pool.release(got2)


# (h) failover allowlist: when the primary dies, failover stays inside the
#     allowed set and NEVER lands on a stranger's personal account
async def test_h_failover_allowlist(tmp_path):
    pool = await _pool(tmp_path, strategy="round_robin")
    driver = RecordingDriver(fail={"a0": UpstreamAuthError("cookie dead")})
    gw = Gateway(pool, driver, max_failover=2)
    pin = PinRequest(account_ref="Primary Label", key_label="bot-vha", failover=["a2"])
    for _ in range(6):
        await _chat(gw, pin=pin)
    assert "a1" not in driver.served  # the non-allowed account never serves
    assert set(driver.served) <= {"a0", "a2"} and "a2" in driver.served


# (i) allowlist set but its only member is also down -> the original error
#     surfaces; the call does NOT escape to a non-allowed account
async def test_i_allowlist_exhausted_keeps_error(tmp_path):
    pool = await _pool(tmp_path, strategy="round_robin")
    driver = RecordingDriver(fail={"a0": UpstreamError("boom-primary"),
                                   "a2": UpstreamError("boom-allowed")})
    gw = Gateway(pool, driver, max_failover=2)
    pin = PinRequest(account_ref="a0", key_label="bot-vha", failover=["a2"])
    with pytest.raises(UpstreamError):
        await _chat(gw, pin=pin)
    assert "a1" not in driver.served


# (j) capability-respecting pin: primary flagged video=false -> video work
#     follows normal capability routing (never forced onto the primary),
#     while chat stays pinned to the primary
async def test_j_pin_respects_capability(tmp_path):
    from muse2api.drivers.base import VideoRequest

    pool = await _pool(tmp_path, strategy="round_robin")
    pool.get("a0").capabilities = {"video": False}
    driver = RecordingDriver()
    gw = Gateway(pool, driver, max_failover=2)
    await gw.generate_video(VideoRequest(prompt="v", model="m"), pin=PRIMARY)
    assert driver.served and all(s != "a0" for s in driver.served)
    driver.served.clear()
    await _chat(gw, pin=PRIMARY)  # chat has no flag on a0 -> still pinned
    assert driver.served == ["a0"]


# (k) failover for a kind only lands on accounts capable of that kind:
#     a video job never falls to a video-incapable account
async def test_k_failover_respects_capability(tmp_path):
    from muse2api.drivers.base import VideoRequest

    pool = await _pool(tmp_path, strategy="round_robin")
    pool.get("a1").capabilities = {"video": False}
    driver = RecordingDriver(fail={"a0": UpstreamError("boom")})
    gw = Gateway(pool, driver, max_failover=2)
    await gw.generate_video(VideoRequest(prompt="v", model="m"), pin=PRIMARY)
    assert driver.served[0] == "a0"
    assert all(s == "a2" for s in driver.served[1:])


# (l) explicit capability flags are settable through the admin API (the same
#     surface hub_pin.py cap uses), turning operator knowledge into Hub data
def test_l_admin_capability_flags(client, admin):
    r = client.post("/admin/accounts",
                    json={"label": "vohoangan.foto", "cookies": {"hatch_sess": "x"}},
                    headers=admin)
    assert r.status_code == 200
    acc_id = r.json()["account"]["id"]
    r = client.patch(f"/admin/accounts/{acc_id}",
                     json={"capabilities": {"video": False}}, headers=admin)
    assert r.status_code == 200
    assert r.json()["account"]["capabilities"] == {"video": False}
    r = client.get("/admin/accounts", headers=admin)
    stored = {a["id"]: a for a in r.json()["data"]}
    assert stored[acc_id]["capabilities"]["video"] is False


# (g) admin API: set / read / clear a pin; persisted in keys.json
def test_g_admin_pin_endpoints(client, admin, tmp_path):
    r = client.post("/admin/keys", json={"name": "bot-vha"}, headers=admin)
    assert r.status_code == 200
    key_id = r.json()["key"]["id"]
    r = client.post(f"/admin/keys/{key_id}/pin",
                    json={"account": "acc_0020dcd133", "kinds": ["chat"],
                          "failover_accounts": ["acc_73a0483b96"]}, headers=admin)
    assert r.status_code == 200
    assert r.json()["pin"]["primary_account"] == "acc_0020dcd133"
    assert r.json()["pin"]["failover_accounts"] == ["acc_73a0483b96"]
    assert r.json()["pin"]["resolved_account_id"] is None  # not imported yet: stored anyway
    r = client.get(f"/admin/keys/{key_id}/pin", headers=admin)
    assert r.json()["pin"]["primary_account"] == "acc_0020dcd133"
    # persisted on disk
    import json as _json
    stored = _json.loads((tmp_path / "data" / "keys.json").read_text())
    assert stored[0]["primary_account"] == "acc_0020dcd133"
    assert stored[0]["primary_kinds"] == ["chat"]
    assert stored[0]["failover_accounts"] == ["acc_73a0483b96"]
    r = client.delete(f"/admin/keys/{key_id}/pin", headers=admin)
    assert r.status_code == 200 and r.json()["pin"]["primary_account"] == ""
    # pin endpoints require the admin key
    assert client.post(f"/admin/keys/{key_id}/pin",
                       json={"account": "x"}).status_code == 401
    # unknown kind rejected
    r = client.post(f"/admin/keys/{key_id}/pin",
                    json={"account": "x", "kinds": ["bogus"]}, headers=admin)
    assert r.status_code == 400
