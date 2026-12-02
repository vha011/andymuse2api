"""Capability routing: per-account flags for image / motion / video work.

Covers the pool filter (explicit ``false`` flags are never routed that kind),
the fail-fast error when no account can do a kind, the gateway's separation
of motion (first frame) from text-to-video, and the auto-learning loop: a
``UpstreamCapabilityError`` flags the account, a success confirms unknown
flags, and an admin reset forgets only the learned flags.
"""
from __future__ import annotations

import time

import pytest

from muse2api.accounts import Account, AccountPool, JsonAccountStore
from muse2api.drivers.base import ImageRequest, InputImage, MediaResult, VideoRequest
from muse2api.drivers.browser.driver import BrowserDriver
from muse2api.drivers.mock import MockDriver
from muse2api.errors import NoAccountAvailable, UpstreamCapabilityError
from muse2api.services.gateway import Gateway


async def _pool(tmp_path, accounts: list[Account], **kw) -> AccountPool:
    pool = AccountPool(JsonAccountStore(tmp_path / "acc.json"),
                       acquire_timeout=30.0, **kw)
    for acc in accounts:
        await pool.upsert(acc)
    return pool


def _acc(aid: str, **kw) -> Account:
    return Account(id=aid, cookies={"hatch_sess": "x"}, **kw)


# ---------------------------------------------------------------- pool level
async def test_flagged_account_skipped_for_that_kind_only(tmp_path):
    pool = await _pool(tmp_path, [
        _acc("a0", capabilities={"video": False}),
        _acc("a1"),
    ], strategy="round_robin")
    for _ in range(3):
        acc = await pool.acquire(kind="video")
        assert acc.id == "a1"
        await pool.release(acc)
    # The same account still serves other kinds.
    seen = set()
    for _ in range(4):
        acc = await pool.acquire(kind="image")
        seen.add(acc.id)
        await pool.release(acc)
    assert seen == {"a0", "a1"}


async def test_motion_and_video_are_separate_flags(tmp_path):
    pool = await _pool(tmp_path, [
        _acc("a0", capabilities={"motion": False}),
        _acc("a1", capabilities={"video": False}),
    ], strategy="round_robin")
    acc = await pool.acquire(kind="motion")
    assert acc.id == "a1"
    await pool.release(acc)
    acc = await pool.acquire(kind="video")
    assert acc.id == "a0"
    await pool.release(acc)


async def test_no_capable_account_fails_fast_with_clear_error(tmp_path):
    pool = await _pool(tmp_path, [
        _acc("a0", capabilities={"video": False}),
        _acc("a1", capabilities={"video": False}),
    ])
    started = time.monotonic()
    with pytest.raises(NoAccountAvailable, match="can do 'video'"):
        await pool.acquire(kind="video")
    # acquire_timeout is 30s; a capability dead-end must not wait it out.
    assert time.monotonic() - started < 5


async def test_unknown_flags_are_allowed(tmp_path):
    pool = await _pool(tmp_path, [_acc("a0")])
    acc = await pool.acquire(kind="video")
    assert acc.id == "a0"
    await pool.release(acc)


# ---------------------------------------------------------------- gateway
class _VideoDriver(MockDriver):
    requires_account = True

    def __init__(self, incapable: set[str]):
        super().__init__(delay=0)
        self.incapable = incapable
        self.calls: list[tuple[str, bool]] = []  # (account id, had first frame)

    async def generate_video(self, account, req):
        self.calls.append((account.id, req.first_frame is not None))
        if account.id in self.incapable:
            raise UpstreamCapabilityError("video is not available for this account")
        return MediaResult(data=b"\x00mock", mime="video/mp4", kind="video")

    async def generate_image(self, account, req):
        return [MediaResult(data=b"\x00mock", mime="image/png", kind="image")]


def _video_req(first_frame: bool = False) -> VideoRequest:
    return VideoRequest(prompt="a fox", model="muse-video",
                        first_frame=InputImage(data=b"x") if first_frame else None)


async def test_gateway_learns_and_reroutes(tmp_path):
    pool = await _pool(tmp_path, [_acc("a0"), _acc("a1")], strategy="round_robin")
    driver = _VideoDriver(incapable={"a0"})
    gw = Gateway(pool, driver, max_failover=2)

    result = await gw.generate_video(_video_req())
    assert result.kind == "video"
    # a0 was tried, flagged incapable, and the work failed over to a1.
    assert pool.get("a0").capabilities.get("video") is False
    assert "video" in (pool.get("a0").meta.get("capability_learned") or {})
    # a1 proved itself: unknown flag became a confirmed true.
    assert pool.get("a1").capabilities.get("video") is True

    driver.calls.clear()
    await gw.generate_video(_video_req())
    # Learned: the second call never touches a0.
    assert [c[0] for c in driver.calls] == ["a1"]


async def test_gateway_motion_uses_motion_flag_not_video(tmp_path):
    pool = await _pool(tmp_path, [
        _acc("a0", capabilities={"motion": False}),
        _acc("a1", capabilities={"video": False}),
    ], strategy="round_robin")
    driver = _VideoDriver(incapable=set())
    gw = Gateway(pool, driver, max_failover=2)

    await gw.generate_video(_video_req(first_frame=True))   # motion -> only a1
    await gw.generate_video(_video_req(first_frame=False))  # video  -> only a0
    assert driver.calls == [("a1", True), ("a0", False)]


async def test_gateway_all_incapable_raises_capability_error(tmp_path):
    pool = await _pool(tmp_path, [_acc("a0")], strategy="round_robin")
    driver = _VideoDriver(incapable={"a0"})
    gw = Gateway(pool, driver, max_failover=2)
    with pytest.raises(UpstreamCapabilityError):
        await gw.generate_video(_video_req())
    assert pool.get("a0").capabilities.get("video") is False
    # And from now on the pool itself refuses fast, before any driver call.
    driver.calls.clear()
    with pytest.raises(NoAccountAvailable, match="can do 'video'"):
        await gw.generate_video(_video_req())
    assert driver.calls == []


async def test_image_kind_learns_image_flag(tmp_path):
    pool = await _pool(tmp_path, [_acc("a0")])
    gw = Gateway(pool, _VideoDriver(incapable=set()), max_failover=1)
    await gw.generate_image(ImageRequest(prompt="a fox", model="muse-image"))
    assert pool.get("a0").capabilities.get("image") is True


# ---------------------------------------------------------------- classifier
@pytest.mark.parametrize("text", [
    "Sorry, video generation is not available in your region.",
    "video_not_available",
    "This feature is not available on your plan.",
    "Image generation is not available for your account.",
])
def test_capability_refusal_detected(text):
    assert BrowserDriver._is_capability_refusal(text) is True


@pytest.mark.parametrize("text", [
    "I can't generate that video of a real person.",
    "I am unable to create this image because it violates the content policy.",
    "Here is a story about a fox instead.",
    "",
])
def test_ordinary_refusal_not_capability(text):
    assert BrowserDriver._is_capability_refusal(text) is False


# ---------------------------------------------------------------- admin API
def _create(client, admin, label="acc", **extra):
    body = {"label": label, "cookies": {"hatch_sess": "s3cret", "hatch_vml": "v"},
            **extra}
    r = client.post("/admin/accounts", json=body, headers=admin)
    assert r.status_code == 200, r.text
    return r.json()["account"]


def test_admin_create_and_patch_capabilities(client, admin):
    acc = _create(client, admin, capabilities={"video": False, "motion": True})
    assert acc["capabilities"] == {"video": False, "motion": True}

    r = client.patch(f"/admin/accounts/{acc['id']}",
                     json={"capabilities": {"video": None, "image": True}}, headers=admin)
    assert r.status_code == 200, r.text
    assert r.json()["account"]["capabilities"] == {"motion": True, "image": True}


def test_admin_rejects_unknown_capability_kind(client, admin):
    r = client.post("/admin/accounts",
                    json={"label": "x", "cookies": {"hatch_sess": "s"},
                          "capabilities": {"chat": False}},
                    headers=admin)
    # The API renders validation failures as 400 invalid_request (its own
    # error format), with the reason spelled out.
    assert r.status_code == 400
    assert "unknown capability kind 'chat'" in r.text


def test_dashboard_has_capability_routing_ui(client):
    r = client.get("/dashboard")
    assert r.status_code == 200
    # The account cards render Routing chips wired to the PATCH endpoint.
    assert "capabilitySection" in r.text
    assert 'data-act="cap"' in r.text
    assert "capabilities" in r.text


def test_dashboard_login_screen_is_minimal(client):
    # The public sign-in screen must not explain where keys live or name the
    # software: just the login form.
    r = client.get("/dashboard")
    assert r.status_code == 200
    assert 'id="login-form"' in r.text
    assert "data/api_key" not in r.text
    assert "next to the server" not in r.text
    assert "Admin console" not in r.text
    assert "<title>Sign in</title>" in r.text


def test_dashboard_rename_ui_and_label_patch(client, admin):
    r = client.get("/dashboard")
    assert r.status_code == 200
    assert 'data-act="rename"' in r.text

    acc = _create(client, admin, label="old-name")
    r = client.patch(f"/admin/accounts/{acc['id']}",
                     json={"label": "new-name"}, headers=admin)
    assert r.status_code == 200, r.text
    assert r.json()["account"]["label"] == "new-name"


def test_reset_clears_learned_flags_but_keeps_admin_flags(client, admin):
    acc = _create(client, admin)
    # Simulate a learned flag plus an admin-set one.
    svc_account = client.app.state.services.pool.get(acc["id"])
    svc_account.capabilities.update({"video": False, "image": False})
    svc_account.meta["capability_learned"] = {"video": time.time()}

    r = client.post(f"/admin/accounts/{acc['id']}/reset", headers=admin)
    assert r.status_code == 200, r.text
    caps = r.json()["account"]["capabilities"]
    assert "video" not in caps       # learned -> forgotten
    assert caps.get("image") is False  # admin-set -> kept
