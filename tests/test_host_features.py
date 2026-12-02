"""Proxy parsing, quota-aware pool, durable task queue and webhook signing."""
import asyncio
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from muse2api.core.proxy import parse_proxy, mask_proxy, normalize_proxy
from muse2api.errors import InvalidRequest, NoAccountAvailable, UpstreamTimeout, UpstreamQuotaError, UpstreamRefused
from muse2api.accounts.model import Account, AccountStatus
from muse2api.accounts.quota import parse_reset, exhausted_until, mark_exhausted
from muse2api.accounts.pool import AccountPool, QuotaStrategy
from muse2api.services.tasks import TaskManager, TaskStatus
from muse2api.services.webhooks import sign, verify


def test_host_features():

    # proxy
    p = parse_proxy("1.2.3.4:8080:us er:p@ss")
    assert p.server == "http://1.2.3.4:8080" and p.username == "us er" and p.password == "p@ss", p
    assert parse_proxy(normalize_proxy("http://u:p%40ss@h.com:3128")).password == "p@ss"
    assert mask_proxy("http://u:secret@h:1") == "http://u:***@h:1"
    assert parse_proxy("socks5://h:1080").server == "socks5://h:1080"
    for bad in ("socks5://u:p@h:1", "ftp://h:1", "nohost", "http://h"):
        try: parse_proxy(bad); raise SystemExit("should fail "+bad)
        except InvalidRequest: pass
    assert parse_proxy("") is None
    a = Account(proxy="http://u:secret@h:1"); assert a.public()["proxy"] == "http://u:***@h:1"
    print("proxy ok")

    # reset parse
    now = time.mktime((2026,11,5,12,0,0,0,0,0))
    def d(ts): return datetime.fromtimestamp(ts, timezone.utc).date().isoformat()
    assert d(parse_reset("Nov 10", now)) == "2026-11-10"
    assert d(parse_reset("Jan 2", now)) == "2027-01-02"
    assert d(parse_reset("10月30日", now)) == "2027-10-30"
    assert d(parse_reset("11月9日", now)) == "2026-11-09"
    assert d(parse_reset("September 30, 2026", now)) == "2026-09-30"
    assert parse_reset("soon", now) is None
    print("reset ok")

    class Store:
        def __init__(s): s.saved=None
        async def load(s): return []
        async def save(s, accs): s.saved=accs

    async def pool_tests():
        pool = AccountPool(Store(), strategy="quota", max_concurrency=2, quota_stop_pct=98, quota_fallback=3600)
        t = time.time()
        full = Account(label="full", meta={"quota": {"weekly_used_pct": 100, "resets_at": "Dec 31", "checked_at": t}})
        half = Account(label="half", meta={"quota": {"weekly_used_pct": 50, "checked_at": t}})
        low = Account(label="low", meta={"quota": {"weekly_used_pct": 10, "checked_at": t}})
        extra = Account(label="extra", meta={"quota": {"weekly_used_pct": 100, "extra_left": "$3.10 left", "checked_at": t}})
        for x in (full, half, low): await pool.upsert(x)
        assert pool.capacity() == 4, pool.capacity()
        acc = await pool.acquire(); assert acc.label == "low", acc.label
        acc2 = await pool.acquire(); assert acc2.label == "low"
        acc3 = await pool.acquire(); assert acc3.label == "half"
        for x in (acc, acc2, acc3): await pool.release(x)
        assert exhausted_until(extra, 98, 3600) is None
        # quota error -> paused till reset
        q = Account(label="q", meta={"quota": {"resets_at": "Dec 31"}})
        await pool.upsert(q)
        pool._inflight[q.id] += 1
        await pool.release(q, UpstreamQuotaError("out"))
        assert q.status == AccountStatus.COOLING and d(q.cooldown_until) == f"{datetime.now().year}-12-31", d(q.cooldown_until)
        print("pool ok", pool.stats())
    asyncio.run(pool_tests())

    async def task_tests():
        tmp = Path(tempfile.mkdtemp())
        cap = {"n": 2}
        tm = TaskManager(tmp/"tasks.json", capacity=lambda: cap["n"], max_attempts=2)
        calls = []
        running = {"now": 0, "max": 0}
        async def handler(task, progress):
            running["now"] += 1; running["max"] = max(running["max"], running["now"])
            try:
                calls.append(task.id)
                await asyncio.sleep(0.2)
                p = task.payload
                if p.get("mode") == "noacc" and task.attempts == 1 and calls.count(task.id) == 1:
                    raise NoAccountAvailable("busy")
                if p.get("mode") == "fail": raise UpstreamTimeout("slow")
                if p.get("mode") == "refuse": raise UpstreamRefused("no")
                data = tm.inputs(task)
                return {"ok": True, "inputs": len(data)}
            finally:
                running["now"] -= 1
        tm.register("video", handler)
        import muse2api.services.tasks as tmod
        tmod._NO_ACCOUNT_RETRY_S = 0.1; tmod._RETRY_BASE_S = 0.1
        notified = []
        tm.notifier = lambda t: notified.append(t.id)
        tm.start()
        ts = [tm.submit("video", {"model": "m"}, payload={"mode": "ok"}, inputs=[(b"abc", "image/png")], owner="k1", webhook_url="http://x") for _ in range(5)]
        na = tm.submit("video", {}, payload={"mode": "noacc"})
        f = tm.submit("video", {}, payload={"mode": "fail"})
        r = tm.submit("video", {}, payload={"mode": "refuse"})
        assert tm.queue_position(ts[0]) in (1, None)
        for _ in range(100):
            await asyncio.sleep(0.1)
            if all(t.finished for t in ts+[na, f, r]): break
        assert running["max"] <= 2, running
        assert all(t.status == TaskStatus.SUCCEEDED and t.result["inputs"] == 1 for t in ts), [t.status for t in ts]
        assert na.status == TaskStatus.SUCCEEDED and na.attempts == 1, (na.status, na.attempts)
        assert f.status == TaskStatus.FAILED and f.attempts == 2, (f.status, f.attempts)
        assert r.status == TaskStatus.FAILED and r.attempts == 1
        assert len(notified) == 5
        assert not (tmp/"task-inputs"/ts[0].id).exists()
        # durability: queued tasks survive restart
        cap["n"] = 0
        q1 = tm.submit("video", {}, payload={"mode": "ok"}, inputs=[(b"x", "image/jpeg")])
        await asyncio.sleep(0.2)
        await tm.shutdown()
        tm2 = TaskManager(tmp/"tasks.json", capacity=lambda: 3)
        tm2.register("video", handler)
        await tm2.load()
        t2 = tm2.get(q1.id); assert t2.status == TaskStatus.QUEUED
        tm2.start()
        for _ in range(50):
            await asyncio.sleep(0.1)
            if t2.finished: break
        assert t2.status == TaskStatus.SUCCEEDED and t2.result["inputs"] == 1, (t2.status, t2.error)
        # running task interrupted by shutdown -> requeued
        slow_started = asyncio.Event()
        async def slow(task, progress):
            slow_started.set(); await asyncio.sleep(10); return {}
        tm2.register("video", slow)
        s1 = tm2.submit("video", {}, payload={})
        await asyncio.wait_for(slow_started.wait(), 5)
        await tm2.shutdown()
        tm3 = TaskManager(tmp/"tasks.json"); tm3.register("video", handler); await tm3.load()
        assert tm3.get(s1.id).status == TaskStatus.QUEUED
        # cancel queued
        assert await tm3.cancel(s1.id) and tm3.get(s1.id).status == TaskStatus.CANCELLED
        print("tasks ok")
    asyncio.run(task_tests())

    body = b'{"a":1}'; ts = int(time.time()); sig = sign("s", ts, body)
    assert verify("s", str(ts), body, sig) and not verify("s", str(ts), b"x", sig)
    print("webhook sign ok")

