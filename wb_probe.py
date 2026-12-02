#!/usr/bin/env python3
"""Write-back experiment survival probe (2026-11-11).

One probe run, for the flagged test account only:

1. Session check with muse2api's OWN upstream call
   (``upstream.muse.renew_session``, wake_vm=False) — records session
   status / vm presence and whether the check itself rotated the jar
   (hashes only; the probe never writes cookies back itself).
2. One REAL minimal generation through the Hub's public API using the
   dedicated probe key (pinned to the test account, failover restricted
   to it, so the call can only ever be served by that account): an async
   image task, polled to completion. Passing through the gateway means
   the call itself exercises the pre-flight write-back hook.
3. Appends one JSON line to data/wb-probe.log and one "probe" line to
   data/preflight-experiment.log with the verdict fields.

Verdict reading: ``generation_ok: true`` at +24h and +48h with
``writebacks_observed`` > 0 in the experiment log = the write-back
mechanism is keeping the account alive. ``session_status`` auth_error /
generation failing while the experiment log shows zero jar rotations
(``preflight`` lines with ``changed: false`` throughout) = the rotation
hypothesis is falsified.

Never prints or stores credential values.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

HOME = Path.home()
MUSE2API = HOME / "muse2api"
sys.path.insert(0, str(MUSE2API / "src"))
DATA = MUSE2API / "data"
ACCOUNT_ID = "acc_f541291969"
BASE = "http://127.0.0.1:18610"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def jar_hash(cookies: dict, expires: dict) -> str:
    payload = json.dumps({"c": sorted(cookies.items()), "e": sorted(expires.items())},
                         ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def append(path: Path, entry: dict) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def count_writebacks() -> int:
    logf = DATA / "preflight-experiment.log"
    if not logf.exists():
        return 0
    n = 0
    for line in logf.read_text(encoding="utf-8").splitlines():
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if e.get("account_id") == ACCOUNT_ID and e.get("writeback") == "done":
            n += 1
    return n


async def session_check() -> dict:
    from muse2api.accounts.store import JsonAccountStore
    from muse2api.errors import UpstreamAuthError
    from muse2api.upstream.muse import renew_session

    store = JsonAccountStore(DATA / "accounts.json")
    accounts = await store.load()
    acc = next((a for a in accounts if a.id == ACCOUNT_ID), None)
    if acc is None:
        return {"ok": False, "error": "account_not_found"}
    before = jar_hash(acc.cookies, acc.cookie_expires)
    try:
        info = await renew_session(acc.cookies, wake_vm=False,
                                   proxy=acc.proxy or None, timeout=20.0)
    except UpstreamAuthError:
        return {"ok": False, "session_status": "auth_error", "jar_hash": before}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "session_status": f"check_error:{type(exc).__name__}",
                "jar_hash": before}
    merged = {**acc.cookies, **info.cookies}
    merged_exp = {**acc.cookie_expires, **info.cookie_expires}
    after = jar_hash(merged, merged_exp)
    meta = info.meta or {}
    return {
        "ok": True,
        "session_status": meta.get("session_status"),
        "vm_id_present": bool(meta.get("vm_id")),
        "vm_state": meta.get("vm_state"),
        "jar_hash": before,
        "jar_rotated_by_check": after != before,
    }


def generation_call() -> dict:
    import httpx

    kf = json.loads((DATA / "wb-probe-key.json").read_text())
    secret = kf["secret"]
    out: dict = {"ok": False}
    t0 = time.time()
    with httpx.Client(timeout=30) as c:
        r = c.post(f"{BASE}/v1/images/generations",
                   headers={"Authorization": f"Bearer {secret}"},
                   json={"model": "muse-image",
                         "prompt": "a simple red circle on a white background",
                         "n": 1, "async": True, "response_format": "url"})
        out["submit_status"] = r.status_code
        if r.status_code != 200:
            out["error"] = r.text[:160]
            return out
        task_id = r.json().get("id")
        out["task_id"] = task_id
        while time.time() - t0 < 600:
            time.sleep(10)
            rp = c.get(f"{BASE}/v1/images/generations/{task_id}",
                       headers={"Authorization": f"Bearer {secret}"})
            body = rp.json()
            st = body.get("status")
            if st in ("succeeded", "failed", "cancelled"):
                out["task_status"] = st
                out["task_error"] = str(body.get("error"))[:160]
                data = body.get("data") or (body.get("result") or {}).get("data") or []
                out["ok"] = st == "succeeded" and bool(data and data[0].get("url"))
                break
        else:
            out["task_status"] = "timeout_600s"
        out["elapsed_s"] = round(time.time() - t0, 1)
    return out


async def main() -> None:
    label = sys.argv[1] if len(sys.argv) > 1 else "manual"
    check = await session_check()
    gen = generation_call()
    entry = {
        "ts": now_iso(),
        "probe": label,
        "account_id": ACCOUNT_ID,
        "session_ok": check.get("ok"),
        "session_status": check.get("session_status"),
        "vm_id_present": check.get("vm_id_present"),
        "jar_rotated_by_check": check.get("jar_rotated_by_check"),
        "generation_ok": gen.get("ok"),
        "task_status": gen.get("task_status"),
        "task_id": gen.get("task_id"),
        "gen_elapsed_s": gen.get("elapsed_s"),
        "gen_error": gen.get("error") or gen.get("task_error"),
        "writebacks_observed": count_writebacks(),
    }
    append(DATA / "wb-probe.log", entry)
    append(DATA / "preflight-experiment.log", {"event": "probe", **entry})
    print(json.dumps(entry, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
