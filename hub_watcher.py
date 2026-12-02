#!/usr/bin/env python3
"""Hub workspace watcher — READ-ONLY edition (runs on the Hub/Pool VPS).

WHY READ-ONLY (changed 2026-11-11, Founder-approved):
The previous edition polled every account with muse2api's own
upstream.muse.renew_session(). That call MERGES rotated Set-Cookie
values into a fresh jar and returns it — but the old watcher read only
the status metadata and threw the rotated jar away, while running every
10 minutes (far more often than keepalive renews). If upstream revokes
the pre-rotation cookie, the watcher itself kept the pool pinned to a
dead cookie. Session state now has exactly ONE owner — the muse2api
process (gateway + keepalive), which persists what it rotates.

This watcher therefore makes NO upstream calls. It derives each
account's state purely from the Hub's own bookkeeping in
data/accounts.json:

  - status == "invalid"                     -> "auth_error"
  - success_count grew since the last check -> "assigned"
    (a real generation succeeded inside the interval: proven live)
  - status == "active", no last_error,
    success_count > 0                       -> "assigned"
    (clean record: enabled, in rotation, no error tail)
  - anything else                           -> "unavailable"

On the FIRST observed unavailable->assigned flip of an outage episode
it writes ONE trigger record into the state file (latch: exactly once
per episode; re-arms only after the previous trigger was dispatched
AND a new full outage is observed). A separate dispatcher (on the
pool-3 host) watches for the pending trigger and creates An An's redo
job through the VHA forwarder queue — the bot key never leaves the
bot machine.

This script NEVER prints or stores credential values: account records
are loaded in-process via muse2api's account store and only status
fields are recorded. It never writes accounts.json.

State : ~/muse2api/data/hub-watcher-state.json
Log   : ~/muse2api/data/hub-watcher.log  (transitions + trigger events)
Ack   : ~/muse2api/data/hub-watcher-ack.json  (written by the dispatcher)
Test  : HUB_WATCHER_STATE / HUB_WATCHER_LOG env overrides +
        --simulate-assigned (pretend every account is assigned).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

HOME = Path.home()
MUSE2API = HOME / "muse2api"
sys.path.insert(0, str(MUSE2API / "src"))
DATA = MUSE2API / "data"
STATE = Path(os.environ.get("HUB_WATCHER_STATE", DATA / "hub-watcher-state.json"))
LOGF = Path(os.environ.get("HUB_WATCHER_LOG", DATA / "hub-watcher.log"))
ACK = DATA / "hub-watcher-ack.json"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def log(msg: str) -> None:
    line = f"{now_iso()} {msg}"
    try:
        LOGF.parent.mkdir(parents=True, exist_ok=True)
        with open(LOGF, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass
    print(line, flush=True)


def load_state() -> dict:
    try:
        return json.loads(STATE.read_text(encoding="utf-8"))
    except Exception:
        return {"accounts": {}, "episode_open": False, "latch_fired": False,
                "trigger": None, "seeded_at": None, "updated_at": None}


def save_state(st: dict) -> None:
    STATE.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(STATE.parent), prefix=".hw-state.",
                               suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False, indent=2)
        os.replace(tmp, STATE)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


async def check_one(acc, simulate_assigned: bool,
                    prev_entry: dict) -> tuple[str, dict]:
    """Derive one account's status from local bookkeeping only.

    No upstream call is made and nothing is written back to the
    account store: rotated cookies belong to the muse2api process.
    """
    entry = {"label": acc.label, "status": "unavailable",
             "vm_id_present": False, "vm_state": "readonly",
             "success_count": int(getattr(acc, "success_count", 0) or 0)}
    if simulate_assigned:
        entry.update(status="assigned", vm_id_present=True,
                     vm_state="RUNNING", simulated=True)
        return acc.id, entry

    prev_success = prev_entry.get("success_count")
    raw_status = getattr(acc, "status", "") or ""
    status_field = raw_status.value if hasattr(raw_status, "value") else str(raw_status)
    last_error = getattr(acc, "last_error", None)

    if not getattr(acc, "enabled", True):
        entry["status"] = "disabled"
    elif status_field == "invalid":
        entry["status"] = "auth_error"
    elif prev_success is not None and entry["success_count"] > prev_success:
        # A real generation succeeded since the previous check.
        entry["status"] = "assigned"
        entry["vm_id_present"] = True
    elif (status_field == "active" and not last_error
            and entry["success_count"] > 0):
        # In rotation with a clean record (no error tail).
        entry["status"] = "assigned"
        entry["vm_id_present"] = True
    else:
        entry["status"] = "unavailable"
    return acc.id, entry


async def check_all(simulate_assigned: bool, prev: dict) -> dict:
    from muse2api.accounts.store import JsonAccountStore
    store = JsonAccountStore(DATA / "accounts.json")
    accounts = await store.load()
    pairs = await asyncio.gather(
        *(check_one(a, simulate_assigned, prev.get(a.id, {}))
          for a in accounts))
    return dict(pairs)


def merge_ack(st: dict) -> None:
    """Fold a dispatcher ack (job created) into the trigger record."""
    try:
        ack = json.loads(ACK.read_text(encoding="utf-8"))
    except Exception:
        return
    trg = st.get("trigger")
    if (trg and ack.get("trigger_id") == trg.get("trigger_id")
            and trg.get("status") == "pending_dispatch"):
        trg["status"] = "dispatched"
        trg["job_id"] = ack.get("job_id")
        trg["dispatched_at"] = ack.get("dispatched_at")
        log(f"WATCHER_TRIGGER_DISPATCHED trigger={trg['trigger_id']} "
            f"job={ack.get('job_id')}")
    try:
        ACK.unlink()
    except OSError:
        pass


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--simulate-assigned", action="store_true",
                    help="TEST ONLY: pretend all accounts are assigned")
    args = ap.parse_args()

    st = load_state()
    merge_ack(st)
    prev = st.get("accounts", {})
    results = await check_all(args.simulate_assigned, prev)
    ts = now_iso()

    any_assigned = False
    for acc_id, e in results.items():
        e["checked_at"] = ts
        old = prev.get(acc_id, {})
        e["since"] = old.get("since", ts) if old.get("status") == e["status"] else ts
        if old.get("status") != e["status"]:
            log(f"ACCOUNT_STATUS {e['label']}({acc_id}): "
                f"{old.get('status', '(new)')} -> {e['status']} "
                f"vm_id={'yes' if e['vm_id_present'] else 'no'} "
                f"vm_state={e['vm_state']}")
        if e["status"] == "assigned":
            any_assigned = True
    st["accounts"] = results
    st["updated_at"] = ts

    if st.get("seeded_at") is None:
        st["seeded_at"] = ts
        st["episode_open"] = not any_assigned
        # Seeded mid-recovery: no outage was observed, so never fire.
        st["latch_fired"] = bool(any_assigned)
        if any_assigned:
            log("WATCHER_SEEDED accounts already assigned — latch closed "
                "(no observed transition)")
        else:
            log("WATCHER_SEEDED during outage — latch armed")
    elif any_assigned:
        if st.get("episode_open") and not st.get("latch_fired"):
            acc_id, acc = next(
                ((i, r) for i, r in results.items()
                 if r["status"] == "assigned"), (None, None))
            stamp = "".join(c for c in ts if c.isalnum())[:16]
            trg = {"trigger_id": f"trg-{stamp}",
                   "fired_at": ts,
                   "account_id": acc_id,
                   "account_label": acc["label"] if acc else None,
                   "status": "pending_dispatch",
                   "job_id": None,
                   "simulated": bool(args.simulate_assigned)}
            st["trigger"] = trg
            st["latch_fired"] = True
            st["episode_open"] = False
            log(f"WATCHER_TRIGGER_FIRED trigger={trg['trigger_id']} "
                f"account={trg['account_label']} — redo dispatch pending")
    else:
        # No account assigned: an outage is (still) in progress.
        if (st.get("latch_fired")
                and (st.get("trigger") is None
                     or st["trigger"].get("status") == "dispatched")):
            st["latch_fired"] = False
            st["trigger"] = None
            log("WATCHER_REARMED new outage episode "
                "(previous trigger dispatched)")
        st["episode_open"] = True

    save_state(st)
    print(json.dumps({
        "any_assigned": any_assigned,
        "statuses": {v["label"]: v["status"] for v in results.values()},
        "trigger": (st.get("trigger") or {}).get("status"),
    }, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
