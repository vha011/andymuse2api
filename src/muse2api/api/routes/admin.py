"""Admin API: account pool management, status, tasks, client keys and the request log.

The ``/dashboard`` page is built on these endpoints, and so is the browser
extension for one-click cookie import (served by ``GET /admin/extension.zip``).
"""

from __future__ import annotations

import io
import time
import zipfile
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Depends, Query
from fastapi.responses import Response

from ... import __version__
from ...accounts.keepalive import clear_renewal_state, renew_account
from ...accounts.model import Account, AccountStatus
from ...accounts.quota import refresh_account_quota
from ...core.proxy import check_proxy, mask_proxy, normalize_proxy
from ...auth.keys import ApiKey
from ...errors import InvalidRequest, Muse2APIError, NotFound
from ...services.container import Services
from ...upstream.muse import missing_session_cookies
from ..deps import get_services, require_admin_key
from ..schemas import (AccountCreate, AccountsImportRequest, AccountUpdate, KeyCreate,
                       KeyUpdate, PinSet)

router = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(require_admin_key)])

EXTENSION_DIR = Path(__file__).resolve().parents[2] / "web" / "extension"
"""Unpacked Chrome extension that imports muse.ai cookies into this gateway."""


def parse_cookies(value: dict[str, str] | str | list[dict]) -> tuple[dict[str, str], dict[str, int]]:
    """Normalise the three cookie import formats into ``(cookies, cookie_expires)``.

    ``cookie_expires`` maps cookie name -> unix expiry seconds; only cookie-export
    lists carry expiry info, the other formats return an empty dict.
    """
    if isinstance(value, dict):
        return dict(value), {}
    if isinstance(value, str):
        cookies: dict[str, str] = {}
        for part in value.split(";"):
            part = part.strip()
            if not part or "=" not in part:
                continue
            name, _, val = part.partition("=")
            name = name.strip()
            if name:
                cookies[name] = val.strip()
        return cookies, {}
    if isinstance(value, list):
        cookies, expires = {}, {}
        for i, entry in enumerate(value):
            if not isinstance(entry, dict) or not entry.get("name"):
                raise InvalidRequest(f"cookies[{i}] must be an object with 'name' and 'value'")
            name = str(entry["name"])
            cookies[name] = str(entry.get("value", ""))
            exp = entry.get("expirationDate")
            if exp is not None:
                try:
                    expires[name] = int(float(exp))
                except (TypeError, ValueError):
                    raise InvalidRequest(f"cookies[{i}].expirationDate is not a number") from None
        return cookies, expires
    raise InvalidRequest("cookies must be a dict, a raw 'Cookie' header string, or a cookie-export list")


def _build_account(item: AccountCreate) -> Account:
    """Build an Account from a create payload, normalising the cookie format first."""
    cookies, expires = parse_cookies(item.cookies)
    cookies = {k: v for k, v in cookies.items() if v}
    expires = {k: v for k, v in expires.items() if k in cookies}
    if not cookies:
        raise InvalidRequest("cookies must not be empty")
    return Account(label=item.label, cookies=cookies,
                   cookie_expires={**expires, **item.cookie_expires}, enabled=item.enabled,
                   proxy=normalize_proxy(item.proxy),
                   capabilities=dict(item.capabilities))


def _get(svc: Services, account_id: str) -> Account:
    acc = svc.pool.get(account_id)
    if acc is None:
        raise NotFound(f"account '{account_id}' not found")
    return acc


@router.get("/status")
async def status(svc: Services = Depends(get_services)) -> dict:
    return {
        "version": __version__,
        "driver": await svc.driver.health(),
        "capabilities": svc.driver.capabilities.__dict__,
        "accounts": svc.pool.stats(),
        "tasks": svc.tasks.stats(),
    }


@router.get("/accounts")
async def list_accounts(svc: Services = Depends(get_services)) -> dict:
    return {"data": [a.public() for a in svc.pool.all()]}


@router.post("/accounts")
async def create_account(body: AccountCreate, svc: Services = Depends(get_services)) -> dict:
    acc = _build_account(body)
    await svc.pool.upsert(acc)
    return {"account": acc.public(), "missing_cookies": missing_session_cookies(acc.cookies)}


@router.post("/accounts/import")
async def import_accounts(body: AccountsImportRequest,
                          svc: Services = Depends(get_services)) -> dict:
    """Import several accounts in one request; a failing entry does not abort the batch."""
    results = []
    for i, item in enumerate(body.accounts):
        try:
            acc = _build_account(item)
        except Muse2APIError as e:
            results.append({"index": i, "ok": False, "error": e.message, "code": e.code})
            continue
        await svc.pool.upsert(acc)
        results.append({"index": i, "ok": True, "account": acc.public(),
                        "missing_cookies": missing_session_cookies(acc.cookies)})
    return {"data": results}


@router.patch("/accounts/{account_id}")
async def update_account(account_id: str, body: AccountUpdate,
                         svc: Services = Depends(get_services)) -> dict:
    acc = _get(svc, account_id)
    if body.label is not None:
        acc.label = body.label
    if body.enabled is not None:
        acc.enabled = body.enabled
    if body.cookies is not None:
        acc.cookies = {k: v for k, v in body.cookies.items() if v}
        # Fresh cookies give an invalid account another chance.
        acc.status = AccountStatus.ACTIVE
        acc.last_error = None
        clear_renewal_state(acc)
    if body.cookie_expires is not None:
        acc.cookie_expires = body.cookie_expires
    if body.proxy is not None:
        # The browser driver notices the change and reopens the account's tabs.
        acc.proxy = normalize_proxy(body.proxy)
    if body.capabilities is not None:
        # Merge: true/false sets the flag, null removes it (back to unknown).
        # A flag the admin touches is no longer "learned", so a later reset
        # will not clear it.
        learned = dict(acc.meta.get("capability_learned") or {})
        for kind, flag in body.capabilities.items():
            if flag is None:
                acc.capabilities.pop(kind, None)
            else:
                acc.capabilities[kind] = flag
            learned.pop(kind, None)
        acc.meta["capability_learned"] = learned
    await svc.pool.upsert(acc)
    return {"account": acc.public()}


@router.delete("/accounts/{account_id}")
async def delete_account(account_id: str, svc: Services = Depends(get_services)) -> dict:
    if not await svc.pool.remove(account_id):
        raise NotFound(f"account '{account_id}' not found")
    return {"deleted": account_id}


@router.post("/accounts/{account_id}/reset")
async def reset_account(account_id: str, svc: Services = Depends(get_services)) -> dict:
    acc = _get(svc, account_id)
    acc.status, acc.cooldown_until, acc.last_error = AccountStatus.ACTIVE, 0.0, None
    acc.meta.pop("kind_blocked_until", None)  # e.g. video after an unconfirmed VM wake
    acc.meta.pop("wake_blocked_until", None)
    # Reset also forgets capability flags the gateway learned on its own;
    # flags the admin set deliberately stay.
    for kind in list((acc.meta.pop("capability_learned", {}) or {}).keys()):
        acc.capabilities.pop(kind, None)
    # And any renewal failure streak: a reset account starts with a clean slate.
    clear_renewal_state(acc)
    await svc.pool.upsert(acc)
    return {"account": acc.public()}


@router.post("/accounts/{account_id}/renew")
async def renew(account_id: str, svc: Services = Depends(get_services)) -> dict:
    _get(svc, account_id)
    return await renew_account(svc.pool, svc.driver, account_id)


@router.get("/accounts/{account_id}/quota")
async def account_quota(account_id: str, refresh: bool = False,
                        svc: Services = Depends(get_services)) -> dict:
    """Ask the active driver for the account's quota snapshot and persist it in ``meta``.

    The browser driver caches each account's snapshot for 30 minutes
    (``MUSE2API_QUOTA_CACHE_S``); ``?refresh=1`` reads the page again. It answers
    409 while every tab of the account is serving a request. Drivers that do not
    implement ``MuseDriver.quota`` raise ``FeatureNotImplemented`` (HTTP 501).
    """
    acc = _get(svc, account_id)
    s = svc.settings
    quota = await refresh_account_quota(svc.pool, svc.driver, acc, s.quota_stop_pct,
                                        s.quota_exhausted_cooldown, force=refresh)
    return {"account_id": acc.id, "quota": quota,
            "paused_until": acc.meta.get("quota_exhausted_until")}


@router.post("/accounts/{account_id}/proxy-check")
async def account_proxy_check(account_id: str, svc: Services = Depends(get_services)) -> dict:
    """The public IP muse.ai sees for this account, plus other accounts on the same proxy."""
    acc = _get(svc, account_id)
    proxy = acc.proxy or svc.settings.browser_proxy
    result = await check_proxy(proxy)
    if not proxy:
        result["note"] = "no proxy: the server's own IP is used"
    shared = [a.id for a in svc.pool.all() if a.id != acc.id and a.proxy and a.proxy == acc.proxy]
    acc.meta["proxy_check"] = {"at": time.time(), **{k: result.get(k) for k in ("ok", "ip", "error")}}
    await svc.pool.upsert(acc)
    return {"account_id": acc.id, **result, "shared_with": shared}


@router.get("/proxies")
async def proxy_overview(svc: Services = Depends(get_services)) -> dict:
    """Accounts grouped by proxy, to spot accounts that share an IP."""
    groups: dict[str, list[str]] = {}
    for a in svc.pool.all():
        groups.setdefault(mask_proxy(a.proxy) or "(server IP)", []).append(a.label or a.id)
    return {"data": [{"proxy": k, "accounts": v, "count": len(v)} for k, v in groups.items()]}


@router.get("/webhook-secret")
async def webhook_secret(svc: Services = Depends(get_services)) -> dict:
    """Secret used to sign webhooks (HMAC-SHA256 over "{timestamp}.{body}")."""
    return {"secret": svc.webhooks.secret, "header": "X-Muse2API-Signature",
            "format": "v1=hex(hmac_sha256(secret, timestamp + '.' + raw_body))"}


@router.get("/extension.zip")
async def extension_zip() -> Response:
    """The cookie-import browser extension, zipped in memory for "Load unpacked"."""
    root = EXTENSION_DIR
    # No symlinks (they could point outside the directory) and no dotfiles.
    files = sorted(f for f in root.rglob("*")
                   if f.is_file() and not f.is_symlink()
                   and not any(part.startswith(".") for part in f.relative_to(root).parts)
                   ) if root.is_dir() else []
    if not files:
        raise NotFound("the browser extension is not bundled with this server")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in files:
            zf.write(f, f"muse2api-extension/{f.relative_to(root).as_posix()}")
    return Response(buf.getvalue(), media_type="application/zip", headers={
        "Content-Disposition": 'attachment; filename="muse2api-extension.zip"'})


@router.get("/tasks")
async def list_tasks(limit: int = 100, svc: Services = Depends(get_services)) -> dict:
    return {"data": [t.model_dump(mode="json", exclude={"payload"}) for t in svc.tasks.list(limit)],
            "stats": svc.tasks.stats()}


@router.post("/tasks/{task_id}/cancel")
async def cancel_task(task_id: str, svc: Services = Depends(get_services)) -> dict:
    return {"cancelled": await svc.tasks.cancel(task_id)}


# ---- client API keys ----
def _get_key(svc: Services, key_id: str) -> ApiKey:
    key = svc.keys.get(key_id)
    if key is None:
        raise NotFound(f"key '{key_id}' not found")
    return key


# Identities that authenticate without a stored key (see deps.require_api_key).
BUILTIN_KEYS = ("legacy", "admin")
_NO_USAGE = {"total": 0, "requests_24h": 0, "errors_24h": 0, "last_request_at": None}


def _usage(row: dict | None) -> dict:
    if row is None:
        return dict(_NO_USAGE)
    return {k: row[k] for k in _NO_USAGE}


@router.get("/keys")
async def list_keys(svc: Services = Depends(get_services)) -> dict:
    """Stored keys plus the built-in identities, each with request counts from the log."""
    usage = {r["key_id"]: r for r in (await svc.requests.key_usage())["data"]}
    return {
        "data": [{**k.public(), "usage": _usage(usage.get(k.id))} for k in svc.keys.all()],
        "builtin": [{"id": b, "name": b, "usage": _usage(usage.get(b))} for b in BUILTIN_KEYS],
    }


@router.get("/keys/usage")
async def key_usage(svc: Services = Depends(get_services)) -> dict:
    """Raw per-``key_id`` counts, including deleted keys still present in the log."""
    return await svc.requests.key_usage()


PIN_KINDS = ("chat", "image", "motion", "video")


def _check_pin_kinds(kinds: list[str]) -> list[str]:
    bad = [k for k in kinds if k not in PIN_KINDS]
    if bad:
        raise InvalidRequest(f"unknown pin kind(s): {', '.join(bad)} "
                             f"(known: {', '.join(PIN_KINDS)})")
    return list(kinds)


def _pin_view(svc: Services, key: ApiKey) -> dict:
    """The key's pin plus how it resolves against the live pool right now."""
    view = {"primary_account": key.primary_account, "primary_kinds": list(key.primary_kinds),
            "failover_accounts": list(key.failover_accounts),
            "resolved_account_id": None}
    if key.primary_account.strip():
        from ...accounts.pool import PinRequest

        acc = svc.pool.resolve_pin(PinRequest(account_ref=key.primary_account))
        view["resolved_account_id"] = acc.id if acc else None
    return view


@router.post("/keys")
async def create_key(body: KeyCreate, svc: Services = Depends(get_services)) -> dict:
    key, plaintext = await svc.keys.create(body.name.strip(), body.note)
    if body.primary_account.strip():
        await svc.keys.set_primary(key.id, body.primary_account,
                                   _check_pin_kinds(body.primary_kinds),
                                   body.failover_accounts)
    # The only time the plaintext key is ever returned.
    return {"key": key.public(), "api_key": plaintext}


@router.patch("/keys/{key_id}")
async def update_key(key_id: str, body: KeyUpdate, svc: Services = Depends(get_services)) -> dict:
    key = _get_key(svc, key_id)
    if body.name is not None:
        key.name = body.name.strip()
    if body.note is not None:
        key.note = body.note
    if body.revoked is not None:
        key.revoked = body.revoked
    if body.primary_account is not None:
        key.primary_account = body.primary_account.strip()
    if body.primary_kinds is not None:
        key.primary_kinds = _check_pin_kinds(body.primary_kinds)
    if body.failover_accounts is not None:
        key.failover_accounts = [r.strip() for r in body.failover_accounts if r.strip()]
    await svc.keys.save()
    return {"key": key.public()}


# ---- round-15 account pinning (1 bot = 1 primary account) ----
@router.post("/keys/{key_id}/pin")
async def set_key_pin(key_id: str, body: PinSet,
                      svc: Services = Depends(get_services)) -> dict:
    """Pin a stored key to its primary account (id or exact label).

    The ref is stored as given and resolved against the live pool on every
    request, so pinning to an account that is imported later works too; an
    unresolvable pin behaves as no pin (plus a one-time warning in the log)."""
    _get_key(svc, key_id)
    key = await svc.keys.set_primary(key_id, body.account, _check_pin_kinds(body.kinds),
                                     body.failover_accounts)
    return {"key": key.public(), "pin": _pin_view(svc, key)}


@router.delete("/keys/{key_id}/pin")
async def clear_key_pin(key_id: str, svc: Services = Depends(get_services)) -> dict:
    """Remove a key's pin: the key returns to plain pool rotation immediately."""
    _get_key(svc, key_id)
    key = await svc.keys.clear_primary(key_id)
    return {"key": key.public(), "pin": _pin_view(svc, key)}


@router.get("/keys/{key_id}/pin")
async def get_key_pin(key_id: str, svc: Services = Depends(get_services)) -> dict:
    key = _get_key(svc, key_id)
    return {"key_id": key.id, "pin": _pin_view(svc, key)}


@router.delete("/keys/{key_id}")
async def delete_key(key_id: str, svc: Services = Depends(get_services)) -> dict:
    if not await svc.keys.remove(key_id):
        raise NotFound(f"key '{key_id}' not found")
    return {"deleted": key_id}


# ---- request log ----
@router.get("/requests")
async def list_requests(
    key_id: str | None = None,
    account_id: str | None = None,
    status: Literal["2xx", "3xx", "4xx", "5xx", "failed"] | None = None,
    path: str | None = None,
    since: float | None = Query(default=None, description="Unix seconds"),
    hide_polls: bool = False,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    svc: Services = Depends(get_services),
) -> dict:
    return await svc.requests.query(key_id=key_id, account_id=account_id, status=status,
                                    path=path, since=since, hide_polls=hide_polls,
                                    limit=limit, offset=offset)


@router.get("/stats")
async def stats(window: Literal["1h", "24h", "7d"] = "24h",
                svc: Services = Depends(get_services)) -> dict:
    return {"now": time.time(), **await svc.requests.stats(window)}
