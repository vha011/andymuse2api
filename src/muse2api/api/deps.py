from __future__ import annotations

import hmac

from fastapi import Request

from ..errors import Unauthorized
from ..services.container import Services


def get_services(request: Request) -> Services:
    return request.app.state.services


def _bearer(request: Request) -> str:
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return request.headers.get("x-api-key", "").strip()


def _check(provided: str, expected: str) -> None:
    if not expected or not hmac.compare_digest(provided.encode(), expected.encode()):
        raise Unauthorized("invalid or missing API key")


def _matches(provided: str, expected: str) -> bool:
    return bool(expected) and hmac.compare_digest(provided.encode(), expected.encode())


def _identify(request: Request, key_id: str, key_name: str) -> None:
    # Read by the request-log middleware.
    request.state.key_id = key_id
    request.state.key_name = key_name


def require_api_key(request: Request) -> None:
    """Accept the admin key, the legacy single ``api_key``, or any active stored key."""
    svc = get_services(request)
    s = svc.settings
    provided = _bearer(request)
    if not provided:
        raise Unauthorized("invalid or missing API key")
    # The admin key is a superset of the API key.
    if _matches(provided, s.admin_key):
        _identify(request, "admin", "admin")
        return
    if _matches(provided, s.api_key):
        _identify(request, "legacy", "legacy")
        return
    key = svc.keys.verify(provided)
    if key is None:
        raise Unauthorized("invalid or missing API key")
    svc.keys.touch(key)
    _identify(request, key.id, key.name)


def conversation_key(request: Request, user: str | None) -> str | None:
    """The browser driver continues a muse.ai thread only for a non-empty key. Scoping
    ``user`` by the API key keeps two keys that send the same ``user`` apart."""
    if not user:
        return None
    return f"{getattr(request.state, 'key_id', '')}:{user}"


def require_admin_key(request: Request) -> None:
    _check(_bearer(request), get_services(request).settings.effective_admin_key)


def public_base(request: Request) -> str:
    base = get_services(request).settings.public_base
    return base.rstrip("/") if base else str(request.base_url).rstrip("/")


def caller_key(request: Request) -> str | None:
    """Id of the API key behind this request ("admin", "legacy" or a stored key id)."""
    return getattr(request.state, "key_id", None)


def pin_for_key(svc: Services, key_id: str | None):
    """The round-15 primary-account pin declared on a stored key, or None.

    Built-in identities ("admin" / "legacy") have no stored record, hence no
    pin: they keep the plain rotation behaviour."""
    from ..accounts.pool import PinRequest

    if not key_id or key_id in ("admin", "legacy"):
        return None
    key = svc.keys.get(key_id)
    if key is None or not key.primary_account.strip():
        return None
    return PinRequest(account_ref=key.primary_account, key_label=key.name,
                      kinds=list(key.primary_kinds),
                      failover=list(key.failover_accounts))


def caller_pin(request: Request, svc: Services):
    """Pin of the key behind this request (see :func:`pin_for_key`)."""
    return pin_for_key(svc, caller_key(request))


def owns_task(request: Request, task) -> bool:
    """A task is visible to the key that created it and to the admin key. Tasks from
    before ownership was recorded (owner None) stay visible to every key."""
    key = caller_key(request)
    return key == "admin" or task.owner is None or task.owner == key
