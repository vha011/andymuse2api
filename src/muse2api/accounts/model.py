from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator

#: Work kinds an account can be capability-flagged for. ``motion`` is a video
#: made from a first frame (image-to-video); ``video`` is text-to-video.
CAPABILITY_KINDS = ("image", "motion", "video")


def clean_capabilities(value: dict, *, allow_none: bool = False) -> dict:
    """Validate a capabilities mapping: known kinds only, boolean values.
    With ``allow_none`` a ``None`` value passes through; the admin update
    uses it to mean "remove this flag"."""
    if not isinstance(value, dict):
        raise ValueError("capabilities must be an object like {\"video\": false}")
    for kind, flag in value.items():
        if kind not in CAPABILITY_KINDS:
            raise ValueError(
                f"unknown capability kind '{kind}' (known: {', '.join(CAPABILITY_KINDS)})")
        if flag is None and allow_none:
            continue
        if not isinstance(flag, bool):
            raise ValueError(f"capability '{kind}' must be true or false")
    return value


class AccountStatus(str, Enum):
    ACTIVE = "active"
    COOLING = "cooling"
    """Temporarily unavailable (quota exhausted or transient errors); returns after cooldown."""
    INVALID = "invalid"
    """Session rejected by upstream; needs fresh cookies."""


def _now() -> float:
    return time.time()


class Account(BaseModel):
    id: str = Field(default_factory=lambda: "acc_" + uuid.uuid4().hex[:10])
    label: str = ""
    enabled: bool = True
    status: AccountStatus = AccountStatus.ACTIVE

    cookies: dict[str, str] = Field(default_factory=dict)
    cookie_expires: dict[str, int] = Field(
        default_factory=dict, description="cookie name -> unix expiry seconds"
    )

    created_at: float = Field(default_factory=_now)
    last_used_at: float = 0.0
    cooldown_until: float = 0.0
    last_error: str | None = None
    success_count: int = 0
    fail_count: int = 0

    proxy: str = Field(
        default="",
        description="Per-account proxy URL (http://user:pass@host:port, socks5://host:port). "
        "Empty uses MUSE2API_BROWSER_PROXY / the system proxy.",
    )

    capabilities: dict[str, bool] = Field(
        default_factory=dict,
        description="Per-kind capability flags (image / motion / video). A kind set to "
        "false is never routed to this account; a missing kind means 'unknown' and is "
        "allowed. Set by the admin, or learned by the gateway (see pool.note_capability).",
    )

    @field_validator("capabilities")
    @classmethod
    def _check_capabilities(cls, value: dict) -> dict:
        return clean_capabilities(value)

    def capable_for(self, kind: str | None) -> bool:
        """Whether work of ``kind`` may be routed to this account. Only an
        explicit ``false`` flag blocks; unknown kinds and unknown flags pass."""
        if kind is None:
            return True
        return self.capabilities.get(kind, True) is not False

    meta: dict[str, Any] = Field(
        default_factory=dict, description="Driver-specific data such as quota snapshots or vm ids"
    )

    def is_available(self, now: float | None = None) -> bool:
        if not self.enabled or self.status == AccountStatus.INVALID:
            return False
        if self.status == AccountStatus.COOLING:
            return (now or _now()) >= self.cooldown_until
        return True

    def public(self) -> dict[str, Any]:
        """Serialisable view with cookie values masked."""
        data = self.model_dump(mode="json")
        data["cookies"] = {k: _mask(v) for k, v in self.cookies.items()}
        from ..core.proxy import mask_proxy  # local import: core imports accounts

        data["proxy"] = mask_proxy(self.proxy)
        return data


def _mask(value: str) -> str:
    if len(value) <= 8:
        return "***"
    return f"{value[:4]}...{value[-4:]}"
