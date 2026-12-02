"""OpenAI-compatible request schemas. Unknown fields are accepted and ignored so that
clients sending newer parameters keep working."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..accounts.model import clean_capabilities


class _Lenient(BaseModel):
    model_config = ConfigDict(extra="allow")


class ChatMessage(_Lenient):
    role: str
    content: str | list[dict[str, Any]] | None = None
    name: str | None = None


class ChatCompletionRequest(_Lenient):
    model: str | None = None
    messages: list[ChatMessage] = Field(min_length=1)
    stream: bool = False
    stream_options: dict[str, Any] | None = None
    user: str | None = None
    # Accepted for compatibility; muse.ai does not expose sampling or tool controls.
    temperature: float | None = None
    top_p: float | None = None
    max_tokens: int | None = None
    tools: list[dict[str, Any]] | None = None
    tool_choice: Any = None


class ImageGenerationRequest(_Lenient):
    prompt: str = Field(min_length=1)
    model: str | None = None
    n: int = Field(default=1, ge=1, le=4)
    size: str | None = None
    response_format: Literal["url", "b64_json"] = "url"
    # Same values as OpenAI gpt-image-1. "transparent" cuts the subject out locally
    # and returns an RGBA PNG; "auto"/"opaque" leave the image as generated.
    background: Literal["auto", "opaque", "transparent"] | None = None
    image: str | list[str] | None = Field(
        default=None, description="Reference image(s) as data URL, http(s) URL or base64 (max 4)")
    # A sync call can outlive a proxy's timeout (Cloudflare cuts at ~100 s with 524), so
    # "async": true returns a task to poll at GET /v1/images/generations/{task_id}.
    async_: bool = Field(default=False, alias="async")
    user: str | None = None
    webhook_url: str | None = Field(
        default=None, description="With async: POSTed the finished task (signed, see webhooks)")


class VideoCreateRequest(_Lenient):
    prompt: str = Field(min_length=1)
    model: str | None = None
    size: str | None = None
    duration: int | None = Field(default=None, ge=1, le=60)
    seconds: int | None = Field(default=None, ge=1, le=60)
    image: str | None = Field(default=None, description="First frame as data URL or http(s) URL")
    input_reference: str | None = None
    webhook_url: str | None = Field(
        default=None, description="POSTed the finished task (signed, see webhooks)")


class AccountCreate(BaseModel):
    label: str = ""
    # Three accepted formats (TODO D1):
    #   1. dict {"name": "value"}
    #   2. raw "Cookie" request header string "a=1; b=2"
    #   3. list of cookie-export entries (e.g. EditThisCookie):
    #      [{"name": ..., "value": ..., "expirationDate": ...}, ...]
    cookies: dict[str, str] | str | list[dict[str, Any]]
    cookie_expires: dict[str, int] = Field(default_factory=dict)
    enabled: bool = True
    proxy: str = Field(default="", description="http://user:pass@host:port, host:port:user:pass, socks5://host:port")
    capabilities: dict[str, bool] = Field(
        default_factory=dict,
        description="Capability flags, e.g. {\"video\": false, \"motion\": true}; "
        "kinds: image, motion, video. Missing kinds are treated as unknown/allowed.")

    @field_validator("capabilities")
    @classmethod
    def _check_capabilities(cls, value: dict) -> dict:
        return clean_capabilities(value)


class AccountsImportRequest(BaseModel):
    """Bulk cookie import: every entry is validated like AccountCreate; entries that
    fail are reported individually without aborting the batch."""
    accounts: list[AccountCreate] = Field(min_length=1)


class AccountUpdate(BaseModel):
    label: str | None = None
    enabled: bool | None = None
    cookies: dict[str, str] | None = None
    cookie_expires: dict[str, int] | None = None
    proxy: str | None = Field(default=None, description="New proxy; empty string removes it")
    capabilities: dict[str, bool | None] | None = Field(
        default=None,
        description="Merge capability flags (image / motion / video); "
        "a null value removes that flag, back to unknown.")

    @field_validator("capabilities")
    @classmethod
    def _check_capabilities(cls, value: dict | None) -> dict | None:
        return None if value is None else clean_capabilities(value, allow_none=True)


class KeyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    note: str = Field(default="", max_length=500)
    # Round-15 pinning: account id or exact label of the key's primary account.
    primary_account: str = Field(default="", max_length=200)
    primary_kinds: list[str] = Field(default_factory=list)
    failover_accounts: list[str] = Field(default_factory=list)


class KeyUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    note: str | None = Field(default=None, max_length=500)
    revoked: bool | None = None
    # Round-15 pinning: set to an account id/label to pin, "" to unpin.
    primary_account: str | None = Field(default=None, max_length=200)
    primary_kinds: list[str] | None = None
    failover_accounts: list[str] | None = None


class PinSet(BaseModel):
    """Body of POST /admin/keys/{key_id}/pin."""
    account: str = Field(min_length=1, max_length=200,
                         description="Account id or exact label of the primary account")
    kinds: list[str] = Field(default_factory=list,
                             description="Restrict the pin to these kinds "
                             "(chat/image/motion/video); empty = all kinds")
    failover_accounts: list[str] = Field(
        default_factory=list,
        description="Failover allowlist: account ids or labels this key may fail "
        "over to when the primary cannot serve; empty = whole pool")
