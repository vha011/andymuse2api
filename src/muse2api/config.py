"""Runtime configuration, loaded from environment variables (prefix ``MUSE2API_``) and ``.env``."""

from __future__ import annotations

import secrets
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DriverName = Literal["mock", "browser", "http"]
PoolStrategyName = Literal["round_robin", "lru", "affinity", "quota"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MUSE2API_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- server ---
    host: str = "127.0.0.1"
    port: int = 18610
    log_level: str = "INFO"
    public_base: str = Field(
        default="",
        description="Externally reachable base URL used when building media links. "
        "Empty means derive from the incoming request.",
    )

    # --- auth ---
    api_key: str = Field(default="", description="Bearer key for /v1/*. Auto-generated if empty.")
    admin_key: str = Field(default="", description="Bearer key for /admin/*. Falls back to api_key.")

    # --- storage ---
    data_dir: Path = Path("data")
    request_log_retention_days: float = Field(
        default=14, description="Days of /v1/* request history kept in data/requests.db."
    )
    media_retention_days: float = Field(
        default=14, description="Days generated media files are kept in data/media. "
        "0 disables automatic cleanup."
    )

    # --- upstream driver ---
    driver: DriverName = "mock"
    site_url: str = "https://muse.ai"

    # browser driver
    chromium_path: str = ""
    cdp_port: int = 19210
    headless: bool = True
    browser_proxy: str = Field(
        default="",
        description="Proxy for the browser only, e.g. socks5://127.0.0.1:10808 or http://10.144.1.10:8080. "
        "Python's own calls (session renewal) follow http_proxy/https_proxy instead.",
    )
    browser_profile_dir: Path | None = None
    page_ready_timeout: float = 45.0
    warm_threads: int = Field(
        default=2,
        description="Pre-started muse.ai threads kept per account. A new thread takes muse.ai "
        "20-40s to answer its first message, a started one about 5s, so a chat that opens a new "
        "thread goes into a warm one instead. Each costs one extra short message of quota. "
        "Needs MUSE2API_ACCOUNT_MAX_CONCURRENCY of at least 2; 0 disables.",
    )
    warm_prompt: str = Field(default="Hi", description="Message that starts a warm thread.")

    # --- timeouts (seconds) ---
    chat_timeout: float = 300.0
    first_token_timeout: float = 75.0
    stream_heartbeat_interval: float = Field(
        default=0.0,
        description="SSE ': keepalive' comment interval while waiting for the first "
        "stream token; 0 disables. Keeps idle clients/proxies from timing out.",
    )
    image_timeout: float = 240.0
    video_timeout: float = 1080.0

    # --- account pool ---
    pool_strategy: PoolStrategyName = "affinity"
    pool_acquire_timeout: float = 60.0
    account_max_concurrency: int = 4
    account_cooldown: float = 120.0
    max_failover: int = 2

    # --- quota-aware scheduling ---
    quota_aware: bool = Field(
        default=True,
        description="Skip accounts whose last quota reading is at or above quota_stop_pct "
        "until their weekly reset, and cool an out-of-quota account until that reset.",
    )
    quota_stop_pct: float = Field(
        default=98.0, description="Weekly usage (%) at which an account stops getting work."
    )
    quota_refresh_interval: float = Field(
        default=1800.0,
        description="Seconds between background quota readings of every account; 0 disables.",
    )
    quota_exhausted_cooldown: float = Field(
        default=6 * 3600.0,
        description="Cooldown for an out-of-quota account when its reset date is unknown.",
    )

    # --- durable task queue ---
    task_workers: int = Field(
        default=0,
        description="Tasks run at the same time. 0 = automatic: usable accounts x "
        "account_max_concurrency, so the queue follows the pool's real capacity.",
    )
    task_max_attempts: int = Field(
        default=4, description="Runs of one task before it fails (upstream errors).")
    task_queue_ttl: float = Field(
        default=24 * 3600.0,
        description="A task still waiting for a free account after this many seconds fails.",
    )
    task_max_kept: int = Field(
        default=2000, description="Finished tasks kept in data/tasks.json (unfinished are never dropped).")

    # --- webhooks ---
    webhook_secret: str = Field(
        default="", description="HMAC-SHA256 secret for webhook signatures. Auto-generated if empty.")
    webhook_allow_private: bool = Field(
        default=False,
        description="Allow webhook URLs on private/loopback IPs (e.g. a Tailscale/WireGuard peer).",
    )
    webhook_timeout: float = 15.0
    webhook_max_attempts: int = 6

    # --- background removal (images with background="transparent") ---
    matting_model: str = Field(
        default="birefnet-general",
        description="rembg model used to cut out the subject, e.g. birefnet-general "
        "(best) or birefnet-general-lite (faster).",
    )

    # --- keepalive (session renewal) ---
    keepalive_enabled: bool = True
    keepalive_interval: float = 600
    """Loop tick for the local deadline check only; upstream renewals are gated
    by the settings below, not by this interval."""
    keepalive_renew_before_s: float = 12 * 3600
    """Renew an account once its session-cookie deadline is this close."""
    keepalive_min_gap_s: float = 3600
    """Minimum seconds between upstream renewals of one account (retries excluded)."""
    keepalive_retry_base_s: float = 600
    keepalive_retry_max_s: float = 3600
    """Renewal auth-failure retries back off from base, doubling, capped at max."""
    keepalive_invalid_after: int = 5
    keepalive_invalid_min_span_s: float = 4 * 3600
    """Mark an account invalid only after this many consecutive renewal auth
    failures spread over at least this long."""

    @field_validator("browser_profile_dir", mode="before")
    @classmethod
    def _blank_profile_dir_is_unset(cls, value: object) -> object:
        """``.env.example`` ships ``MUSE2API_BROWSER_PROFILE_DIR=``; ``Path("")`` would be the
        working directory, so Chrome would scatter its profile across the repo root."""
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @property
    def media_dir(self) -> Path:
        return self.data_dir / "media"

    @property
    def accounts_file(self) -> Path:
        return self.data_dir / "accounts.json"

    @property
    def tasks_file(self) -> Path:
        return self.data_dir / "tasks.json"

    @property
    def task_inputs_dir(self) -> Path:
        return self.data_dir / "task-inputs"

    @property
    def webhook_secret_file(self) -> Path:
        return self.data_dir / "webhook_secret"

    @property
    def key_file(self) -> Path:
        return self.data_dir / "api_key"

    @property
    def keys_file(self) -> Path:
        return self.data_dir / "keys.json"

    @property
    def requests_db(self) -> Path:
        return self.data_dir / "requests.db"

    @property
    def profile_dir(self) -> Path:
        return self.browser_profile_dir or (self.data_dir / "browser-profile")

    def ensure_dirs(self) -> None:
        for d in (self.data_dir, self.media_dir, self.task_inputs_dir):
            d.mkdir(parents=True, exist_ok=True)

    def resolve_webhook_secret(self) -> str:
        """Return the configured webhook secret, or load/generate one under ``data_dir``."""
        if self.webhook_secret:
            return self.webhook_secret
        self.ensure_dirs()
        f = self.webhook_secret_file
        if f.is_file() and (secret := f.read_text(encoding="utf-8").strip()):
            self.webhook_secret = secret
            return secret
        secret = "whsec_" + secrets.token_urlsafe(32)
        f.write_text(secret + "\n", encoding="utf-8")
        f.chmod(0o600)
        self.webhook_secret = secret
        return secret

    def resolve_api_key(self) -> str:
        """Return the configured key, or load/generate a persistent one under ``data_dir``."""
        if self.api_key:
            return self.api_key
        self.ensure_dirs()
        if self.key_file.is_file():
            key = self.key_file.read_text(encoding="utf-8").strip()
            if key:
                self.api_key = key
                return key
        key = "m2a-" + secrets.token_urlsafe(24)
        self.key_file.write_text(key + "\n", encoding="utf-8")
        self.key_file.chmod(0o600)
        self.api_key = key
        return key

    @property
    def effective_admin_key(self) -> str:
        return self.admin_key or self.api_key


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
