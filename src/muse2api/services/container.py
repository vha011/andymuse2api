"""Service container wired once at startup and stored on ``app.state.services``."""

from __future__ import annotations

from dataclasses import dataclass

from ..accounts.pool import AccountPool
from ..accounts.store import JsonAccountStore
from ..auth.keys import KeyStore
from ..config import Settings
from ..core.matting import Matting
from ..core.media import MediaStore
from ..drivers.base import MuseDriver
from ..drivers.registry import create_driver
from .gateway import Gateway
from .request_log import RequestLog, current_record
from .tasks import Task, TaskManager
from .webhooks import WebhookSender


@dataclass
class Services:
    settings: Settings
    driver: MuseDriver
    pool: AccountPool
    gateway: Gateway
    tasks: TaskManager
    media: MediaStore
    matting: Matting
    keys: KeyStore
    requests: RequestLog
    webhooks: WebhookSender

    @classmethod
    def build(cls, settings: Settings, driver: MuseDriver | None = None) -> Services:
        settings.ensure_dirs()
        driver = driver or create_driver(settings)
        pool = AccountPool(
            JsonAccountStore(settings.accounts_file),
            strategy=settings.pool_strategy,
            max_concurrency=settings.account_max_concurrency,
            cooldown=settings.account_cooldown,
            acquire_timeout=settings.pool_acquire_timeout,
            quota_aware=settings.quota_aware,
            quota_stop_pct=settings.quota_stop_pct,
            quota_fallback=settings.quota_exhausted_cooldown,
        )
        requests = RequestLog(settings.requests_db)

        async def record_outcome(task: Task) -> None:
            record = current_record.get()
            await requests.finish_task(task.id, task.status.value, task.updated_at,
                                       (task.error or {}).get("message"),
                                       record.get("account_id") if record else None)

        def task_capacity() -> int:
            # Follow the pool: one running task per free account slot. A driver that
            # needs no account (mock) without accounts still runs a few at a time.
            if settings.task_workers > 0:
                return settings.task_workers
            if not pool.all() and not driver.requires_account:
                return max(1, settings.account_max_concurrency)
            return pool.capacity()

        tasks = TaskManager(settings.tasks_file, max_kept=settings.task_max_kept,
                            on_finish=record_outcome, inputs_dir=settings.task_inputs_dir,
                            capacity=task_capacity, max_attempts=settings.task_max_attempts,
                            queue_ttl=settings.task_queue_ttl)
        webhooks = WebhookSender(settings.resolve_webhook_secret(), persist=tasks.persist,
                                 timeout=settings.webhook_timeout,
                                 max_attempts=settings.webhook_max_attempts,
                                 allow_private=settings.webhook_allow_private)
        tasks.notifier = webhooks

        return cls(
            settings=settings,
            driver=driver,
            pool=pool,
            gateway=Gateway(pool, driver, max_failover=settings.max_failover),
            tasks=tasks,
            media=MediaStore(settings.media_dir),
            matting=Matting(settings.matting_model),
            keys=KeyStore(settings.keys_file),
            requests=requests,
            webhooks=webhooks,
        )
