"""FastAPI application factory."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import __version__
from .accounts import AccountStatus
from .accounts.keepalive import RenewalPolicy, keepalive_loop
from .accounts.quota import quota_refresh_loop
from .api.middleware import RequestLogMiddleware
from .api.routes import build_router
from .config import Settings, get_settings
from .drivers.base import MuseDriver
from .errors import Muse2APIError
from .services.container import Services


def register_task_handlers(services: Services) -> None:
    """Durable task kinds and the code that (re)runs them from their stored payload."""
    from .api.routes import images, videos

    services.tasks.register("video", lambda task, progress: videos.run_video_task(
        services, task, progress))
    services.tasks.register("image", lambda task, progress: images.run_image_task(
        services, task, progress))

log = logging.getLogger("muse2api")

# How often pending key "last used" times are written and old request rows pruned.
_FLUSH_INTERVAL = 60.0
_PRUNE_INTERVAL = 3600.0


async def _housekeeping(services: Services) -> None:
    last_prune = time.monotonic()
    while True:
        await asyncio.sleep(_FLUSH_INTERVAL)
        await services.keys.flush()
        if time.monotonic() - last_prune >= _PRUNE_INTERVAL:
            last_prune = time.monotonic()
            await services.requests.prune(services.settings.request_log_retention_days)
            removed = services.media.prune(services.settings.media_retention_days * 86400)
            if removed:
                log.info("media cleanup: removed %d expired file(s)", removed)


def create_app(settings: Settings | None = None, driver: MuseDriver | None = None) -> FastAPI:
    settings = settings or get_settings()
    settings.resolve_api_key()
    services = Services.build(settings, driver)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await services.pool.load()
        await services.tasks.load()
        await services.keys.load()
        await services.requests.open()
        await services.requests.prune(settings.request_log_retention_days)
        await services.requests.backfill_tasks(services.tasks.list(limit=services.tasks.max_kept))
        await services.driver.startup()
        for acc in services.pool.all():
            if acc.enabled and acc.status != AccountStatus.INVALID:
                services.driver.prewarm(acc)
        register_task_handlers(services)
        services.tasks.start()
        housekeeping = asyncio.create_task(_housekeeping(services))
        quota_loop = None
        if (settings.quota_refresh_interval > 0 and services.driver.capabilities.quota
                and services.driver.name != "mock"):
            quota_loop = asyncio.create_task(quota_refresh_loop(
                services.pool, services.driver, settings.quota_refresh_interval,
                settings.quota_stop_pct, settings.quota_exhausted_cooldown))
        keepalive = None
        if settings.keepalive_enabled and services.driver.capabilities.renew_session:
            keepalive = asyncio.create_task(
                keepalive_loop(
                    services.pool, services.driver, settings.keepalive_interval,
                    RenewalPolicy(
                        renew_before_s=settings.keepalive_renew_before_s,
                        min_gap_s=settings.keepalive_min_gap_s,
                        retry_base_s=settings.keepalive_retry_base_s,
                        retry_max_s=settings.keepalive_retry_max_s,
                        invalid_after=settings.keepalive_invalid_after,
                        invalid_min_span_s=settings.keepalive_invalid_min_span_s,
                    ),
                )
            )
        log.info("muse2api %s ready (driver=%s)", __version__, services.driver.name)
        try:
            yield
        finally:
            for bg in (keepalive, housekeeping, quota_loop):
                if bg:
                    bg.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await bg
            await services.tasks.shutdown()
            await services.webhooks.shutdown()
            await services.driver.shutdown()
            await services.keys.flush()
            await services.requests.close()

    app = FastAPI(title="muse2api", version=__version__, lifespan=lifespan)
    app.state.services = services

    @app.exception_handler(Muse2APIError)
    async def _muse_error(_: Request, exc: Muse2APIError) -> JSONResponse:
        return JSONResponse(exc.to_body(), status_code=exc.status_code)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        msg = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
        return JSONResponse(
            {"error": {"message": msg, "type": "invalid_request_error", "code": "invalid_request"}},
            status_code=400,
        )

    app.include_router(build_router())
    app.add_middleware(RequestLogMiddleware, request_log=services.requests)
    # The cookie-import extension calls /admin/accounts from chrome-extension://.
    app.add_middleware(
        CORSMiddleware,
        allow_origin_regex=r"chrome-extension://.*",
        allow_methods=["*"],
        allow_headers=["*"],
    )
    return app
