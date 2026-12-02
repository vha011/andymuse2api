"""Durable background task queue for long-running jobs (video, async images).

Durable tasks are stored with their full input (prompt, options and input images
saved under ``data/task-inputs``), so they survive a restart: queued and running
tasks are queued again on startup. A dispatcher starts at most ``capacity()`` tasks
at a time - by default the pool's real capacity (usable accounts x per-account
concurrency) - and a task that finds no free account goes back into the queue
instead of failing. Upstream errors are retried with backoff up to
``max_attempts`` runs, including errors showing the account's upstream page
has no usable chat input (a wedged session): the browser driver reloads to
a fresh page and retries the send in-driver before giving up, so a retry no
longer re-enters the same dead page.

The older closure-based ``submit(kind, request, runner)`` still works, but such a
task cannot be resumed after a restart.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import mimetypes
import shutil
import time
import uuid
from collections.abc import Awaitable, Callable
from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from ..errors import Muse2APIError, NoAccountAvailable, UpstreamError

log = logging.getLogger(__name__)

Runner = Callable[[Callable[[int], None]], Awaitable[dict[str, Any]]]
Handler = Callable[["Task", Callable[[int], None]], Awaitable[dict[str, Any]]]

_NO_ACCOUNT_RETRY_S = 15.0
_RETRY_BASE_S = 30.0
_RETRY_MAX_S = 600.0
_IDLE_TICK_S = 5.0

# --- session-wedge tracking --------------------------------------------------
# The browser driver raises these when the account's muse.ai page has no
# usable chat input (dom.py: 'no-input' / 'no-file-input'). The streak is
# still counted on the task for diagnosis, but it no longer fails the task
# fast: the driver reloads to a fresh page and retries the send in-driver,
# so a wedge error is retried with backoff like any other retryable
# upstream error (up to ``max_attempts``).
_WEDGE_MARKERS = ("no-input", "no-file-input")


def _is_wedge_error(exc: Muse2APIError) -> bool:
    return any(marker in exc.message for marker in _WEDGE_MARKERS)


class TaskStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class Task(BaseModel):
    id: str = Field(default_factory=lambda: "task_" + uuid.uuid4().hex[:16])
    kind: str
    status: TaskStatus = TaskStatus.QUEUED
    progress: int = 0
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)
    request: dict[str, Any] = Field(default_factory=dict)
    result: dict[str, Any] | None = None
    error: dict[str, Any] | None = None

    # --- durable queue ---
    durable: bool = False
    payload: dict[str, Any] | None = None
    """Everything the handler needs to (re)run the task; input images are file paths."""
    attempts: int = 0
    wedge_streak: int = 0
    """Consecutive runs that died on a wedged upstream session (_WEDGE_MARKERS)."""
    next_run_at: float = 0.0
    started_at: float | None = None
    finished_at: float | None = None

    # --- ownership and delivery ---
    owner: str | None = None
    """API key id that created the task; other keys cannot see or cancel it."""
    webhook_url: str | None = None
    webhook: dict[str, Any] | None = None
    """Delivery state: {"state": pending|delivered|failed, "attempts", "last_status", ...}."""

    @property
    def finished(self) -> bool:
        return self.status in (TaskStatus.SUCCEEDED, TaskStatus.FAILED, TaskStatus.CANCELLED)


def task_view(task: Task) -> dict[str, Any]:
    """Public JSON shape of a task (API responses and webhook bodies)."""
    return {
        "id": task.id,
        "object": "video" if task.kind == "video" else f"{task.kind}.task",
        "status": task.status.value,
        "progress": task.progress,
        "created_at": int(task.created_at),
        "model": task.request.get("model"),
        "result": task.result,
        "error": task.error,
        "attempts": task.attempts,
        "finished_at": int(task.finished_at) if task.finished_at else None,
    }


class TaskManager:
    def __init__(self, path: Path, *, max_kept: int = 500,
                 on_finish: Callable[[Task], Awaitable[None]] | None = None,
                 inputs_dir: Path | None = None,
                 capacity: Callable[[], int] | None = None,
                 max_attempts: int = 4,
                 queue_ttl: float = 24 * 3600.0) -> None:
        self.path = path
        self.max_kept = max_kept
        # Runs in the task's own context, so it still sees the submitting request's state.
        self.on_finish = on_finish
        self.inputs_dir = inputs_dir or path.parent / "task-inputs"
        self.capacity = capacity or (lambda: 4)
        self.max_attempts = max(1, max_attempts)
        self.queue_ttl = queue_ttl
        self.notifier: Callable[[Task], None] | None = None
        """Called for every finished task that has a webhook (see WebhookSender)."""
        self._tasks: dict[str, Task] = {}
        self._running: dict[str, asyncio.Task] = {}
        self._handlers: dict[str, Handler] = {}
        self._contexts: dict[str, contextvars.Context] = {}
        self._wake = asyncio.Event()
        self._dispatcher: asyncio.Task | None = None
        self._stopping = False

    # ------------------------------------------------------------ setup
    def register(self, kind: str, handler: Handler) -> None:
        self._handlers[kind] = handler

    async def load(self) -> None:
        if not self.path.is_file():
            return
        try:
            items = json.loads(self.path.read_text(encoding="utf-8") or "[]")
        except json.JSONDecodeError:
            log.warning("tasks file corrupted, starting empty")
            return
        resumed = 0
        for item in items:
            task = Task.model_validate(item)
            if not task.finished:
                if task.durable:
                    task.status = TaskStatus.QUEUED
                    task.next_run_at = 0.0
                    resumed += 1
                else:
                    task.status = TaskStatus.FAILED
                    task.error = {"message": "interrupted by server restart", "code": "interrupted"}
                    task.finished_at = time.time()
            self._tasks[task.id] = task
        if resumed:
            log.info("resuming %d queued task(s) after restart", resumed)

    def start(self) -> None:
        """Start the dispatcher and re-send webhooks that were still pending."""
        self._stopping = False
        if self._dispatcher is None or self._dispatcher.done():
            self._dispatcher = asyncio.create_task(self._dispatch_loop())
        if self.notifier:
            for task in self._tasks.values():
                if task.finished and task.webhook_url and (task.webhook or {}).get("state") == "pending":
                    self.notifier(task)

    def _persist(self) -> None:
        unfinished = [t for t in self._tasks.values() if not t.finished]
        finished = sorted((t for t in self._tasks.values() if t.finished),
                          key=lambda t: t.created_at)[-self.max_kept:] if self.max_kept else []
        tasks = sorted(unfinished + finished, key=lambda t: t.created_at)
        self._tasks = {t.id: t for t in tasks}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps([t.model_dump(mode="json") for t in tasks], ensure_ascii=False),
            encoding="utf-8",
        )
        tmp.replace(self.path)

    persist = _persist

    # ------------------------------------------------------------ queries
    def get(self, task_id: str) -> Task | None:
        return self._tasks.get(task_id)

    def list(self, limit: int = 100) -> list[Task]:
        return sorted(self._tasks.values(), key=lambda t: t.created_at, reverse=True)[:limit]

    def stats(self) -> dict[str, int]:
        counts = {s.value: 0 for s in TaskStatus}
        for t in self._tasks.values():
            counts[t.status.value] += 1
        return {**counts, "capacity": self._limit(), "running_now": len(self._running)}

    def queue_position(self, task: Task) -> int | None:
        if task.status != TaskStatus.QUEUED:
            return None
        ahead = [t for t in self._tasks.values()
                 if t.status == TaskStatus.QUEUED and t.created_at < task.created_at]
        return len(ahead) + 1

    def inputs(self, task: Task) -> list[tuple[bytes, str]]:
        """The task's saved input images as ``(bytes, mime)``."""
        out = []
        for item in (task.payload or {}).get("inputs", []):
            out.append((Path(item["path"]).read_bytes(), item["mime"]))
        return out

    # ------------------------------------------------------------ submit
    def submit(self, kind: str, request: dict[str, Any], runner: Runner | None = None, *,
               payload: dict[str, Any] | None = None, inputs: list[tuple[bytes, str]] = (),
               owner: str | None = None, webhook_url: str | None = None) -> Task:
        """Queue a task. With ``payload`` the task is durable and runs through the
        handler registered for ``kind``; with ``runner`` it runs right away in memory."""
        task = Task(kind=kind, request=request, owner=owner, webhook_url=webhook_url,
                    webhook={"state": "pending", "attempts": 0} if webhook_url else None)
        if runner is not None:
            self._tasks[task.id] = task
            self._persist()
            self._running[task.id] = asyncio.create_task(self._run_legacy(task, runner))
            return task
        if kind not in self._handlers:
            raise RuntimeError(f"no task handler registered for '{kind}'")
        task.durable = True
        task.payload = dict(payload or {})
        task.payload["inputs"] = self._save_inputs(task.id, inputs)
        self._tasks[task.id] = task
        self._contexts[task.id] = contextvars.copy_context()
        self._persist()
        self._wake.set()
        return task

    def _save_inputs(self, task_id: str, inputs) -> list[dict[str, str]]:
        saved = []
        if not inputs:
            return saved
        folder = self.inputs_dir / task_id
        folder.mkdir(parents=True, exist_ok=True)
        for i, (data, mime) in enumerate(inputs):
            ext = mimetypes.guess_extension(mime or "") or ".bin"
            path = folder / f"{i}{ext}"
            path.write_bytes(data)
            saved.append({"path": str(path), "mime": mime})
        return saved

    def _drop_inputs(self, task: Task) -> None:
        shutil.rmtree(self.inputs_dir / task.id, ignore_errors=True)

    # ------------------------------------------------------------ dispatch
    def _limit(self) -> int:
        try:
            return max(0, int(self.capacity()))
        except Exception:  # noqa: BLE001
            log.exception("task capacity callback failed")
            return 1

    async def _dispatch_loop(self) -> None:
        while True:
            self._wake.clear()
            now = time.time()
            self._expire(now)
            free = self._limit() - len(self._running)
            ready = sorted((t for t in self._tasks.values()
                            if t.durable and t.status == TaskStatus.QUEUED
                            and t.id not in self._running and t.next_run_at <= now),
                           key=lambda t: t.created_at)
            for task in ready[:max(0, free)]:
                self._start(task)
            waits = [t.next_run_at - now for t in self._tasks.values()
                     if t.durable and t.status == TaskStatus.QUEUED and t.next_run_at > now]
            timeout = min([_IDLE_TICK_S, *waits])
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=max(0.05, timeout))
            except asyncio.TimeoutError:
                pass

    def _expire(self, now: float) -> None:
        if not self.queue_ttl:
            return
        for task in list(self._tasks.values()):
            if (task.durable and task.status == TaskStatus.QUEUED
                    and task.id not in self._running and now - task.created_at > self.queue_ttl):
                task.status = TaskStatus.FAILED
                task.error = {"message": "no account became available in time", "code": "queue_timeout"}
                self._spawn_finish(task)

    def _start(self, task: Task) -> None:
        task.status = TaskStatus.RUNNING
        ctx = self._contexts.get(task.id) or contextvars.copy_context()
        self._running[task.id] = ctx.run(asyncio.create_task, self._run_durable(task))

    async def _run_durable(self, task: Task) -> None:
        handler = self._handlers.get(task.kind)

        def progress(p: int) -> None:
            task.progress = max(task.progress, min(99, int(p)))
            task.updated_at = time.time()

        task.attempts += 1
        task.started_at = time.time()
        task.updated_at = task.started_at
        self._persist()
        try:
            if handler is None:
                raise Muse2APIError(f"no handler for task kind '{task.kind}'", code="internal_error")
            task.result = await handler(task, progress)
            task.status = TaskStatus.SUCCEEDED
            task.progress = 100
            task.error = None
        except asyncio.CancelledError:
            if self._stopping:
                task.status = TaskStatus.QUEUED  # resumed after restart
                task.attempts = max(0, task.attempts - 1)
            else:
                task.status = TaskStatus.CANCELLED
        except NoAccountAvailable as exc:
            # Pool full or cooling: wait for capacity; this does not use up an attempt.
            task.attempts = max(0, task.attempts - 1)
            self._requeue(task, _NO_ACCOUNT_RETRY_S, exc)
        except UpstreamError as exc:
            if _is_wedge_error(exc):
                task.wedge_streak += 1
            else:
                task.wedge_streak = 0
            if exc.retryable and task.attempts < self.max_attempts:
                delay = min(_RETRY_MAX_S, _RETRY_BASE_S * 2 ** (task.attempts - 1))
                if _is_wedge_error(exc):
                    log.warning(
                        "task %s requeued after wedged-session error "
                        "(streak %d), retrying in %.0fs: %s",
                        task.id, task.wedge_streak, delay, exc.message,
                    )
                self._requeue(task, delay, exc)
            else:
                task.status = TaskStatus.FAILED
                task.error = {"message": exc.message, "code": exc.code}
        except Muse2APIError as exc:
            task.status = TaskStatus.FAILED
            task.error = {"message": exc.message, "code": exc.code}
        except Exception as exc:  # noqa: BLE001
            log.exception("task %s crashed", task.id)
            task.status = TaskStatus.FAILED
            task.error = {"message": str(exc), "code": "internal_error"}
        finally:
            task.updated_at = time.time()
            self._running.pop(task.id, None)
            self._wake.set()
            if task.finished:
                await self._finish(task)
            else:
                self._persist()

    def _requeue(self, task: Task, delay: float, exc: Muse2APIError) -> None:
        task.status = TaskStatus.QUEUED
        task.next_run_at = time.time() + delay
        task.error = {"message": exc.message, "code": exc.code, "retrying": True}
        log.info("task %s back in queue for %.0fs (%s)", task.id, delay, exc.code)

    def _spawn_finish(self, task: Task) -> None:
        ctx = self._contexts.get(task.id) or contextvars.copy_context()
        ctx.run(asyncio.create_task, self._finish(task))

    async def _finish(self, task: Task) -> None:
        task.finished_at = time.time()
        task.updated_at = task.finished_at
        self._contexts.pop(task.id, None)
        if task.durable:
            self._drop_inputs(task)
        self._persist()
        if self.on_finish:
            try:
                await self.on_finish(task)
            except Exception:  # noqa: BLE001
                log.exception("on_finish hook failed for task %s", task.id)
        if self.notifier and task.webhook_url:
            self.notifier(task)

    async def _run_legacy(self, task: Task, runner: Runner) -> None:
        def progress(p: int) -> None:
            task.progress = max(task.progress, min(99, int(p)))
            task.updated_at = time.time()

        task.status = TaskStatus.RUNNING
        task.attempts = 1
        task.started_at = time.time()
        try:
            task.result = await runner(progress)
            task.status = TaskStatus.SUCCEEDED
            task.progress = 100
        except asyncio.CancelledError:
            task.status = TaskStatus.CANCELLED
        except Muse2APIError as exc:
            task.status = TaskStatus.FAILED
            task.error = {"message": exc.message, "code": exc.code}
        except Exception as exc:  # noqa: BLE001
            log.exception("task %s crashed", task.id)
            task.status = TaskStatus.FAILED
            task.error = {"message": str(exc), "code": "internal_error"}
        finally:
            self._running.pop(task.id, None)
            await self._finish(task)

    # ------------------------------------------------------------ control
    async def cancel(self, task_id: str) -> bool:
        running = self._running.get(task_id)
        if running is not None:
            running.cancel()
            return True
        task = self._tasks.get(task_id)
        if task is None or task.finished:
            return False
        task.status = TaskStatus.CANCELLED
        await self._finish(task)
        return True

    async def shutdown(self) -> None:
        self._stopping = True
        if self._dispatcher:
            self._dispatcher.cancel()
            await asyncio.gather(self._dispatcher, return_exceptions=True)
        for t in list(self._running.values()):
            t.cancel()
        if self._running:
            await asyncio.gather(*self._running.values(), return_exceptions=True)
        self._persist()
