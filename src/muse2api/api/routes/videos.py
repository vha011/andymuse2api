from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from ...core.media import load_image_ref
from ...core.models import resolve_model
from ...drivers.base import InputImage, VideoRequest
from ...errors import NotFound
from ...services.container import Services
from ...services.tasks import Task, task_view
from ...services.webhooks import validate_webhook_url
from ..deps import caller_key, get_services, owns_task, pin_for_key, public_base, require_api_key
from ..schemas import VideoCreateRequest

router = APIRouter(tags=["videos"], dependencies=[Depends(require_api_key)])


def _task_view(task: Task, svc: Services | None = None) -> dict:
    view = task_view(task)
    if svc is not None:
        view["queue_position"] = svc.tasks.queue_position(task)
    return view


async def run_video_task(svc: Services, task: Task, progress) -> dict:
    """Durable handler: (re)builds the request from the stored payload."""
    p = task.payload or {}
    inputs = svc.tasks.inputs(task)
    first_frame = InputImage(*inputs[0]) if inputs else None
    req = VideoRequest(prompt=p["prompt"], model=p["model"], size=p.get("size"),
                       duration=p.get("duration"), first_frame=first_frame,
                       timeout=svc.settings.video_timeout, on_progress=progress)
    pin = pin_for_key(svc, task.owner)
    result = await (svc.gateway.generate_video(req, pin=pin) if pin
                    else svc.gateway.generate_video(req))
    name = svc.media.save(result.data, result.mime, prefix="vid")
    return {"url": f"{p['base']}/v1/media/{name}", "mime": result.mime,
            "width": result.width, "height": result.height}


@router.post("/v1/videos")
async def create_video(body: VideoCreateRequest, request: Request,
                       svc: Services = Depends(get_services)) -> dict:
    request.state.model = body.model  # logged even if it does not resolve
    spec = resolve_model(body.model, "video")
    request.state.model = body.model or spec.id
    webhook = validate_webhook_url(body.webhook_url)
    frame_ref = body.image or body.input_reference
    inputs = [await load_image_ref(frame_ref)] if frame_ref else []
    duration = body.duration or body.seconds
    payload = {"prompt": body.prompt, "model": spec.id, "size": body.size,
               "duration": duration, "base": public_base(request)}
    request_meta = {"model": spec.id, "prompt": body.prompt, "size": body.size,
                    "duration": duration, "has_first_frame": bool(inputs)}
    task = svc.tasks.submit("video", request_meta, payload=payload, inputs=inputs,
                            owner=caller_key(request), webhook_url=webhook)
    request.state.task_id = task.id
    return _task_view(task, svc)


def _owned(task_id: str, request: Request, svc: Services) -> Task:
    task = svc.tasks.get(task_id)
    if task is None or task.kind != "video" or not owns_task(request, task):
        raise NotFound(f"video task '{task_id}' not found")
    return task


@router.get("/v1/videos/{task_id}")
async def get_video(task_id: str, request: Request,
                    svc: Services = Depends(get_services)) -> dict:
    task = _owned(task_id, request, svc)
    request.state.model = task.request.get("model")
    return _task_view(task, svc)


@router.delete("/v1/videos/{task_id}")
async def cancel_video(task_id: str, request: Request,
                       svc: Services = Depends(get_services)) -> dict:
    task = _owned(task_id, request, svc)
    await svc.tasks.cancel(task.id)
    return _task_view(task, svc)
