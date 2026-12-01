"""Web UI backend: dashboard data + chat, behind oauth2-proxy (Keycloak)."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections import defaultdict, deque
from pathlib import Path

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse, Response, StreamingResponse
from starlette.routing import Mount, Route
from starlette.staticfiles import StaticFiles

from . import agent, mcp_bridge
from . import settings as cfg
from .llm import LLMError

log = logging.getLogger("gke-ops-web")
STATIC = Path(__file__).parent / "static"
_recent: dict[str, deque] = defaultdict(deque)


class AuthError(Exception):
    pass


def _unwrap(exc: BaseException) -> BaseException:
    """anyio task groups wrap errors in ExceptionGroups; find the real one."""
    while isinstance(exc, BaseExceptionGroup) and exc.exceptions:
        exc = exc.exceptions[0]
    return exc


def current_user(request: Request) -> str:
    s = cfg.settings
    raw = request.headers.get(s.user_header) or request.headers.get("X-Auth-Request-Preferred-Username") or s.dev_user
    if not raw:
        raise AuthError("Not signed in (no identity header from oauth2-proxy).")
    if s.required_group:
        groups = [g.strip() for g in request.headers.get(s.groups_header, "").split(",")]
        if s.required_group not in groups and not s.dev_user:
            raise AuthError(f"You need to be in Keycloak group {s.required_group}.")
    m = re.match(s.userid_regex, raw.strip())
    userid = (m.group(1) if m and m.groups() else raw).strip().lower()
    if not re.match(r"^[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?$", userid):
        raise AuthError(f"Your username {raw!r} can't be mapped to a service account id.")
    return userid


def _rate_limited(userid: str) -> bool:
    window = _recent[userid]
    now = time.time()
    while window and now - window[0] > 60:
        window.popleft()
    if len(window) >= cfg.settings.chats_per_minute:
        return True
    window.append(now)
    return False


async def index(_: Request) -> Response:
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})


async def healthz(_: Request) -> Response:
    return JSONResponse({"ok": True})


async def me(request: Request) -> Response:
    try:
        userid = current_user(request)
    except AuthError as exc:
        return JSONResponse({"error": str(exc)}, status_code=401)
    async with mcp_bridge.session(userid) as mcp:
        info = await mcp.call_json("whoami", {})
    return JSONResponse({"userid": userid, "title": cfg.settings.app_title,
                         "namespaces": info.get("namespaces") or cfg.settings.namespaces, "whoami": info})


async def overview(request: Request) -> Response:
    """Dashboard: namespace capacity, my usage, my cronjobs, my pods. No LLM involved."""
    try:
        userid = current_user(request)
    except AuthError as exc:
        return JSONResponse({"error": str(exc)}, status_code=401)
    ns = request.query_params.get("namespace", "")
    if not re.match(r"^[a-z0-9-]{1,63}$", ns):
        return JSONResponse({"error": "namespace required"}, status_code=400)
    async with mcp_bridge.session(userid) as mcp:
        capacity, usage, cronjobs, workloads = await asyncio.gather(
            mcp.call_json("namespace_capacity", {"namespace": ns}),
            mcp.call_json("my_resource_usage", {"namespace": ns}),
            mcp.call_json("list_my_cronjobs", {"namespace": ns}),
            mcp.call_json("list_my_workloads", {"namespace": ns}),
        )
    return JSONResponse({
        "namespace": ns,
        "capacity": capacity,
        "usage": usage.get(ns, usage) if isinstance(usage, dict) else usage,
        "cronjobs": cronjobs.get(ns, cronjobs) if isinstance(cronjobs, dict) else cronjobs,
        "workloads": workloads.get(ns, workloads) if isinstance(workloads, dict) else workloads,
    })


async def chat(request: Request) -> Response:
    try:
        userid = current_user(request)
    except AuthError as exc:
        return JSONResponse({"error": str(exc)}, status_code=401)
    if _rate_limited(userid):
        return JSONResponse({"error": "Too many questions in the last minute - please wait a moment."}, status_code=429)
    try:
        body = await request.json()
        messages = body.get("messages") or []
        attachments = body.get("attachments") or []
        namespace = str(body.get("namespace") or "")[:63]
        assert isinstance(messages, list) and isinstance(attachments, list)
    except (ValueError, AssertionError):
        return JSONResponse({"error": "bad request"}, status_code=400)

    async def stream():
        started = time.time()
        try:
            async for event in agent.run(userid, namespace, messages, attachments):
                yield f"data: {json.dumps(event)}\n\n"
        except Exception as raw:  # noqa: BLE001
            exc = _unwrap(raw)
            if isinstance(exc, ValueError):
                text = str(exc)
            elif isinstance(exc, LLMError):
                log.warning("llm error for %s: %s", userid, exc)
                text = f"The AI model is unavailable right now ({exc})."
            else:
                log.exception("chat failed for %s", userid, exc_info=raw)
                text = "Something went wrong talking to the cluster tools. Please retry."
            yield f"data: {json.dumps({'type': 'error', 'text': text})}\n\n"
        finally:
            log.info("chat user=%s ns=%s seconds=%.1f", userid, namespace, time.time() - started)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def create_app() -> Starlette:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for noisy in ("httpx2", "httpx", "mcp"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    if not cfg.settings.mcp_auth_secret:
        raise RuntimeError("MCP_AUTH_SECRET is required")
    return Starlette(routes=[
        Route("/", index),
        Route("/healthz", healthz),
        Route("/api/me", me),
        Route("/api/overview", overview),
        Route("/api/chat", chat, methods=["POST"]),
        Mount("/static", StaticFiles(directory=STATIC), name="static"),
    ])


def main() -> None:
    import os

    import uvicorn

    uvicorn.run(create_app(), host=os.environ.get("HOST", "127.0.0.1"), port=int(os.environ.get("PORT", "8000")),
                proxy_headers=False, log_level="info")


if __name__ == "__main__":
    main()
