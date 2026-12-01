"""Who is calling? Resolves the end user from the MCP request.

The web UI (which owns Keycloak login) signs a short-lived HS256 JWT:
    {"sub": "<userid>", "aud": "gke-ops-mcp", "exp": ...}
and sends it as `Authorization: Bearer <jwt>`. Raw headers are never trusted
as identity on their own.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

import jwt
from mcp.server.mcpserver.exceptions import ToolError

from . import config


class AuthError(Exception):
    pass


def userid_from_headers(headers: Mapping[str, str] | None) -> str:
    s = config.settings
    headers = {k.lower(): v for k, v in (headers or {}).items()}

    auth = headers.get("authorization", "")
    if auth.lower().startswith("bearer ") and s.auth_secret:
        token = auth.split(" ", 1)[1].strip()
        try:
            claims = jwt.decode(
                token,
                s.auth_secret,
                algorithms=["HS256"],
                audience=s.auth_audience,
                options={"require": ["exp", "sub"]},
                leeway=10,
            )
        except jwt.PyJWTError as exc:
            raise AuthError(f"invalid token: {exc}") from exc
        userid = str(claims["sub"]).lower()
    elif s.allow_debug_user and headers.get("x-debug-user"):
        userid = headers["x-debug-user"].lower()
    else:
        raise AuthError("missing bearer token")

    if not s.valid_userid(userid):
        raise AuthError(f"user id {userid!r} does not match USERID_PATTERN")
    return userid


def current_user(ctx) -> str:
    """Resolve the user for a tool call, raising a model-readable ToolError."""
    try:
        return userid_from_headers(ctx.headers)
    except AuthError as exc:
        raise ToolError(f"Not authenticated: {exc}") from exc


class BearerAuthMiddleware:
    """ASGI middleware: reject unauthenticated HTTP requests before MCP runs."""

    def __init__(self, app, open_paths: tuple[str, ...] = ("/healthz", "/readyz")):
        self.app = app
        self.open_paths = open_paths

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("path") in self.open_paths:
            return await self.app(scope, receive, send)
        headers = {k.decode("latin-1"): v.decode("latin-1") for k, v in scope.get("headers", [])}
        try:
            userid_from_headers(headers)
        except AuthError as exc:
            body = json.dumps({"error": "unauthorized", "detail": str(exc)}).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return
        return await self.app(scope, receive, send)
