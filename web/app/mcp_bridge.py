"""Talk to the GKE Ops MCP server on behalf of one logged-in user."""

from __future__ import annotations

import json
import time
from contextlib import asynccontextmanager
from typing import Any

import httpx2
import jwt
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from . import settings as cfg

_tool_cache: tuple[list[dict], float] = ([], 0.0)


def mint_token(userid: str, ttl: int = 300) -> str:
    s = cfg.settings
    now = int(time.time())
    return jwt.encode({"sub": userid, "aud": s.mcp_auth_audience, "iss": "gke-ops-web", "iat": now, "exp": now + ttl},
                      s.mcp_auth_secret, algorithm="HS256")


@asynccontextmanager
async def session(userid: str):
    """One MCP client connection for a chat turn (all tool calls reuse it)."""
    headers = {"Authorization": f"Bearer {mint_token(userid)}"}
    async with httpx2.AsyncClient(headers=headers, timeout=httpx2.Timeout(120.0, connect=5.0)) as http:
        async with Client(streamable_http_client(cfg.settings.mcp_url, http_client=http, terminate_on_close=False)) as client:
            yield McpSession(client)


class McpSession:
    def __init__(self, client: Client):
        self.client = client

    async def tools(self) -> list[dict]:
        """Tool list in Anthropic format; cached for 5 minutes (same for every user)."""
        global _tool_cache
        cached, at = _tool_cache
        if cached and time.time() - at < 300:
            return cached
        result = await self.client.list_tools()
        tools = [{"name": t.name, "description": t.description or "", "input_schema": t.input_schema} for t in result.tools]
        _tool_cache = (tools, time.time())
        return tools

    async def call(self, name: str, args: dict[str, Any]) -> tuple[str, bool]:
        """Returns (text, is_error)."""
        try:
            result = await self.client.call_tool(name, args)
        except Exception as exc:  # transport failure
            return f"Tool call failed: {exc}", True
        parts = []
        for c in result.content or []:
            text = getattr(c, "text", None)
            parts.append(text if text is not None else str(c))
        if not parts and getattr(result, "structured_content", None):
            parts.append(json.dumps(result.structured_content))
        return "\n".join(parts), bool(result.is_error)

    async def call_json(self, name: str, args: dict[str, Any]) -> Any:
        text, is_error = await self.call(name, args)
        if is_error:
            return {"error": text}
        try:
            return json.loads(text)
        except ValueError:
            return {"text": text}
