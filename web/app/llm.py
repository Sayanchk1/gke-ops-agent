"""Claude Messages API via Anthropic directly or via Vertex AI (same payload)."""

from __future__ import annotations

import time
from typing import Any

import httpx2

from . import settings as cfg

_client: httpx2.AsyncClient | None = None
_gcp_token: tuple[str, float] = ("", 0.0)


class LLMError(Exception):
    pass


def client() -> httpx2.AsyncClient:
    global _client
    if _client is None:
        _client = httpx2.AsyncClient(timeout=httpx2.Timeout(180.0, connect=10.0))
    return _client


async def _vertex_token() -> str:
    global _gcp_token
    s = cfg.settings
    if s.gcp_access_token:
        return s.gcp_access_token
    tok, exp = _gcp_token
    if tok and time.time() < exp - 120:
        return tok
    resp = await client().get(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        headers={"Metadata-Flavor": "Google"}, timeout=5.0,
    )
    resp.raise_for_status()
    data = resp.json()
    _gcp_token = (data["access_token"], time.time() + int(data.get("expires_in", 300)))
    return _gcp_token[0]


async def create_message(
    system: list[dict], messages: list[dict], tools: list[dict], tool_choice: dict | None = None
) -> dict[str, Any]:
    s = cfg.settings
    body: dict[str, Any] = {"max_tokens": s.max_tokens, "system": system, "messages": messages}
    if tools:
        body["tools"] = tools
        if tool_choice:
            body["tool_choice"] = tool_choice

    if s.llm_provider == "vertex":
        host = s.vertex_base_url or (
            "https://aiplatform.googleapis.com" if s.vertex_region == "global" else f"https://{s.vertex_region}-aiplatform.googleapis.com"
        )
        url = f"{host}/v1/projects/{s.vertex_project}/locations/{s.vertex_region}/publishers/anthropic/models/{s.llm_model}:rawPredict"
        body["anthropic_version"] = "vertex-2023-10-16"
        headers = {"Authorization": f"Bearer {await _vertex_token()}", "Content-Type": "application/json"}
    else:
        url = f"{s.anthropic_base_url.rstrip('/')}/v1/messages"
        body["model"] = s.llm_model
        headers = {"x-api-key": s.anthropic_api_key, "anthropic-version": "2023-06-01", "Content-Type": "application/json"}

    last_exc: Exception | None = None
    for attempt in range(3):
        try:
            resp = await client().post(url, json=body, headers=headers)
        except httpx2.HTTPError as exc:
            last_exc = exc
        else:
            if resp.status_code in (429, 500, 502, 503, 529):
                last_exc = LLMError(f"LLM busy ({resp.status_code})")
            elif resp.status_code >= 400:
                raise LLMError(f"LLM error {resp.status_code}: {resp.text[:400]}")
            else:
                return resp.json()
        await _sleep(2 ** attempt)
    raise LLMError(str(last_exc))


async def _sleep(seconds: float) -> None:
    import anyio

    await anyio.sleep(seconds)
