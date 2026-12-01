"""Google Cloud access (GCS + Cloud Logging) via REST and Workload Identity.

The MCP server's Kubernetes SA is bound to a Google SA with
roles/storage.objectViewer on the event-log bucket(s) and roles/logging.viewer.
Per-user scoping is enforced here with GCS_ALLOWED_PREFIXES (supports {userid}).
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import quote

import httpx2
from mcp.server.mcpserver.exceptions import ToolError

from . import config

METADATA_TOKEN_URL = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"

_token: tuple[str, float] = ("", 0.0)
_client: httpx2.AsyncClient | None = None


def client() -> httpx2.AsyncClient:
    global _client
    if _client is None:
        _client = httpx2.AsyncClient(timeout=httpx2.Timeout(60.0, connect=5.0))
    return _client


async def close_client() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


async def access_token() -> str:
    global _token
    s = config.settings
    if s.gcp_access_token:
        return s.gcp_access_token
    tok, exp = _token
    if tok and time.time() < exp - 120:
        return tok
    try:
        resp = await client().get(METADATA_TOKEN_URL, headers={"Metadata-Flavor": "Google"}, timeout=5.0)
        resp.raise_for_status()
    except httpx2.HTTPError as exc:
        raise ToolError(f"Could not get a Google access token from the metadata server (Workload Identity): {exc}") from exc
    data = resp.json()
    _token = (data["access_token"], time.time() + int(data.get("expires_in", 300)))
    return _token[0]


def split_gs(uri: str) -> tuple[str, str]:
    if not uri.startswith("gs://"):
        raise ToolError(f"Expected a gs:// URI, got {uri!r}")
    rest = uri[5:]
    bucket, _, obj = rest.partition("/")
    if not bucket:
        raise ToolError(f"Bad GCS URI {uri!r}")
    return bucket, obj


def check_allowed(uri: str, userid: str) -> None:
    s = config.settings
    prefixes = s.gcs_prefixes_for(userid)
    if not prefixes:
        raise ToolError("GCS access is not enabled on this assistant (GCS_ALLOWED_PREFIXES is empty).")
    if ".." in uri:
        raise ToolError("Path traversal is not allowed.")
    if not any(uri.startswith(p) for p in prefixes):
        raise ToolError(f"{uri} is outside the GCS locations you may read: {', '.join(prefixes)}")


async def _auth_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {await access_token()}"}


def _raise_for(resp: httpx2.Response, what: str) -> None:
    if resp.status_code == 404:
        raise ToolError(f"Not found in GCS: {what}")
    if resp.status_code == 403:
        raise ToolError(f"The assistant's Google service account cannot read {what} (403). Ask the platform team to grant storage.objectViewer.")
    if resp.status_code >= 400:
        raise ToolError(f"GCS error {resp.status_code} for {what}: {resp.text[:300]}")


async def list_objects(uri: str, delimiter: str = "", max_results: int = 2000) -> dict[str, list]:
    """List objects (and 'directories' if delimiter='/') under a gs:// prefix."""
    bucket, prefix = split_gs(uri)
    s = config.settings
    url = f"{s.gcs_api}/storage/v1/b/{bucket}/o"
    params: dict[str, Any] = {"prefix": prefix, "maxResults": 1000, "fields": "items(name,size,updated),prefixes,nextPageToken"}
    if delimiter:
        params["delimiter"] = delimiter
    objects: list[dict] = []
    prefixes: list[str] = []
    for _ in range(50):
        resp = await client().get(url, params=params, headers=await _auth_headers())
        _raise_for(resp, uri)
        data = resp.json()
        objects.extend({"uri": f"gs://{bucket}/{o['name']}", "size": int(o.get("size", 0)), "updated": o.get("updated")} for o in data.get("items", []))
        prefixes.extend(f"gs://{bucket}/{p}" for p in data.get("prefixes", []))
        token = data.get("nextPageToken")
        if not token or len(objects) >= max_results:
            break
        params["pageToken"] = token
    return {"objects": objects[:max_results], "prefixes": prefixes}


async def object_meta(uri: str) -> dict:
    bucket, name = split_gs(uri)
    resp = await client().get(f"{config.settings.gcs_api}/storage/v1/b/{bucket}/o/{quote(name, safe='')}", headers=await _auth_headers())
    _raise_for(resp, uri)
    return resp.json()


async def read_text(uri: str, max_bytes: int) -> tuple[str, bool]:
    """Read up to max_bytes; returns (text, truncated)."""
    bucket, name = split_gs(uri)
    url = f"{config.settings.gcs_api}/storage/v1/b/{bucket}/o/{quote(name, safe='')}"
    headers = {**(await _auth_headers()), "Range": f"bytes=0-{max_bytes}"}
    resp = await client().get(url, params={"alt": "media"}, headers=headers)
    _raise_for(resp, uri)
    data = resp.content
    truncated = len(data) > max_bytes
    return data[:max_bytes].decode("utf-8", errors="replace"), truncated


async def stream_lines(uri: str, max_bytes: int) -> AsyncIterator[str]:
    """Stream an object line by line (for big Spark event logs)."""
    bucket, name = split_gs(uri)
    url = f"{config.settings.gcs_api}/storage/v1/b/{bucket}/o/{quote(name, safe='')}"
    seen = 0
    async with client().stream("GET", url, params={"alt": "media"}, headers=await _auth_headers()) as resp:
        if resp.status_code >= 400:
            await resp.aread()
            _raise_for(resp, uri)
        decompressor = None
        if name.endswith(".zstd") or name.endswith(".zst"):
            try:
                import zstandard  # type: ignore

                decompressor = zstandard.ZstdDecompressor().decompressobj()
            except ImportError as exc:
                raise ToolError("This event log is zstd-compressed; install 'zstandard' in the MCP image or set spark.eventLog.compress=false.") from exc
        elif name.endswith((".lz4", ".snappy", ".lzf")):
            raise ToolError(
                f"Event log {uri} uses a Spark-specific compression codec. Set spark.eventLog.compression.codec=zstd "
                "(and add 'zstandard' to the image) or spark.eventLog.compress=false."
            )
        buf = b""
        async for chunk in resp.aiter_bytes():
            seen += len(chunk)
            if decompressor is not None:
                chunk = decompressor.decompress(chunk)
            buf += chunk
            *complete, buf = buf.split(b"\n")
            for line in complete:
                yield line.decode("utf-8", errors="replace")
            if seen > max_bytes:
                yield '{"Event":"_Truncated"}'
                return
        if buf:
            yield buf.decode("utf-8", errors="replace")


async def search_logs(filter_expr: str, limit: int = 200) -> list[dict]:
    s = config.settings
    body = {
        "resourceNames": [f"projects/{s.gcp_project}"],
        "filter": filter_expr,
        "orderBy": "timestamp desc",
        "pageSize": min(limit, 1000),
    }
    resp = await client().post(f"{s.logging_api}/v2/entries:list", json=body, headers=await _auth_headers())
    if resp.status_code == 403:
        raise ToolError("The assistant's Google service account lacks roles/logging.viewer.")
    if resp.status_code >= 400:
        raise ToolError(f"Cloud Logging error {resp.status_code}: {resp.text[:300]}")
    return resp.json().get("entries", [])
