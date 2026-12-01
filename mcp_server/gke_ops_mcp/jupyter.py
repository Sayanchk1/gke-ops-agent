"""Read a user's notebooks through the JupyterHub REST API (optional).

Needs a JupyterHub service token with scope `access:servers` (and `read:users`)
- configured as JUPYTERHUB_API_TOKEN. Only the calling user's own server is
ever addressed, so one user cannot read another user's notebooks via the tool.
"""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import quote

import httpx2
from mcp.server.mcpserver.exceptions import ToolError

from . import config

ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def enabled() -> bool:
    s = config.settings
    return bool(s.jupyterhub_url and s.jupyterhub_api_token)


def _username(userid: str) -> str:
    return config.settings.jupyterhub_username_template.format(userid=userid)


def _clean_path(path: str) -> str:
    path = (path or "").strip().lstrip("/")
    if ".." in path.split("/"):
        raise ToolError("Path traversal is not allowed.")
    return path


async def _get(userid: str, path: str, content: bool) -> dict[str, Any]:
    s = config.settings
    url = f"{s.jupyterhub_url}/user/{quote(_username(userid))}/api/contents/{quote(_clean_path(path))}"
    async with httpx2.AsyncClient(timeout=30.0) as c:
        try:
            resp = await c.get(url, params={"content": "1" if content else "0"}, headers={"Authorization": f"token {s.jupyterhub_api_token}"})
        except httpx2.HTTPError as exc:
            raise ToolError(f"JupyterHub unreachable: {exc}") from exc
    if resp.status_code in (302, 424, 503) or "/hub/" in str(resp.headers.get("location", "")):
        raise ToolError("Your Jupyter server is not running. Start it from JupyterHub, then ask again.")
    if resp.status_code == 404:
        raise ToolError(f"Not found in your Jupyter home: {path}")
    if resp.status_code == 403:
        raise ToolError("The assistant's JupyterHub token lacks access:servers scope.")
    if resp.status_code >= 400:
        raise ToolError(f"JupyterHub error {resp.status_code}: {resp.text[:300]}")
    return resp.json()


async def list_dir(userid: str, path: str = "") -> dict[str, Any]:
    data = await _get(userid, path, content=True)
    if data.get("type") != "directory":
        return {"path": data.get("path"), "type": data.get("type")}
    entries = sorted(data.get("content") or [], key=lambda e: e.get("last_modified") or "", reverse=True)
    return {
        "path": data.get("path") or "/",
        "entries": [
            {"name": e["name"], "type": e["type"], "path": e["path"], "last_modified": e.get("last_modified"), "size": e.get("size")}
            for e in entries[:200]
        ],
    }


def _src(value: Any) -> str:
    return "".join(value) if isinstance(value, list) else (value or "")


def summarize_notebook(nb: dict[str, Any], include_outputs: bool = True, max_chars: int = 60000) -> dict[str, Any]:
    cells_out = []
    errors = []
    total = 0
    for idx, cell in enumerate(nb.get("cells", [])):
        src = _src(cell.get("source"))
        item: dict[str, Any] = {"index": idx, "type": cell.get("cell_type"), "source": src}
        if cell.get("cell_type") == "code":
            item["execution_count"] = cell.get("execution_count")
            for out in cell.get("outputs", []) or []:
                if out.get("output_type") == "error":
                    tb = ANSI.sub("", "\n".join(out.get("traceback") or []))
                    err = {"cell": idx, "error": f"{out.get('ename')}: {out.get('evalue')}", "traceback_tail": tb[-2500:]}
                    errors.append(err)
                    item["error"] = err["error"]
                elif include_outputs and out.get("output_type") == "stream" and out.get("name") == "stderr":
                    item["stderr_tail"] = _src(out.get("text"))[-1500:]
        total += len(json.dumps(item))
        if total > max_chars:
            cells_out.append({"note": f"truncated after {idx} cells; ask for a specific cell range"})
            break
        cells_out.append(item)
    kernel = (nb.get("metadata") or {}).get("kernelspec", {}).get("display_name")
    return {"kernel": kernel, "cell_count": len(nb.get("cells", [])), "errors": errors, "cells": cells_out}


async def read_file(userid: str, path: str, include_outputs: bool = True) -> dict[str, Any]:
    data = await _get(userid, path, content=True)
    if data.get("type") == "directory":
        return await list_dir(userid, path)
    if data.get("type") == "notebook":
        return {"path": data["path"], **summarize_notebook(data.get("content") or {}, include_outputs)}
    content = data.get("content") or ""
    if data.get("format") == "base64":
        return {"path": data["path"], "note": "binary file - not shown"}
    return {"path": data["path"], "content": content[:60000], "truncated": len(content) > 60000}
