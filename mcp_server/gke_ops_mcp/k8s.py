"""Minimal async Kubernetes REST client that acts as the user's service account.

Uses the pod's own token to authenticate and the `Impersonate-User` header to
act as `system:serviceaccount:<ns>:test-ac-<userid>-job`. The API server then
applies the *user's* RBAC, so nobody sees more than they could with kubectl.
Only namespaced Roles are needed (verb `impersonate` on `serviceaccounts`).
"""

from __future__ import annotations

import json
import re
import ssl
import time
from typing import Any

import httpx2
from mcp.server.mcpserver.exceptions import ToolError

from . import config

_client: httpx2.AsyncClient | None = None
_token_cache: tuple[str, float] = ("", 0.0)

NAME_RE = re.compile(r"^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$")


def _verify() -> ssl.SSLContext | bool:
    s = config.settings
    if not s.k8s_verify_tls:
        return False
    try:
        return ssl.create_default_context(cafile=s.k8s_ca_file)
    except (FileNotFoundError, OSError):
        return True


def client() -> httpx2.AsyncClient:
    global _client
    if _client is None:
        _client = httpx2.AsyncClient(
            base_url=config.settings.k8s_api,
            verify=_verify(),
            timeout=httpx2.Timeout(30.0, connect=5.0),
            limits=httpx2.Limits(max_connections=200, max_keepalive_connections=50),
        )
    return _client


async def close_client() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


def _server_token() -> str:
    """Projected SA tokens rotate, so re-read the file every minute."""
    global _token_cache
    s = config.settings
    if s.k8s_token:
        return s.k8s_token
    token, read_at = _token_cache
    if token and time.time() - read_at < 60:
        return token
    with open(s.k8s_token_file, encoding="utf-8") as fh:
        token = fh.read().strip()
    _token_cache = (token, time.time())
    return token


def check_name(value: str, what: str = "name") -> str:
    if not value or not NAME_RE.match(value):
        raise ToolError(f"Invalid {what}: {value!r}")
    return value


class K8s:
    """API access scoped to one user and one namespace's service account."""

    def __init__(self, userid: str):
        self.userid = userid
        self.s = config.settings

    def check_namespace(self, namespace: str) -> str:
        check_name(namespace, "namespace")
        allowed = self.s.all_namespaces()
        if allowed and namespace not in allowed:
            raise ToolError(f"Namespace {namespace!r} is not served by this assistant. Available: {', '.join(allowed)}")
        return namespace

    def _headers(self, namespace: str) -> dict[str, str]:
        headers = {"Authorization": f"Bearer {_server_token()}", "Accept": "application/json"}
        if self.s.impersonate:
            headers["Impersonate-User"] = self.s.user_sa_username(self.userid, namespace)
        return headers

    async def request(
        self,
        method: str,
        path: str,
        namespace: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any = None,
        content_type: str = "application/json",
        raw: bool = False,
        not_found_ok: bool = False,
    ) -> Any:
        headers = self._headers(namespace)
        content = None
        if body is not None:
            headers["Content-Type"] = content_type
            content = json.dumps(body)
        try:
            resp = await client().request(method, path, params=params, headers=headers, content=content)
        except httpx2.HTTPError as exc:
            raise ToolError(f"Kubernetes API unreachable: {exc}") from exc

        if resp.status_code == 404 and not_found_ok:
            return None
        if resp.status_code >= 400:
            raise ToolError(self._explain_error(resp, method, path, namespace))
        if raw:
            return resp.text
        return resp.json() if resp.content else {}

    def _explain_error(self, resp: httpx2.Response, method: str, path: str, namespace: str) -> str:
        try:
            message = resp.json().get("message", resp.text)
        except ValueError:
            message = resp.text[:500]
        who = self.s.user_sa_username(self.userid, namespace) if self.s.impersonate else "the assistant"
        if resp.status_code == 403:
            return (
                f"Forbidden: {who} is not allowed to {method} {path}. "
                f"Kubernetes said: {message}. Ask the platform team to grant this in the namespace Role."
            )
        if resp.status_code == 404:
            return f"Not found: {path} ({message})"
        return f"Kubernetes API error {resp.status_code} on {method} {path}: {message}"

    # Convenience wrappers --------------------------------------------------
    async def get(self, path: str, namespace: str, **kw) -> Any:
        return await self.request("GET", path, namespace, **kw)

    async def list_items(self, path: str, namespace: str, params: dict[str, Any] | None = None) -> list[dict]:
        items: list[dict] = []
        params = dict(params or {})
        params.setdefault("limit", 500)
        for _ in range(20):  # hard cap: 10k objects
            data = await self.get(path, namespace, params=params)
            items.extend(data.get("items", []))
            cont = (data.get("metadata") or {}).get("continue")
            if not cont:
                break
            params["continue"] = cont
        return items

    async def pods(self, namespace: str, label_selector: str = "") -> list[dict]:
        params = {"labelSelector": label_selector} if label_selector else None
        return await self.list_items(f"/api/v1/namespaces/{namespace}/pods", namespace, params)

    async def pod(self, namespace: str, name: str) -> dict:
        return await self.get(f"/api/v1/namespaces/{namespace}/pods/{check_name(name, 'pod')}", namespace)

    async def cronjobs(self, namespace: str) -> list[dict]:
        return await self.list_items(f"/apis/batch/v1/namespaces/{namespace}/cronjobs", namespace)

    async def cronjob(self, namespace: str, name: str) -> dict:
        return await self.get(f"/apis/batch/v1/namespaces/{namespace}/cronjobs/{check_name(name, 'cronjob')}", namespace)

    async def jobs(self, namespace: str, label_selector: str = "") -> list[dict]:
        params = {"labelSelector": label_selector} if label_selector else None
        return await self.list_items(f"/apis/batch/v1/namespaces/{namespace}/jobs", namespace, params)

    async def job(self, namespace: str, name: str, not_found_ok: bool = False) -> dict | None:
        return await self.get(
            f"/apis/batch/v1/namespaces/{namespace}/jobs/{check_name(name, 'job')}", namespace, not_found_ok=not_found_ok
        )

    async def events(self, namespace: str, involved_name: str = "", kind: str = "") -> list[dict]:
        selectors = []
        if involved_name:
            selectors.append(f"involvedObject.name={involved_name}")
        if kind:
            selectors.append(f"involvedObject.kind={kind}")
        params = {"fieldSelector": ",".join(selectors)} if selectors else None
        items = await self.list_items(f"/api/v1/namespaces/{namespace}/events", namespace, params)
        items.sort(key=lambda e: e.get("lastTimestamp") or e.get("eventTime") or "", reverse=True)
        return items

    async def resource_quotas(self, namespace: str) -> list[dict]:
        return await self.list_items(f"/api/v1/namespaces/{namespace}/resourcequotas", namespace)

    async def limit_ranges(self, namespace: str) -> list[dict]:
        return await self.list_items(f"/api/v1/namespaces/{namespace}/limitranges", namespace)

    async def pod_metrics(self, namespace: str) -> dict[str, dict] | None:
        """Live CPU/memory per pod from metrics-server; None if unavailable."""
        try:
            items = await self.list_items(f"/apis/metrics.k8s.io/v1beta1/namespaces/{namespace}/pods", namespace)
        except ToolError:
            return None
        return {m["metadata"]["name"]: m for m in items}

    async def configmap(self, namespace: str, name: str) -> dict | None:
        try:
            return await self.get(
                f"/api/v1/namespaces/{namespace}/configmaps/{check_name(name, 'configmap')}", namespace, not_found_ok=True
            )
        except ToolError:
            return None

    async def logs(
        self,
        namespace: str,
        pod: str,
        container: str = "",
        tail_lines: int = 200,
        previous: bool = False,
        since_seconds: int = 0,
    ) -> str:
        params: dict[str, Any] = {"tailLines": tail_lines, "timestamps": "false"}
        if container:
            params["container"] = check_name(container, "container")
        if previous:
            params["previous"] = "true"
        if since_seconds:
            params["sinceSeconds"] = since_seconds
        return await self.get(
            f"/api/v1/namespaces/{namespace}/pods/{check_name(pod, 'pod')}/log", namespace, params=params, raw=True
        )
