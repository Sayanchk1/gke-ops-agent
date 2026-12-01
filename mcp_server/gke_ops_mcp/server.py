"""GKE Ops MCP server: help users understand their notebook jobs and CronJobs.

Every tool runs as the calling user's own Kubernetes service account
(test-ac-<userid>-job) through impersonation, and additionally filters to the
user's own workloads.
"""

from __future__ import annotations

import asyncio
import re
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from starlette.requests import Request
from starlette.responses import JSONResponse

from . import analysis as A
from . import config, gcp, jupyter, spark
from .identity import BearerAuthMiddleware, current_user
from .k8s import K8s, check_name, close_client

S = lambda: config.settings  # noqa: E731

INSTRUCTIONS = """\
Tools for a GKE data platform where users run Spark/Python jobs from JupyterHub
notebooks and as Kubernetes CronJobs. All tools act as the calling user's own
service account and only return that user's workloads.
Typical flow: list_my_workloads / list_my_cronjobs -> diagnose_pod or
diagnose_job -> get_pod_logs / spark_app_summary for detail -> get_workload_code
or read_notebook to inspect the code. namespace_capacity and my_resource_usage
answer "how much CPU/memory is left / am I using".
"""


@asynccontextmanager
async def lifespan(_server):
    yield {}
    await close_client()
    await gcp.close_client()


mcp = MCPServer("gke-ops", instructions=INSTRUCTIONS, version="1.0.0", lifespan=lifespan)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _session(ctx: Context) -> tuple[str, K8s]:
    userid = current_user(ctx)
    return userid, K8s(userid)


def _namespaces(k: K8s, namespace: str) -> list[str]:
    if namespace:
        return [k.check_namespace(namespace)]
    ns = S().all_namespaces()
    if not ns:
        raise ToolError("No namespace given and WATCHED_NAMESPACES is not configured.")
    return ns


def _one_namespace(k: K8s, namespace: str) -> str:
    if namespace:
        return k.check_namespace(namespace)
    ns = S().namespaces
    if len(ns) == 1:
        return ns[0]
    raise ToolError(f"Please specify a namespace. Available: {', '.join(S().all_namespaces())}")


async def _gather_ns(k: K8s, namespaces: list[str], fn) -> dict[str, Any]:
    """Run fn(ns) for several namespaces; a forbidden namespace doesn't fail the rest."""
    results = await asyncio.gather(*(fn(ns) for ns in namespaces), return_exceptions=True)
    out: dict[str, Any] = {}
    for ns, res in zip(namespaces, results, strict=True):
        if isinstance(res, ToolError):
            out[ns] = {"error": str(res)}
        elif isinstance(res, BaseException):
            raise res
        else:
            out[ns] = res
    return out


async def _owned_pod(k: K8s, userid: str, namespace: str, pod: str) -> dict:
    p = await k.pod(namespace, pod)
    if not A.owns_pod(p, userid):
        raise ToolError(f"Pod {pod} in {namespace} does not belong to you, so the assistant won't show it.")
    return p


async def _owned_cronjob(k: K8s, userid: str, namespace: str, name: str) -> dict:
    cj = await k.cronjob(namespace, name)
    if not A.owns_cronjob(cj, userid):
        raise ToolError(f"CronJob {name} in {namespace} does not belong to you.")
    return cj


def _event_brief(e: dict) -> dict[str, Any]:
    return {
        "type": e.get("type"),
        "reason": e.get("reason"),
        "object": f"{(e.get('involvedObject') or {}).get('kind')}/{(e.get('involvedObject') or {}).get('name')}",
        "message": (e.get("message") or "")[:500],
        "count": e.get("count") or (e.get("series") or {}).get("count") or 1,
        "last_seen": e.get("lastTimestamp") or e.get("eventTime") or (e.get("metadata") or {}).get("creationTimestamp"),
    }


def _job_cronjob_name(job: dict) -> str:
    for o in job.get("metadata", {}).get("ownerReferences", []) or []:
        if o.get("kind") == "CronJob":
            return o.get("name", "")
    return (job.get("metadata", {}).get("labels") or {}).get("batch.kubernetes.io/cronjob-name", "")


def _job_brief(job: dict) -> dict[str, Any]:
    st = job.get("status", {}) or {}
    meta = job.get("metadata", {})
    state = A.job_state(job)
    out = {
        "job": meta.get("name"),
        "state": state,
        "created": meta.get("creationTimestamp"),
        "started": st.get("startTime"),
        "finished": st.get("completionTime"),
        "duration": A.human_duration(A.duration_between(st.get("startTime"), st.get("completionTime") or (
            next((c.get("lastTransitionTime") for c in st.get("conditions", []) or [] if c.get("type") == "Failed"), None)))),
        "pods_failed": st.get("failed", 0),
        "pods_succeeded": st.get("succeeded", 0),
    }
    if not out["finished"] and state == "Running":
        out["running_for"] = A.age(st.get("startTime"))
    for c in st.get("conditions", []) or []:
        if c.get("type") == "Failed" and c.get("status") == "True":
            out["failure"] = f"{c.get('reason')}: {c.get('message', '')}"[:300]
    return out


def _truncate(text: str, limit: int = 40000) -> str:
    if len(text) <= limit:
        return text
    return f"... [{len(text) - limit} earlier characters omitted] ...\n" + text[-limit:]


_SECRETY = re.compile(r"(secret|password|passwd|token|key|credential|auth|private)", re.I)


def _redact_env(env: list[dict]) -> list[dict]:
    out = []
    for e in env or []:
        if "valueFrom" in e:
            ref = e["valueFrom"]
            src = next(iter(ref.keys()), "")
            out.append({"name": e["name"], "from": f"{src}:{(ref.get(src) or {}).get('name', '')}/{(ref.get(src) or {}).get('key', '')}"})
        else:
            val = e.get("value", "")
            out.append({"name": e["name"], "value": "***redacted***" if _SECRETY.search(e["name"]) else val[:300]})
    return out


def _main_container(pod: dict, container: str) -> str:
    if container:
        return container
    containers = [c["name"] for c in pod.get("spec", {}).get("containers", [])]
    for preferred in ("spark-kubernetes-driver", "spark-kubernetes-executor", "notebook", "main"):
        if preferred in containers:
            return preferred
    sidecars = ("istio-proxy", "cloud-sql-proxy", "fluent-bit", "gke-gcsfuse-sidecar")
    for c in containers:
        if c not in sidecars:
            return c
    return containers[0] if containers else ""


# ---------------------------------------------------------------------------
# Identity / overview
# ---------------------------------------------------------------------------
@mcp.tool()
async def whoami(ctx: Context) -> dict:
    """Show who the assistant is acting as: user id, the Kubernetes service account per namespace, available namespaces and enabled features."""
    userid, _ = _session(ctx)
    s = S()
    return {
        "userid": userid,
        "acting_as": {ns: s.user_sa_username(userid, ns) for ns in s.all_namespaces()} if s.impersonate else "assistant's own service account (impersonation disabled)",
        "namespaces": s.namespaces,
        "jupyterhub_namespace": s.jupyterhub_namespace or None,
        "features": {
            "gcs_spark_event_logs": bool(s.gcs_allowed_prefixes),
            "gcs_locations": s.gcs_prefixes_for(userid),
            "notebooks": jupyter.enabled(),
            "historical_logs": bool(s.cloud_logging_enabled and s.gcp_project),
            "write_actions": s.enable_write_tools,
        },
    }


@mcp.tool()
async def namespace_capacity(namespace: str, ctx: Context) -> dict:
    """How much CPU, memory, GPU and pod count is used and still LEFT in a namespace (from its ResourceQuota), plus live usage from metrics-server and LimitRange defaults."""
    _, k = _session(ctx)
    ns = _one_namespace(k, namespace)
    quotas, limit_ranges, metrics = await asyncio.gather(k.resource_quotas(ns), k.limit_ranges(ns), k.pod_metrics(ns))

    def fmt(key: str, value: float) -> str:
        if "cpu" in key:
            return A.fmt_cpu(value)
        if "memory" in key or "storage" in key:
            return A.fmt_mem(value)
        return f"{value:g}"

    quota_out = []
    for q in quotas:
        hard = q.get("status", {}).get("hard", {}) or q.get("spec", {}).get("hard", {})
        used = q.get("status", {}).get("used", {}) or {}
        rows = []
        for key, h in sorted(hard.items()):
            hv, uv = A.parse_quantity(h), A.parse_quantity(used.get(key, 0))
            rows.append({"resource": key, "hard": fmt(key, hv), "used": fmt(key, uv), "left": fmt(key, max(hv - uv, 0)), "used_pct": A.pct(uv, hv)})
        quota_out.append({"quota": q["metadata"]["name"], "resources": rows})

    live = None
    if metrics is not None:
        cpu = sum((A.metrics_usage(m) or {}).get("cpu", 0) for m in metrics.values())
        mem = sum((A.metrics_usage(m) or {}).get("mem", 0) for m in metrics.values())
        live = {"pods_reporting": len(metrics), "cpu_in_use": A.fmt_cpu(cpu), "memory_in_use": A.fmt_mem(mem)}

    lr_out = []
    for lr in limit_ranges:
        for item in lr.get("spec", {}).get("limits", []):
            lr_out.append({k2: item.get(k2) for k2 in ("type", "default", "defaultRequest", "max", "min") if item.get(k2)})

    result: dict[str, Any] = {"namespace": ns, "quotas": quota_out, "live_usage": live, "limit_ranges": lr_out}
    if not quotas:
        result["note"] = "No ResourceQuota in this namespace - pods are limited only by node-pool capacity (not visible with namespaced permissions)."
    if metrics is None:
        result["live_usage_note"] = "metrics.k8s.io not readable - grant 'get/list pods' on apiGroup metrics.k8s.io in the namespace Role."
    return result


@mcp.tool()
async def my_resource_usage(ctx: Context, namespace: str = "") -> dict:
    """Your running pods' CPU/memory REQUESTED vs LIMIT vs ACTUAL usage, with totals, your share of the namespace quota, and over/under-provisioning flags."""
    userid, k = _session(ctx)

    async def one(ns: str) -> dict:
        pods, metrics, quotas = await asyncio.gather(k.pods(ns), k.pod_metrics(ns), k.resource_quotas(ns))
        mine = [p for p in pods if A.owns_pod(p, userid) and p.get("status", {}).get("phase") in ("Running", "Pending")]
        rows, tot = [], {"cpu_req": 0.0, "mem_req": 0.0, "cpu_use": 0.0, "mem_use": 0.0, "cpu_lim": 0.0, "mem_lim": 0.0}
        flags = []
        for p in mine:
            name = p["metadata"]["name"]
            req = A.pod_requests(p)
            use = A.metrics_usage((metrics or {}).get(name))
            tot["cpu_req"] += req["cpu_request"]
            tot["mem_req"] += req["mem_request"]
            tot["cpu_lim"] += req["cpu_limit"]
            tot["mem_lim"] += req["mem_limit"]
            row = {"pod": name, "kind": A.workload_kind(p), "phase": p["status"].get("phase"),
                   "cpu": {"request": A.fmt_cpu(req["cpu_request"]), "limit": A.fmt_cpu(req["cpu_limit"]) if req["cpu_limit"] else "none"},
                   "memory": {"request": A.fmt_mem(req["mem_request"]), "limit": A.fmt_mem(req["mem_limit"]) if req["mem_limit"] else "none"}}
            if use:
                tot["cpu_use"] += use["cpu"]
                tot["mem_use"] += use["mem"]
                row["cpu"]["actual"] = A.fmt_cpu(use["cpu"])
                row["memory"]["actual"] = A.fmt_mem(use["mem"])
                row["cpu"]["actual_vs_request_pct"] = A.pct(use["cpu"], req["cpu_request"])
                row["memory"]["actual_vs_request_pct"] = A.pct(use["mem"], req["mem_request"])
                if req["mem_limit"] and use["mem"] > 0.9 * req["mem_limit"]:
                    flags.append(f"{name}: memory at {A.pct(use['mem'], req['mem_limit'])}% of limit - OOMKill risk")
                if req["cpu_request"] >= 1 and use["cpu"] < 0.2 * req["cpu_request"]:
                    flags.append(f"{name}: using {A.fmt_cpu(use['cpu'])} of {A.fmt_cpu(req['cpu_request'])} CPU requested - consider lowering the request")
                if req["mem_request"] >= 4 * 2**30 and use["mem"] < 0.25 * req["mem_request"]:
                    flags.append(f"{name}: using {A.fmt_mem(use['mem'])} of {A.fmt_mem(req['mem_request'])} memory requested")
            rows.append(row)
        share = {}
        for q in quotas:
            hard = q.get("status", {}).get("hard", {})
            for key, mine_val in (("requests.cpu", tot["cpu_req"]), ("requests.memory", tot["mem_req"]), ("limits.cpu", tot["cpu_lim"]), ("limits.memory", tot["mem_lim"])):
                if key in hard:
                    share[key] = f"{A.pct(mine_val, A.parse_quantity(hard[key]))}% of namespace quota"
        return {
            "pods": rows,
            "totals": {
                "cpu": {"requested": A.fmt_cpu(tot["cpu_req"]), "actual": A.fmt_cpu(tot["cpu_use"]) if metrics is not None else "n/a", "limit": A.fmt_cpu(tot["cpu_lim"])},
                "memory": {"requested": A.fmt_mem(tot["mem_req"]), "actual": A.fmt_mem(tot["mem_use"]) if metrics is not None else "n/a", "limit": A.fmt_mem(tot["mem_lim"])},
                "raw": {k2: round(v, 4) for k2, v in tot.items()},
            },
            "share_of_quota": share,
            "flags": flags,
        }

    return await _gather_ns(k, _namespaces(k, namespace), one)


@mcp.tool()
async def list_my_workloads(ctx: Context, namespace: str = "", include_completed: bool = False) -> dict:
    """List your pods (notebook servers, Spark drivers/executors, CronJob/Job runs) with status, restarts, resources and live usage. Unhealthy pods are listed first. Leave namespace empty to search all namespaces."""
    userid, k = _session(ctx)

    async def one(ns: str) -> dict:
        pods, metrics = await asyncio.gather(k.pods(ns), k.pod_metrics(ns))
        mine = [p for p in pods if A.owns_pod(p, userid)]
        if not include_completed:
            mine = [p for p in mine if p.get("status", {}).get("phase") != "Succeeded"]
        summaries = [A.summarize_pod(p, (metrics or {}).get(p["metadata"]["name"])) for p in mine]
        summaries.sort(key=lambda s: (not A.is_unhealthy(s), s["kind"], s["name"]))
        counts: dict[str, int] = {}
        for sm in summaries:
            counts[sm["status"]] = counts.get(sm["status"], 0) + 1
        return {"count": len(summaries), "by_status": counts, "pods": summaries[:150], "truncated": len(summaries) > 150}

    return await _gather_ns(k, _namespaces(k, namespace), one)


@mcp.tool()
async def list_my_cronjobs(ctx: Context, namespace: str = "") -> dict:
    """List your CronJobs with schedule, suspended flag, last schedule/success time, currently active runs and the result of the most recent runs."""
    userid, k = _session(ctx)

    async def one(ns: str) -> list:
        cjs, jobs = await asyncio.gather(k.cronjobs(ns), k.jobs(ns))
        by_cron: dict[str, list[dict]] = {}
        for j in jobs:
            by_cron.setdefault(_job_cronjob_name(j), []).append(j)
        out = []
        for cj in cjs:
            if not A.owns_cronjob(cj, userid):
                continue
            name, spec, st = cj["metadata"]["name"], cj.get("spec", {}), cj.get("status", {}) or {}
            runs = sorted(by_cron.get(name, []), key=lambda j: j["metadata"].get("creationTimestamp", ""), reverse=True)
            recent = [_job_brief(j) for j in runs[:5]]
            last_state = recent[0]["state"] if recent else "never ran (or history cleaned up)"
            out.append({
                "name": name, "schedule": spec.get("schedule"), "timezone": spec.get("timeZone") or "UTC (controller default)",
                "suspended": bool(spec.get("suspend")), "concurrency_policy": spec.get("concurrencyPolicy", "Allow"),
                "last_schedule": st.get("lastScheduleTime"), "last_success": st.get("lastSuccessfulTime"),
                "active_runs": len(st.get("active") or []), "last_run_state": last_state,
                "recent_runs": [{k2: r.get(k2) for k2 in ("job", "state", "started", "duration", "failure") if r.get(k2)} for r in recent],
            })
        out.sort(key=lambda c: (c["last_run_state"] != "Failed", c["name"]))
        return out

    return await _gather_ns(k, _namespaces(k, namespace), one)


@mcp.tool()
async def cronjob_history(namespace: str, cronjob: str, ctx: Context, limit: int = 15) -> dict:
    """Run history of one of your CronJobs: each Job with state, start, duration, failure reason, plus CronJob events (missed schedules, concurrency skips)."""
    userid, k = _session(ctx)
    ns = k.check_namespace(namespace)
    cj = await _owned_cronjob(k, userid, ns, cronjob)
    jobs, events = await asyncio.gather(k.jobs(ns), k.events(ns, cronjob, "CronJob"))
    runs = sorted([j for j in jobs if _job_cronjob_name(j) == cronjob], key=lambda j: j["metadata"].get("creationTimestamp", ""), reverse=True)
    briefs = [_job_brief(j) for j in runs[: max(1, min(limit, 50))]]
    failed = sum(1 for b in briefs if b["state"] == "Failed")
    spec = cj.get("spec", {})
    return {
        "cronjob": cronjob, "schedule": spec.get("schedule"), "suspended": bool(spec.get("suspend")),
        "history_limits": {"successful": spec.get("successfulJobsHistoryLimit", 3), "failed": spec.get("failedJobsHistoryLimit", 1)},
        "runs": briefs, "failure_rate_in_shown_runs": f"{failed}/{len(briefs)}",
        "events": [_event_brief(e) for e in events[:15]],
        "note": "Kubernetes keeps only the last few Jobs (history limits). Older runs: use search_historical_logs or Spark event logs." if len(briefs) <= 3 else "",
    }


# ---------------------------------------------------------------------------
# Logs & events
# ---------------------------------------------------------------------------
@mcp.tool()
async def get_pod_logs(
    namespace: str,
    pod: str,
    ctx: Context,
    container: str = "",
    tail_lines: int = 300,
    previous: bool = False,
    grep: str = "",
    since_minutes: int = 0,
) -> dict:
    """Fetch logs of one of your pods. Use previous=true for the crashed instance of a restarting container. grep is a case-insensitive regex; matching lines are returned with 2 lines of context."""
    userid, k = _session(ctx)
    ns = k.check_namespace(namespace)
    p = await _owned_pod(k, userid, ns, pod)
    cname = _main_container(p, container)
    tail = max(10, min(tail_lines if not grep else S().max_log_lines * 5, S().max_log_lines * 5))
    text = await k.logs(ns, pod, cname, tail_lines=tail, previous=previous, since_seconds=since_minutes * 60)
    if grep:
        try:
            rx = re.compile(grep, re.I)
        except re.error as exc:
            raise ToolError(f"Bad regex {grep!r}: {exc}") from exc
        lines = text.splitlines()
        keep: set[int] = set()
        for i, line in enumerate(lines):
            if rx.search(line):
                keep.update(range(max(0, i - 2), min(len(lines), i + 3)))
        text = "\n".join(lines[i] for i in sorted(keep)) or f"(no lines matching {grep!r} in last {tail} lines)"
    containers = [c["name"] for c in p.get("spec", {}).get("containers", [])]
    return {"pod": pod, "container": cname, "other_containers": [c for c in containers if c != cname], "previous": previous, "logs": _truncate(text)}


@mcp.tool()
async def get_events(namespace: str, ctx: Context, name: str = "", kind: str = "") -> dict:
    """Kubernetes events (scheduling failures, OOM, image pulls, quota errors) for one of your objects, or for all your objects in the namespace when name is empty."""
    userid, k = _session(ctx)
    ns = k.check_namespace(namespace)
    if name:
        check_name(name)
        events = await k.events(ns, name, kind)
        return {"events": [_event_brief(e) for e in events[:50]]}
    pods, jobs, cjs, events = await asyncio.gather(k.pods(ns), k.jobs(ns), k.cronjobs(ns), k.events(ns))
    owned = {p["metadata"]["name"] for p in pods if A.owns_pod(p, userid)}
    owned |= {j["metadata"]["name"] for j in jobs if A.owns_job(j, userid)}
    owned |= {c["metadata"]["name"] for c in cjs if A.owns_cronjob(c, userid)}
    mine = [e for e in events if (e.get("involvedObject") or {}).get("name") in owned]
    warnings = [e for e in mine if e.get("type") == "Warning"]
    return {"warnings": [_event_brief(e) for e in warnings[:40]], "recent_normal": [_event_brief(e) for e in mine if e.get("type") != "Warning"][:15]}


# ---------------------------------------------------------------------------
# Diagnosis
# ---------------------------------------------------------------------------
async def _diagnose_pod(k: K8s, userid: str, ns: str, p: dict, with_executors: bool = True) -> dict:
    name = p["metadata"]["name"]
    events, metrics = await asyncio.gather(k.events(ns, name, "Pod"), k.pod_metrics(ns))
    summary = A.summarize_pod(p, (metrics or {}).get(name))
    findings = A.classify_pod(p, events)
    result: dict[str, Any] = {"pod": summary, "findings": findings, "events": [_event_brief(e) for e in events[:12]]}

    # Logs: current + previous instance if it restarted.
    phase = p.get("status", {}).get("phase")
    started = any("running" in (cs.get("state") or {}) or "terminated" in (cs.get("state") or {}) or cs.get("restartCount")
                  for cs in p.get("status", {}).get("containerStatuses") or [])
    if started:
        cname = _main_container(p, "")
        log_tasks = [k.logs(ns, name, cname, tail_lines=800)]
        restarted = any(cs.get("restartCount") for cs in p.get("status", {}).get("containerStatuses") or [])
        if restarted:
            log_tasks.append(k.logs(ns, name, cname, tail_lines=800, previous=True))
        logs = await asyncio.gather(*log_tasks, return_exceptions=True)
        texts = [t for t in logs if isinstance(t, str)]
        combined = "\n".join(texts)
        result["log_analysis"] = A.extract_log_errors(combined)
        result["log_tail"] = "\n".join(combined.splitlines()[-25:])[-4000:]
        if not result["log_analysis"]["categories"] and phase == "Failed" and not findings:
            result["findings"].append({"cause": "Failed without a recognised error", "detail": "", "fix": "Read the log tail; the program may exit non-zero deliberately."})

    # Spark driver: look at its executors too (they're often the real victims).
    labels = p["metadata"].get("labels", {}) or {}
    if with_executors and labels.get("spark-role") == "driver" and labels.get("spark-app-selector"):
        execs = await k.pods(ns, f"spark-app-selector={labels['spark-app-selector']},spark-role=executor")
        bad = []
        for e in execs:
            st = A.pod_status(e)
            if st["problems"] or e.get("status", {}).get("phase") == "Failed":
                bad.append({"executor": e["metadata"]["name"], "status": st["status"], "problems": st["problems"][:2],
                            "findings": A.classify_pod(e, [])[:2]})
        result["spark"] = {"app_id": labels["spark-app-selector"], "executors_seen": len(execs), "unhealthy_executors": bad[:10],
                           "tip": "For stage/task-level failure details call spark_app_summary with this app id's event log."}
    return result


@mcp.tool()
async def diagnose_pod(namespace: str, pod: str, ctx: Context) -> dict:
    """Explain WHY one of your pods failed, is pending, or keeps restarting: status + events + log error analysis (OOM, image pull, quota, preemption, Python/JVM exceptions, missing files, permissions) with concrete fixes. For Spark drivers it also checks the executors."""
    userid, k = _session(ctx)
    ns = k.check_namespace(namespace)
    p = await _owned_pod(k, userid, ns, pod)
    return await _diagnose_pod(k, userid, ns, p)


@mcp.tool()
async def diagnose_job(namespace: str, name: str, ctx: Context) -> dict:
    """Explain why a Job or CronJob run failed. `name` can be a CronJob (its most recent failed run is analysed, else the latest run) or a Job. Checks job conditions (backoff/deadline), creation errors (quota/LimitRange), CronJob scheduling problems, and diagnoses the failed pods."""
    userid, k = _session(ctx)
    ns = k.check_namespace(namespace)
    check_name(name)
    result: dict[str, Any] = {}
    job = await k.job(ns, name, not_found_ok=True)
    if job is None:
        cj = await _owned_cronjob(k, userid, ns, name)
        jobs, cj_events = await asyncio.gather(k.jobs(ns), k.events(ns, name, "CronJob"))
        runs = sorted([j for j in jobs if _job_cronjob_name(j) == name], key=lambda j: j["metadata"].get("creationTimestamp", ""), reverse=True)
        result["cronjob"] = {
            "name": name, "schedule": cj["spec"].get("schedule"), "suspended": bool(cj["spec"].get("suspend")),
            "last_schedule": (cj.get("status") or {}).get("lastScheduleTime"), "last_success": (cj.get("status") or {}).get("lastSuccessfulTime"),
            "recent_runs": [_job_brief(j) for j in runs[:5]],
            "events": [_event_brief(e) for e in cj_events[:8]],
        }
        if cj["spec"].get("suspend"):
            result.setdefault("findings", []).append({"cause": "CronJob is suspended", "detail": "", "fix": "Unsuspend it to resume runs."})
        for e in cj_events:
            if e.get("reason") in ("MissSchedule", "TooManyMissedTimes", "FailedNeedsStart", "JobAlreadyActive"):
                result.setdefault("findings", []).append({"cause": f"CronJob: {e['reason']}", "detail": e.get("message", "")[:300],
                    "fix": "A previous run is still active with concurrencyPolicy=Forbid, or the controller missed the window; set startingDeadlineSeconds." })
                break
        if not runs:
            result.setdefault("findings", []).append({"cause": "No Job objects found", "detail": "Runs were cleaned up by history limits/TTL or never started.",
                                                      "fix": "Use search_historical_logs for older runs."})
            return result
        job = next((j for j in runs if A.job_state(j) == "Failed"), runs[0])
    elif not A.owns_job(job, userid):
        raise ToolError(f"Job {name} does not belong to you.")

    jname = job["metadata"]["name"]
    job_events, pods = await asyncio.gather(k.events(ns, jname, "Job"), k.pods(ns, f"job-name={jname}"))
    result["job"] = _job_brief(job)
    result.setdefault("findings", []).extend(A.classify_job(job, job_events))
    result["job_events"] = [_event_brief(e) for e in job_events[:8]]

    pods.sort(key=lambda p: p["metadata"].get("creationTimestamp", ""), reverse=True)
    failed = [p for p in pods if p.get("status", {}).get("phase") in ("Failed", "Pending") or A.pod_status(p)["problems"]]
    targets = failed[:2] or pods[:1]
    result["pods"] = [await _diagnose_pod(k, userid, ns, p) for p in targets]
    if not pods:
        result["note"] = "The Job's pods are gone (ttlSecondsAfterFinished / history cleanup). Use search_historical_logs with the job name to read their logs."
    return result


# ---------------------------------------------------------------------------
# Code & configuration
# ---------------------------------------------------------------------------
@mcp.tool()
async def get_workload_code(namespace: str, name: str, ctx: Context, kind: str = "cronjob") -> dict:
    """Show how one of your CronJobs/Jobs/Pods runs: image, command/args (the script being run), env (secrets redacted), resources, Spark config, and the contents of mounted ConfigMaps (scripts, spark-defaults.conf). kind: cronjob | job | pod."""
    userid, k = _session(ctx)
    ns = k.check_namespace(namespace)
    kind = kind.lower()
    if kind == "cronjob":
        obj = await _owned_cronjob(k, userid, ns, name)
        pod_spec = obj["spec"]["jobTemplate"]["spec"]["template"]["spec"]
        extra = {"schedule": obj["spec"].get("schedule"), "job_settings": {k2: obj["spec"]["jobTemplate"]["spec"].get(k2) for k2 in
                 ("backoffLimit", "activeDeadlineSeconds", "ttlSecondsAfterFinished", "parallelism", "completions") if obj["spec"]["jobTemplate"]["spec"].get(k2) is not None}}
    elif kind == "job":
        obj = await k.job(ns, name)
        if not A.owns_job(obj, userid):
            raise ToolError(f"Job {name} does not belong to you.")
        pod_spec, extra = obj["spec"]["template"]["spec"], {}
    elif kind == "pod":
        obj = await _owned_pod(k, userid, ns, name)
        pod_spec, extra = obj["spec"], {}
    else:
        raise ToolError("kind must be cronjob, job or pod")

    containers, all_text = [], []
    for c in (pod_spec.get("initContainers") or []) + (pod_spec.get("containers") or []):
        cmd = spark.container_command_text(c)
        all_text.append(cmd)
        containers.append({"name": c["name"], "image": c.get("image"), "command": cmd[:6000], "working_dir": c.get("workingDir"),
                           "env": _redact_env(c.get("env") or []), "resources": c.get("resources") or {},
                           "mounts": [f"{m['name']} -> {m['mountPath']}" for m in c.get("volumeMounts") or []]})

    configmaps = {}
    for v in pod_spec.get("volumes") or []:
        cm_name = (v.get("configMap") or {}).get("name")
        if cm_name:
            cm = await k.configmap(ns, cm_name)
            if cm is None:
                configmaps[cm_name] = "(not readable - Role lacks get configmaps, or missing)"
            else:
                data = {key: (val if len(val) < 20000 else val[:20000] + "\n...truncated") for key, val in (cm.get("data") or {}).items()}
                configmaps[cm_name] = data
                all_text.extend(data.values())
    for c in pod_spec.get("containers") or []:
        for ef in c.get("envFrom") or []:
            cm_name = (ef.get("configMapRef") or {}).get("name")
            if cm_name and cm_name not in configmaps:
                cm = await k.configmap(ns, cm_name)
                configmaps[cm_name] = {key: ("***redacted***" if _SECRETY.search(key) else val[:500]) for key, val in ((cm or {}).get("data") or {}).items()}

    return {"name": name, "kind": kind, **extra, "service_account": A.pod_spec_sa(pod_spec),
            "node_selector": pod_spec.get("nodeSelector"), "tolerations": pod_spec.get("tolerations"),
            "containers": containers, "configmaps": configmaps,
            "spark_conf_detected": spark.spark_conf_from_text("\n".join(all_text))}


# ---------------------------------------------------------------------------
# Spark event logs (GCS)
# ---------------------------------------------------------------------------
async def _eventlog_dir_for_cronjob(k: K8s, userid: str, ns: str, cronjob: str) -> str:
    cj = await _owned_cronjob(k, userid, ns, cronjob)
    pod_spec = cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    texts = [spark.container_command_text(c) for c in pod_spec.get("containers") or []]
    for c in pod_spec.get("containers") or []:
        texts.extend(f"{e['name']}={e.get('value', '')}" for e in c.get("env") or [] if "SPARK" in e["name"].upper())
    for v in pod_spec.get("volumes") or []:
        cm_name = (v.get("configMap") or {}).get("name")
        if cm_name:
            cm = await k.configmap(ns, cm_name)
            texts.extend(((cm or {}).get("data") or {}).values())
    conf = spark.spark_conf_from_text("\n".join(texts))
    return conf.get("spark.eventLog.dir", "")


@mcp.tool()
async def find_spark_event_logs(
    ctx: Context, namespace: str = "", cronjob: str = "", app_id: str = "", gcs_prefix: str = "", limit: int = 20
) -> dict:
    """Find Spark event logs in GCS, newest first. The directory is taken from gcs_prefix, else from the CronJob's spark.eventLog.dir, else the platform default. Filter by app_id (e.g. spark-3f2a...) - the driver pod label spark-app-selector holds it."""
    userid, k = _session(ctx)
    directory = gcs_prefix
    if not directory and cronjob:
        directory = await _eventlog_dir_for_cronjob(k, userid, k.check_namespace(namespace), cronjob)
    directory = directory or S().default_spark_eventlog_dir
    if not directory:
        raise ToolError("Could not determine spark.eventLog.dir; pass gcs_prefix (gs://bucket/path/).")
    directory = directory.rstrip("/") + "/"
    gcp.check_allowed(directory, userid)
    listing = await gcp.list_objects(directory + (app_id if app_id else ""), delimiter="/")
    entries = [{"uri": o["uri"], "updated": o["updated"], "size": A.fmt_mem(o["size"]), "in_progress": o["uri"].endswith(".inprogress")}
               for o in listing["objects"]]
    entries.sort(key=lambda e: e["updated"] or "", reverse=True)
    rolling = [{"uri": p, "rolling_log_dir": True} for p in listing["prefixes"] if "eventlog_v2_" in p]
    return {"directory": directory, "logs": (rolling + entries)[: max(1, min(limit, 100))],
            "tip": "Pass a uri to spark_app_summary. Rolling logs (eventlog_v2_*) are directories - pass the directory."}


@mcp.tool()
async def spark_app_summary(event_log_uri: str, ctx: Context) -> dict:
    """Analyse a Spark application's event log from GCS: final status, failed jobs/stages with root-cause exceptions, task failure types, executor losses (OOM/preemption), slowest stages, skew, GC, spill and shuffle - plus tuning hints. Accepts a single log file or a rolling eventlog_v2_* directory."""
    userid, _ = _session(ctx)
    gcp.check_allowed(event_log_uri, userid)
    s = S()
    base = event_log_uri.rstrip("/")
    files = [event_log_uri]
    if base.rsplit("/", 1)[-1].startswith("eventlog_v2_") or event_log_uri.endswith("/"):
        listing = await gcp.list_objects(base + "/")
        evs = [o["uri"] for o in listing["objects"] if o["uri"].rsplit("/", 1)[-1].startswith("events_")]

        def idx(u: str) -> int:
            m = re.match(r"events_(\d+)_", u.rsplit("/", 1)[-1])
            return int(m.group(1)) if m else 0

        files = sorted(evs, key=idx)
        if not files:
            raise ToolError(f"No events_* files in {event_log_uri}")

    async def lines():
        budget = s.spark_eventlog_max_bytes
        for f in files:
            async for line in gcp.stream_lines(f, budget):
                yield line

    started = time.monotonic()
    summary = await spark.summarize_async(lines())
    summary["parse"]["files"] = len(files)
    summary["parse"]["seconds"] = round(time.monotonic() - started, 1)
    return summary


@mcp.tool()
async def read_gcs_file(gcs_uri: str, ctx: Context, max_bytes: int = 100000) -> dict:
    """Read a text file from GCS (a job's script, SQL, config or a log) within your allowed GCS locations."""
    userid, _ = _session(ctx)
    gcp.check_allowed(gcs_uri, userid)
    text, truncated = await gcp.read_text(gcs_uri, min(max_bytes, S().gcs_max_read_bytes))
    return {"uri": gcs_uri, "truncated": truncated, "content": text}


@mcp.tool()
async def list_gcs(gcs_prefix: str, ctx: Context) -> dict:
    """List files and sub-folders under a gs:// prefix within your allowed GCS locations."""
    userid, _ = _session(ctx)
    gcp.check_allowed(gcs_prefix, userid)
    listing = await gcp.list_objects(gcs_prefix, delimiter="/", max_results=500)
    return {"folders": listing["prefixes"][:200],
            "files": [{"uri": o["uri"], "size": A.fmt_mem(o["size"]), "updated": o["updated"]} for o in listing["objects"][:300]]}


# ---------------------------------------------------------------------------
# Historical logs (Cloud Logging) - for pods that no longer exist
# ---------------------------------------------------------------------------
if S().cloud_logging_enabled and S().gcp_project:

    @mcp.tool()
    async def search_historical_logs(
        namespace: str, name_prefix: str, ctx: Context, hours: int = 24, text: str = "", min_severity: str = "DEFAULT", limit: int = 200
    ) -> dict:
        """Search Cloud Logging for logs of your pods that were already deleted (old CronJob runs, finished Spark executors). name_prefix must be one of your CronJob names, Job names or pod names. min_severity: DEFAULT|INFO|WARNING|ERROR."""
        userid, k = _session(ctx)
        ns = k.check_namespace(namespace)
        check_name(name_prefix, "name_prefix")
        cjs, pods = await asyncio.gather(k.cronjobs(ns), k.pods(ns))
        owned = [c["metadata"]["name"] for c in cjs if A.owns_cronjob(c, userid)] + [p["metadata"]["name"] for p in pods if A.owns_pod(p, userid)]
        if S().jupyterhub_namespace:
            owned.append(f"jupyter-{S().jupyterhub_username_template.format(userid=userid)}")
        if not any(name_prefix.startswith(o) for o in owned):
            raise ToolError("name_prefix must start with one of your CronJob or pod names.")
        sev = min_severity.upper() if min_severity.upper() in ("DEFAULT", "INFO", "WARNING", "ERROR") else "DEFAULT"
        since = (datetime.now(UTC) - timedelta(hours=max(1, min(hours, 24 * 14)))).strftime("%Y-%m-%dT%H:%M:%SZ")
        parts = [
            'resource.type="k8s_container"',
            f'resource.labels.namespace_name="{ns}"',
            f'resource.labels.pod_name=~"^{re.escape(name_prefix)}"',
            f'timestamp>="{since}"',
        ]
        if S().gke_cluster_name:
            parts.append(f'resource.labels.cluster_name="{S().gke_cluster_name}"')
        if sev != "DEFAULT":
            parts.append(f"severity>={sev}")
        if text:
            parts.append('"' + text.replace('"', '\\"')[:200] + '"')
        entries = await gcp.search_logs(" AND ".join(parts), limit=max(10, min(limit, 1000)))
        lines = []
        for e in reversed(entries):
            payload = e.get("textPayload") or (e.get("jsonPayload") or {}).get("message") or str(e.get("jsonPayload", ""))[:500]
            lines.append(f"{e.get('timestamp', '')[:19]} {e.get('resource', {}).get('labels', {}).get('pod_name', '')} {e.get('severity', '')}: {payload}".rstrip())
        joined = "\n".join(lines)
        return {"filter_used": " AND ".join(parts), "entries": len(entries), "log_analysis": A.extract_log_errors(joined), "logs": _truncate(joined, 30000)}


# ---------------------------------------------------------------------------
# Notebooks (JupyterHub)
# ---------------------------------------------------------------------------
if jupyter.enabled():

    @mcp.tool()
    async def list_my_notebooks(ctx: Context, path: str = "") -> dict:
        """List files in your JupyterHub home directory (newest first). path is relative to your home."""
        userid, _ = _session(ctx)
        return await jupyter.list_dir(userid, path)

    @mcp.tool()
    async def read_notebook(path: str, ctx: Context, include_outputs: bool = True) -> dict:
        """Read one of your notebooks (.ipynb) or scripts from JupyterHub: cell sources plus any error outputs/tracebacks, so the assistant can review your code."""
        userid, _ = _session(ctx)
        return await jupyter.read_file(userid, path, include_outputs)


# ---------------------------------------------------------------------------
# Actions (off unless ENABLE_WRITE_TOOLS=true). Always run with the user's RBAC.
# ---------------------------------------------------------------------------
def _need_confirm(confirm: bool, what: str) -> None:
    if not confirm:
        raise ToolError(f"Not done. {what} changes the cluster - ask the user to confirm, then call again with confirm=true.")


if S().enable_write_tools:

    @mcp.tool()
    async def trigger_cronjob_now(namespace: str, cronjob: str, ctx: Context, confirm: bool = False) -> dict:
        """Start a one-off run of one of your CronJobs right now (like `kubectl create job --from=cronjob/...`). Requires confirm=true after the user agrees."""
        userid, k = _session(ctx)
        ns = k.check_namespace(namespace)
        cj = await _owned_cronjob(k, userid, ns, cronjob)
        _need_confirm(confirm, f"Triggering {cronjob}")
        suffix = datetime.now(UTC).strftime("%m%d%H%M%S")
        job_name = f"{cronjob[: 63 - len(suffix) - 8]}-manual-{suffix}"
        tmpl = cj["spec"]["jobTemplate"]
        body = {
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {
                "name": job_name, "namespace": ns,
                "labels": {**(tmpl.get("metadata", {}).get("labels") or {}), "batch.kubernetes.io/cronjob-name": cronjob},
                "annotations": {"cronjob.kubernetes.io/instantiate": "manual", "gke-ops/triggered-by": userid},
                "ownerReferences": [{"apiVersion": "batch/v1", "kind": "CronJob", "name": cronjob, "uid": cj["metadata"]["uid"], "controller": False}],
            },
            "spec": tmpl["spec"],
        }
        created = await k.request("POST", f"/apis/batch/v1/namespaces/{ns}/jobs", ns, body=body)
        return {"created_job": created["metadata"]["name"], "namespace": ns}

    @mcp.tool()
    async def set_cronjob_suspended(namespace: str, cronjob: str, suspend: bool, ctx: Context, confirm: bool = False) -> dict:
        """Suspend (suspend=true) or resume (suspend=false) one of your CronJobs. Requires confirm=true after the user agrees."""
        userid, k = _session(ctx)
        ns = k.check_namespace(namespace)
        await _owned_cronjob(k, userid, ns, cronjob)
        _need_confirm(confirm, f"{'Suspending' if suspend else 'Resuming'} {cronjob}")
        await k.request("PATCH", f"/apis/batch/v1/namespaces/{ns}/cronjobs/{cronjob}", ns,
                        body={"spec": {"suspend": suspend}}, content_type="application/merge-patch+json")
        return {"cronjob": cronjob, "suspended": suspend}

    @mcp.tool()
    async def delete_pod(namespace: str, pod: str, ctx: Context, confirm: bool = False) -> dict:
        """Delete one of your pods (e.g. a stuck executor or a hung job pod; its controller may recreate it). Requires confirm=true after the user agrees."""
        userid, k = _session(ctx)
        ns = k.check_namespace(namespace)
        await _owned_pod(k, userid, ns, pod)
        _need_confirm(confirm, f"Deleting pod {pod}")
        await k.request("DELETE", f"/api/v1/namespaces/{ns}/pods/{pod}", ns)
        return {"deleted": pod}


# ---------------------------------------------------------------------------
# Prompts
# ---------------------------------------------------------------------------
@mcp.prompt()
def triage_my_failures() -> str:
    """Find everything of mine that is failing and explain why."""
    return (
        "List my workloads and cronjobs across all namespaces. For every failed or unhealthy pod and every CronJob whose last run "
        "failed, run the matching diagnose tool, then give me a short table: what failed, root cause, and the exact fix."
    )


@mcp.prompt()
def right_size_my_jobs(namespace: str) -> str:
    """Suggest better CPU/memory requests for my jobs."""
    return (
        f"Using my_resource_usage and namespace_capacity for namespace {namespace}, compare what my pods request with what they use, "
        "and propose new requests/limits (and Spark executor settings if relevant) as YAML/spark conf snippets."
    )


# ---------------------------------------------------------------------------
# HTTP app
# ---------------------------------------------------------------------------
@mcp.custom_route("/healthz", methods=["GET"])
async def healthz(_: Request) -> JSONResponse:
    return JSONResponse({"ok": True})


def create_app():
    app = mcp.streamable_http_app(stateless_http=True, json_response=True, host="0.0.0.0")
    if not S().auth_secret and not S().allow_debug_user:
        raise RuntimeError("MCP_AUTH_SECRET must be set (or MCP_ALLOW_DEBUG_USER=true for local dev).")
    return BearerAuthMiddleware(app)


def main() -> None:
    import os

    import uvicorn

    uvicorn.run(create_app(), host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), log_level=os.environ.get("LOG_LEVEL", "info").lower(),
                proxy_headers=False)


if __name__ == "__main__":
    main()
