"""Pure functions: quantities, ownership, pod summaries and failure diagnosis.

Nothing here talks to the network, so it is easy to unit-test.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

from . import config

# ---------------------------------------------------------------------------
# Quantities
# ---------------------------------------------------------------------------
_BIN = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40, "Pi": 2**50, "Ei": 2**60}
_DEC = {"n": 1e-9, "u": 1e-6, "m": 1e-3, "": 1, "k": 1e3, "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15, "E": 1e18}
_QTY = re.compile(r"^([+-]?[0-9.]+(?:[eE][+-]?[0-9]+)?)([a-zA-Z]*)$")


def parse_quantity(value: Any) -> float:
    """Kubernetes quantity -> float (cores for CPU, bytes for memory)."""
    if value is None or value == "":
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    m = _QTY.match(str(value).strip())
    if not m:
        return 0.0
    number, suffix = float(m.group(1)), m.group(2)
    if suffix in _BIN:
        return number * _BIN[suffix]
    return number * _DEC.get(suffix, 1)


def fmt_cpu(cores: float) -> str:
    if cores < 1:
        return f"{cores * 1000:.0f}m"
    return f"{cores:.2f}".rstrip("0").rstrip(".")


def fmt_mem(num_bytes: float) -> str:
    for unit, size in (("Ti", 2**40), ("Gi", 2**30), ("Mi", 2**20), ("Ki", 2**10)):
        if abs(num_bytes) >= size:
            return f"{num_bytes / size:.1f}{unit}"
    return f"{num_bytes:.0f}B"


def pct(part: float, whole: float) -> float | None:
    return round(100.0 * part / whole, 1) if whole else None


# ---------------------------------------------------------------------------
# Time helpers
# ---------------------------------------------------------------------------
def parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def age(value: str | None, now: datetime | None = None) -> str:
    ts = parse_ts(value)
    if not ts:
        return ""
    secs = int(((now or datetime.now(UTC)) - ts).total_seconds())
    return human_duration(secs)


def human_duration(secs: float | None) -> str:
    if secs is None:
        return ""
    secs = int(secs)
    if secs < 0:
        return "0s"
    if secs < 120:
        return f"{secs}s"
    if secs < 7200:
        return f"{secs // 60}m"
    if secs < 172800:
        return f"{secs // 3600}h{(secs % 3600) // 60}m"
    return f"{secs // 86400}d{(secs % 86400) // 3600}h"


def duration_between(start: str | None, end: str | None) -> float | None:
    a, b = parse_ts(start), parse_ts(end)
    if a and b:
        return (b - a).total_seconds()
    return None


# ---------------------------------------------------------------------------
# Ownership
# ---------------------------------------------------------------------------
def _labels_match(labels: dict[str, str], userid: str) -> bool:
    s = config.settings
    for key in s.owner_label_keys:
        val = (labels or {}).get(key, "")
        if val and val.lower() == userid.lower():
            return True
    return False


def pod_spec_sa(pod_spec: dict) -> str:
    return pod_spec.get("serviceAccountName") or pod_spec.get("serviceAccount") or ""


def owns_pod(pod: dict, userid: str) -> bool:
    s = config.settings
    mode = s.ownership_mode
    if mode == "none":
        return True
    by_sa = pod_spec_sa(pod.get("spec", {})) == s.user_sa_name(userid)
    by_label = _labels_match(pod.get("metadata", {}).get("labels", {}), userid)
    # JupyterHub names notebook pods jupyter-<escaped username>
    name = pod.get("metadata", {}).get("name", "")
    by_hub = bool(s.jupyterhub_namespace) and name == f"jupyter-{s.jupyterhub_username_template.format(userid=userid)}"
    if mode == "serviceaccount":
        return by_sa or by_hub
    if mode == "labels":
        return by_label or by_hub
    return by_sa or by_label or by_hub


def owns_cronjob(cj: dict, userid: str) -> bool:
    s = config.settings
    if s.ownership_mode == "none":
        return True
    tmpl = cj.get("spec", {}).get("jobTemplate", {}).get("spec", {}).get("template", {})
    fake_pod = {
        "metadata": {
            "name": cj.get("metadata", {}).get("name", ""),
            "labels": {**(tmpl.get("metadata", {}).get("labels") or {}), **(cj.get("metadata", {}).get("labels") or {})},
        },
        "spec": tmpl.get("spec", {}),
    }
    return owns_pod(fake_pod, userid)


def owns_job(job: dict, userid: str) -> bool:
    s = config.settings
    if s.ownership_mode == "none":
        return True
    tmpl = job.get("spec", {}).get("template", {})
    fake_pod = {
        "metadata": {
            "name": job.get("metadata", {}).get("name", ""),
            "labels": {**(tmpl.get("metadata", {}).get("labels") or {}), **(job.get("metadata", {}).get("labels") or {})},
        },
        "spec": tmpl.get("spec", {}),
    }
    return owns_pod(fake_pod, userid)


# ---------------------------------------------------------------------------
# Pod summaries
# ---------------------------------------------------------------------------
def workload_kind(pod: dict) -> str:
    labels = pod.get("metadata", {}).get("labels", {}) or {}
    name = pod.get("metadata", {}).get("name", "")
    owners = {o.get("kind") for o in pod.get("metadata", {}).get("ownerReferences", []) or []}
    if labels.get("component") == "singleuser-server" or name.startswith("jupyter-"):
        return "notebook"
    if labels.get("spark-role") == "driver":
        return "spark-driver"
    if labels.get("spark-role") == "executor":
        return "spark-executor"
    if "Job" in owners:
        return "cronjob-run" if labels.get("batch.kubernetes.io/cronjob-name") or _cron_from_job(pod) else "job"
    return "pod"


def _cron_from_job(pod: dict) -> str:
    """Best-effort: job-name is <cronjob>-<epoch minutes>."""
    job = (pod.get("metadata", {}).get("labels", {}) or {}).get("job-name", "")
    m = re.match(r"^(.*)-\d{8,}$", job)
    return m.group(1) if m else ""


def pod_owner_info(pod: dict) -> dict[str, str]:
    labels = pod.get("metadata", {}).get("labels", {}) or {}
    info = {}
    if labels.get("job-name"):
        info["job"] = labels["job-name"]
    cron = labels.get("batch.kubernetes.io/cronjob-name") or _cron_from_job(pod)
    if cron:
        info["cronjob"] = cron
    if labels.get("spark-app-selector"):
        info["spark_app_id"] = labels["spark-app-selector"]
    if labels.get("spark-app-name"):
        info["spark_app_name"] = labels["spark-app-name"]
    return info


def pod_requests(pod: dict) -> dict[str, float]:
    totals = {"cpu_request": 0.0, "mem_request": 0.0, "cpu_limit": 0.0, "mem_limit": 0.0}
    for c in pod.get("spec", {}).get("containers", []) or []:
        res = c.get("resources", {}) or {}
        req, lim = res.get("requests", {}) or {}, res.get("limits", {}) or {}
        totals["cpu_request"] += parse_quantity(req.get("cpu"))
        totals["mem_request"] += parse_quantity(req.get("memory"))
        totals["cpu_limit"] += parse_quantity(lim.get("cpu"))
        totals["mem_limit"] += parse_quantity(lim.get("memory"))
    return totals


def metrics_usage(metric: dict | None) -> dict[str, float] | None:
    if not metric:
        return None
    cpu = mem = 0.0
    for c in metric.get("containers", []) or []:
        cpu += parse_quantity(c.get("usage", {}).get("cpu"))
        mem += parse_quantity(c.get("usage", {}).get("memory"))
    return {"cpu": cpu, "mem": mem}


def container_problem(cs: dict) -> tuple[str, str, int | None]:
    """(reason, message, exit_code) of the most relevant container state."""
    state = cs.get("state", {}) or {}
    last = cs.get("lastState", {}) or {}
    if "waiting" in state:
        w = state["waiting"]
        reason = w.get("reason", "Waiting")
        # CrashLoopBackOff hides the real cause in lastState
        if reason == "CrashLoopBackOff" and "terminated" in last:
            t = last["terminated"]
            return (f"CrashLoopBackOff (last exit: {t.get('reason')})", t.get("message", "") or w.get("message", ""), t.get("exitCode"))
        return reason, w.get("message", ""), None
    if "terminated" in state:
        t = state["terminated"]
        return t.get("reason", "Terminated"), t.get("message", "") or "", t.get("exitCode")
    if "terminated" in last and cs.get("restartCount", 0):
        t = last["terminated"]
        return f"Restarted (last: {t.get('reason')})", t.get("message", "") or "", t.get("exitCode")
    return "", "", None


def pod_status(pod: dict) -> dict[str, Any]:
    st = pod.get("status", {}) or {}
    phase = st.get("phase", "Unknown")
    reason = st.get("reason", "")
    restarts = 0
    problems = []
    for cs in (st.get("initContainerStatuses") or []) + (st.get("containerStatuses") or []):
        restarts += cs.get("restartCount", 0)
        r, msg, code = container_problem(cs)
        if r and r not in ("Completed",) and not (r == "Terminated" and code == 0):
            problems.append({"container": cs.get("name"), "reason": r, "exit_code": code, "message": (msg or "")[:300]})
    display = reason or phase
    if problems and phase not in ("Succeeded",):
        display = problems[0]["reason"]
    if pod.get("metadata", {}).get("deletionTimestamp"):
        display = "Terminating"
    return {"phase": phase, "status": display, "restarts": restarts, "problems": problems, "pod_reason": reason, "pod_message": st.get("message", "")}


def summarize_pod(pod: dict, metric: dict | None = None) -> dict[str, Any]:
    meta, spec = pod.get("metadata", {}), pod.get("spec", {})
    status = pod_status(pod)
    req = pod_requests(pod)
    out: dict[str, Any] = {
        "name": meta.get("name"),
        "namespace": meta.get("namespace"),
        "kind": workload_kind(pod),
        "status": status["status"],
        "phase": status["phase"],
        "restarts": status["restarts"],
        "age": age(meta.get("creationTimestamp")),
        "node": spec.get("nodeName", ""),
        "service_account": pod_spec_sa(spec),
        "requests": {"cpu": fmt_cpu(req["cpu_request"]), "memory": fmt_mem(req["mem_request"])},
        "limits": {"cpu": fmt_cpu(req["cpu_limit"]) if req["cpu_limit"] else "none", "memory": fmt_mem(req["mem_limit"]) if req["mem_limit"] else "none"},
        **pod_owner_info(pod),
    }
    usage = metrics_usage(metric)
    if usage:
        out["usage"] = {"cpu": fmt_cpu(usage["cpu"]), "memory": fmt_mem(usage["mem"])}
    if status["problems"]:
        out["problems"] = status["problems"]
    return out


def is_unhealthy(summary: dict) -> bool:
    return summary["phase"] in ("Failed", "Unknown") or bool(summary.get("problems")) or (
        summary["phase"] == "Pending" and summary["status"] != "ContainerCreating"
    )


# ---------------------------------------------------------------------------
# Failure diagnosis
# ---------------------------------------------------------------------------
EXIT_CODES = {
    0: "success",
    1: "application error (uncaught exception / sys.exit(1))",
    2: "misuse of shell builtin or bad CLI arguments",
    126: "command found but not executable (permissions)",
    127: "command not found (wrong entrypoint/PATH)",
    128: "invalid exit argument",
    130: "terminated by Ctrl-C (SIGINT)",
    134: "abort (SIGABRT) - often native crash or JVM abort",
    137: "killed with SIGKILL - usually out of memory (OOM) or eviction/preemption",
    139: "segmentation fault (SIGSEGV)",
    143: "terminated with SIGTERM - pod deleted, preempted, or activeDeadlineSeconds hit",
}

# (regex, category, explanation, fix)
LOG_PATTERNS: list[tuple[str, str, str, str]] = [
    (r"java\.lang\.OutOfMemoryError: (Java heap space|GC overhead limit exceeded)", "jvm-heap-oom",
     "The JVM ran out of heap memory.",
     "Increase spark.driver.memory / spark.executor.memory, reduce partition size (more partitions), avoid collect()/toPandas() on large data, or broadcast less."),
    (r"java\.lang\.OutOfMemoryError: (Direct buffer memory|unable to create new native thread|Metaspace)", "jvm-offheap-oom",
     "The JVM ran out of off-heap/native memory.",
     "Increase spark.executor.memoryOverhead (or spark.kubernetes.memoryOverheadFactor) and the container memory limit."),
    (r"Container killed by .*exceeding memory limits|exceeds? memory limit|OOMKilled|possible container OOM", "container-oom",
     "The container exceeded its Kubernetes memory limit.",
     "Raise the memory limit, or for Spark raise spark.executor.memoryOverhead; PySpark UDFs/pandas need overhead memory."),
    (r"(?<![A-Za-z])MemoryError", "python-oom", "Python ran out of memory.", "Process data in chunks or move work to Spark; raise the memory request/limit."),
    (r"ExecutorLostFailure|Executor .* lost|executor .* exited", "spark-executor-lost",
     "Spark lost executors (often OOM-killed or node preempted).",
     "Check executor pod events for OOMKilled/preemption; add memoryOverhead; avoid spot nodes for long stages or enable spark.decommission."),
    (r"FetchFailedException|MetadataFetchFailedException|Missing an output location for shuffle", "spark-shuffle-fetch",
     "Shuffle data could not be fetched - the executor holding it died.",
     "Usually a consequence of executor loss: fix the OOM/preemption; consider spark.shuffle.service or more partitions."),
    (r"AnalysisException|UNRESOLVED_COLUMN|TABLE_OR_VIEW_NOT_FOUND|cannot resolve", "spark-analysis",
     "Spark SQL analysis error: missing column/table or schema mismatch.",
     "Check column/table names and input schema; the exact name is in the message."),
    (r"Py4JJavaError", "py4j", "A JVM exception surfaced in PySpark.", "Look at the 'Caused by:' lines for the real error."),
    (r"ModuleNotFoundError|ImportError|No module named", "python-import",
     "A Python package is missing in the image.", "Add the package to the job image (or spark.archives / --py-files for executors)."),
    (r"FileNotFoundException|No such file or directory|NoSuchKey|Path does not exist|PATH_NOT_FOUND", "missing-input",
     "An input file/path does not exist.", "Verify the input path and the date partition the job is reading."),
    (r"403 Forbidden|AccessDenied|Permission denied|PERMISSION_DENIED|does not have storage\.objects", "permission",
     "Permission denied on a resource (GCS/BigQuery/filesystem).",
     "Grant the job's Google service account (Workload Identity) the needed role, or fix file permissions."),
    (r"No space left on device|DiskPressure|ephemeral-storage", "disk-full",
     "Local disk/ephemeral storage is full.", "Request more ephemeral-storage, use a PVC/local SSD for spark.local.dir, or reduce shuffle spill."),
    (r"Connection refused|UnknownHostException|Name or service not known|timed out|DEADLINE_EXCEEDED", "network",
     "A network call failed or timed out.", "Check the endpoint/host and NetworkPolicy; add retries."),
    (r"Traceback \(most recent call last\)", "python-exception", "Python raised an exception.", "See the traceback excerpt below."),
    (r"Exception in thread \"main\"|Caused by: ", "jvm-exception", "The JVM raised an exception.", "See the exception excerpt below."),
]


def extract_log_errors(text: str, max_snippets: int = 6, context: int = 3) -> dict[str, Any]:
    """Find error signatures and return short excerpts around them."""
    lines = text.splitlines()
    findings: dict[str, dict[str, str]] = {}
    snippets: list[str] = []
    used: set[int] = set()
    compiled = [(re.compile(p), cat, why, fix) for p, cat, why, fix in LOG_PATTERNS]

    for i, line in enumerate(lines):
        snipped = False
        for rx, cat, why, fix in compiled:
            if rx.search(line):
                # one line can carry several signatures (AnalysisException + PATH_NOT_FOUND)
                findings.setdefault(cat, {"category": cat, "explanation": why, "fix": fix, "first_line": line.strip()[:400]})
                if not snipped and len(snippets) < max_snippets and i not in used:
                    snipped = True
                    if cat == "python-exception":
                        end = i + 1
                        while end < len(lines) and end - i < 40 and (lines[end].startswith((" ", "\t")) or not lines[end].strip()):
                            end += 1
                        block = lines[i : min(end + 1, len(lines))]
                    else:
                        block = lines[max(0, i - context) : i + context + 1]
                    used.update(range(i - context, i + len(block)))
                    snippets.append("\n".join(block)[:3000])

    # Last generic ERROR lines are useful when no known signature matched.
    error_lines = [ln.strip()[:400] for ln in lines if re.search(r"\b(ERROR|FATAL|CRITICAL|Exception|Error:)\b", ln)]
    return {
        "categories": list(findings.values()),
        "excerpts": snippets,
        "last_error_lines": error_lines[-8:],
        "lines_scanned": len(lines),
    }


SCHEDULING_HINTS = [
    (r"Insufficient cpu", "Not enough free CPU on any node for this pod's request.", "Lower the CPU request or wait for capacity; the cluster autoscaler may be at its max."),
    (r"Insufficient memory", "Not enough free memory on any node for this pod's request.", "Lower the memory request or wait for capacity."),
    (r"Insufficient nvidia.com/gpu", "No free GPU.", "Wait for a GPU node or reduce GPU count."),
    (r"exceeded quota", "The namespace ResourceQuota is exhausted.", "Free capacity (finish/delete other pods) or lower requests; check namespace_capacity."),
    (r"didn't match Pod's node affinity|node\(s\) didn't match node selector", "nodeSelector/affinity matches no node.", "Fix nodeSelector/affinity labels."),
    (r"untolerated taint|had taint", "Nodes have taints this pod doesn't tolerate.", "Add the needed toleration (e.g. for spot/GPU node pools)."),
    (r"unbound immediate PersistentVolumeClaims|persistentvolumeclaim .* not found", "A PVC isn't bound.", "Check the PVC and StorageClass."),
    (r"pod didn't trigger scale-up", "GKE autoscaler can't add a node that fits.", "Requests may exceed the largest node-pool machine, or the pool hit max size."),
    (r"max node group size reached", "Node pool at its maximum size.", "Ask platform team to raise the node-pool max, or retry later."),
]


def classify_pod(pod: dict, events: list[dict]) -> list[dict[str, str]]:
    """Return ordered root-cause findings for a pod from status + events."""
    findings: list[dict[str, str]] = []
    st = pod.get("status", {}) or {}
    phase = st.get("phase")

    if st.get("reason") == "Evicted":
        findings.append({"cause": "Evicted", "detail": st.get("message", ""),
                         "fix": "Node was under memory/disk pressure. Set requests close to real usage (requests=limits for memory) and request ephemeral-storage if you write local files."})
    if st.get("reason") in ("Shutdown", "Terminated", "NodeShutdown") or re.search(r"preempt|shutdown", st.get("message", ""), re.I):
        findings.append({"cause": "Node preempted / shut down", "detail": st.get("message", ""),
                         "fix": "The pod ran on a spot/preemptible node that was reclaimed. Retry (backoffLimit), checkpoint long jobs, or use a non-spot node pool for critical runs."})
    for cond in st.get("conditions", []) or []:
        if cond.get("type") == "DisruptionTarget" and cond.get("status") == "True":
            findings.append({"cause": f"Disrupted ({cond.get('reason')})", "detail": cond.get("message", ""),
                             "fix": "Pod was disrupted by preemption/eviction/node drain. Retries or a non-spot pool help."})

    for cs in (st.get("initContainerStatuses") or []) + (st.get("containerStatuses") or []):
        reason, msg, code = container_problem(cs)
        if not reason:
            continue
        name = cs.get("name")
        if "OOMKilled" in reason or (code == 137 and "OOM" in reason):
            findings.append({"cause": f"OOMKilled (container {name})", "detail": "Container memory exceeded its limit.",
                             "fix": "Increase the memory limit (and request). For Spark executors raise spark.executor.memoryOverhead; for drivers spark.driver.memory."})
        elif reason.startswith(("ImagePullBackOff", "ErrImagePull", "InvalidImageName")):
            findings.append({"cause": f"Image pull failed ({name})", "detail": msg,
                             "fix": "Check the image name/tag exists in Artifact Registry and the node SA can pull it."})
        elif reason.startswith("CreateContainerConfigError"):
            findings.append({"cause": f"Container config error ({name})", "detail": msg,
                             "fix": "A referenced ConfigMap/Secret or key is missing."})
        elif reason.startswith("CrashLoopBackOff") or (code not in (None, 0)):
            meaning = EXIT_CODES.get(code or -1, "non-zero exit")
            findings.append({"cause": f"{reason} - exit code {code} ({meaning})", "detail": msg,
                             "fix": "See log analysis below for the application error." if code != 137 else
                             "Exit 137 without OOMKilled usually means the node killed it (preemption/eviction) or a liveness probe failed."})
        elif reason == "ContainerCreating" or reason == "PodInitializing":
            pass
        elif reason not in ("Completed",):
            findings.append({"cause": f"{reason} ({name})", "detail": msg, "fix": ""})

    if phase == "Pending":
        sched = [e for e in events if e.get("reason") in ("FailedScheduling", "NotTriggerScaleUp", "FailedMount", "FailedAttachVolume")]
        for e in sched[:3]:
            text = e.get("message", "")
            matched = False
            for rx, why, fix in SCHEDULING_HINTS:
                if re.search(rx, text):
                    findings.append({"cause": f"Pending: {why}", "detail": text[:500], "fix": fix})
                    matched = True
                    break
            if not matched:
                findings.append({"cause": f"Pending: {e.get('reason')}", "detail": text[:500], "fix": ""})
        if not sched and not findings:
            findings.append({"cause": "Pending", "detail": st.get("message", "") or "Waiting to be scheduled or pulling image.", "fix": "Check events."})

    for e in events:
        if e.get("reason") == "Unhealthy" and "Liveness" in e.get("message", ""):
            findings.append({"cause": "Liveness probe failing", "detail": e.get("message", "")[:300], "fix": "The probe restarts the container; relax its timeout/threshold or fix the health endpoint."})
            break

    # de-duplicate by cause
    seen, unique = set(), []
    for f in findings:
        if f["cause"] not in seen:
            seen.add(f["cause"])
            unique.append(f)
    return unique


def classify_job(job: dict, events: list[dict]) -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    st = job.get("status", {}) or {}
    for cond in st.get("conditions", []) or []:
        if cond.get("type") == "Failed" and cond.get("status") == "True":
            reason = cond.get("reason", "")
            fix = {
                "BackoffLimitExceeded": "Every retry failed; the pod-level cause below is the real problem.",
                "DeadlineExceeded": "Job ran longer than activeDeadlineSeconds. Make it faster or raise the deadline.",
                "PodFailurePolicy": "A podFailurePolicy rule failed the job.",
            }.get(reason, "")
            findings.append({"cause": f"Job failed: {reason}", "detail": cond.get("message", ""), "fix": fix})
    for e in events:
        if e.get("reason") == "FailedCreate":
            msg = e.get("message", "")
            fix = "Namespace quota is full - see namespace_capacity." if "exceeded quota" in msg else (
                "Requests violate the namespace LimitRange." if "LimitRange" in msg or "maximum" in msg else "")
            findings.append({"cause": "Job could not create its pod", "detail": msg[:500], "fix": fix})
            break
    return findings


def job_state(job: dict) -> str:
    st = job.get("status", {}) or {}
    for cond in st.get("conditions", []) or []:
        if cond.get("status") == "True" and cond.get("type") in ("Complete", "Failed", "Suspended"):
            return {"Complete": "Succeeded"}.get(cond["type"], cond["type"])
    if st.get("active"):
        return "Running"
    return "Pending"


def now_utc() -> datetime:
    return datetime.now(UTC)
