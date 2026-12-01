"""Spark event-log parsing (works on the JSON-lines files Spark writes to GCS).

Produces a compact summary an LLM can reason over: app outcome, failed jobs
and stages with their exceptions, executor losses, slowest stages, spill and
shuffle totals, and key Spark config.
"""

from __future__ import annotations

import json
import re
import shlex
from collections import Counter, defaultdict
from collections.abc import AsyncIterable, Iterable
from typing import Any

from .analysis import fmt_mem, human_duration

INTERESTING_CONF = (
    "spark.app.name", "spark.master", "spark.submit.deployMode",
    "spark.driver.memory", "spark.driver.cores", "spark.driver.memoryOverhead",
    "spark.executor.memory", "spark.executor.cores", "spark.executor.instances", "spark.executor.memoryOverhead",
    "spark.kubernetes.memoryOverheadFactor", "spark.memory.fraction",
    "spark.dynamicAllocation.enabled", "spark.dynamicAllocation.maxExecutors", "spark.dynamicAllocation.minExecutors",
    "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled", "spark.default.parallelism",
    "spark.kubernetes.namespace", "spark.kubernetes.container.image", "spark.eventLog.dir",
    "spark.kubernetes.driver.request.cores", "spark.kubernetes.executor.request.cores",
)


def _short(text: str | None, n: int = 600) -> str:
    text = (text or "").strip()
    return text if len(text) <= n else text[:n] + " ..."


def _first_cause(stack: str | None) -> str:
    """Pull the deepest 'Caused by:' line - usually the real error."""
    if not stack:
        return ""
    causes = re.findall(r"Caused by: ([^\n]+)", stack)
    return causes[-1].strip()[:400] if causes else ""


class EventLogSummary:
    def __init__(self) -> None:
        self.app: dict[str, Any] = {}
        self.conf: dict[str, str] = {}
        self.jobs: dict[int, dict[str, Any]] = {}
        self.stages: dict[tuple[int, int], dict[str, Any]] = {}
        self.stage_metrics: dict[int, Counter] = defaultdict(Counter)
        self.task_failures: dict[int, Counter] = defaultdict(Counter)
        self.task_failure_examples: dict[str, str] = {}
        self.executors_added = 0
        self.executors_removed: list[dict[str, str]] = []
        self.sql_failures: list[dict[str, str]] = []
        self.events = 0
        self.bad_lines = 0
        self.truncated = False

    # -- feeding -----------------------------------------------------------
    def feed(self, line: str) -> None:
        line = line.strip()
        if not line:
            return
        try:
            ev = json.loads(line)
        except ValueError:
            self.bad_lines += 1
            return
        self.events += 1
        kind = ev.get("Event", "")
        handler = getattr(self, "_on_" + kind.rsplit(".", 1)[-1], None)
        if handler:
            handler(ev)

    def _on__Truncated(self, ev: dict) -> None:
        self.truncated = True

    def _on_SparkListenerLogStart(self, ev: dict) -> None:
        self.app["spark_version"] = ev.get("Spark Version")

    def _on_SparkListenerApplicationStart(self, ev: dict) -> None:
        self.app.update({"name": ev.get("App Name"), "app_id": ev.get("App ID"), "start": ev.get("Timestamp"), "user": ev.get("User")})

    def _on_SparkListenerApplicationEnd(self, ev: dict) -> None:
        self.app["end"] = ev.get("Timestamp")
        if "ExitCode" in ev:
            self.app["exit_code"] = ev.get("ExitCode")

    def _on_SparkListenerEnvironmentUpdate(self, ev: dict) -> None:
        props = ev.get("Spark Properties") or {}
        if isinstance(props, list):
            props = dict(p for p in props if isinstance(p, list) and len(p) == 2)
        for key in INTERESTING_CONF:
            if key in props:
                self.conf[key] = props[key]

    def _on_SparkListenerJobStart(self, ev: dict) -> None:
        props = ev.get("Properties") or {}
        self.jobs[ev["Job ID"]] = {
            "job_id": ev["Job ID"],
            "submitted": ev.get("Submission Time"),
            "stages": ev.get("Stage IDs", []),
            "description": _short(props.get("spark.job.description") or props.get("callSite.short") or "", 200),
        }

    def _on_SparkListenerJobEnd(self, ev: dict) -> None:
        job = self.jobs.setdefault(ev["Job ID"], {"job_id": ev["Job ID"]})
        job["completed"] = ev.get("Completion Time")
        result = ev.get("Job Result") or {}
        job["result"] = result.get("Result", "")
        exc = result.get("Exception") or {}
        if exc:
            job["error"] = _short(exc.get("Message"), 800)
            job["root_cause"] = _first_cause(exc.get("Stack Trace") if isinstance(exc.get("Stack Trace"), str) else "")

    def _on_SparkListenerStageSubmitted(self, ev: dict) -> None:
        info = ev.get("Stage Info") or {}
        key = (info.get("Stage ID"), info.get("Stage Attempt ID", 0))
        self.stages.setdefault(key, {}).update(
            {"stage_id": key[0], "attempt": key[1], "name": _short(info.get("Stage Name"), 150), "tasks": info.get("Number of Tasks"), "submitted": info.get("Submission Time")}
        )

    def _on_SparkListenerStageCompleted(self, ev: dict) -> None:
        info = ev.get("Stage Info") or {}
        key = (info.get("Stage ID"), info.get("Stage Attempt ID", 0))
        st = self.stages.setdefault(key, {"stage_id": key[0], "attempt": key[1]})
        st.update({"name": _short(info.get("Stage Name"), 150), "tasks": info.get("Number of Tasks"),
                   "submitted": info.get("Submission Time") or st.get("submitted"), "completed": info.get("Completion Time")})
        if info.get("Failure Reason"):
            st["failure"] = _short(info["Failure Reason"], 1000)
            st["root_cause"] = _first_cause(info["Failure Reason"])

    def _on_SparkListenerTaskEnd(self, ev: dict) -> None:
        sid = ev.get("Stage ID")
        reason = ev.get("Task End Reason") or {}
        r = reason.get("Reason", "Success")
        m = ev.get("Task Metrics") or {}
        sm = self.stage_metrics[sid]
        sm["tasks"] += 1
        sm["run_ms"] += m.get("Executor Run Time", 0) or 0
        sm["gc_ms"] += m.get("JVM GC Time", 0) or 0
        sm["mem_spill"] += m.get("Memory Bytes Spilled", 0) or 0
        sm["disk_spill"] += m.get("Disk Bytes Spilled", 0) or 0
        sm["input"] += (m.get("Input Metrics") or {}).get("Bytes Read", 0) or 0
        sm["output"] += (m.get("Output Metrics") or {}).get("Bytes Written", 0) or 0
        srm = m.get("Shuffle Read Metrics") or {}
        sm["shuffle_read"] += (srm.get("Remote Bytes Read", 0) or 0) + (srm.get("Local Bytes Read", 0) or 0)
        sm["shuffle_write"] += (m.get("Shuffle Write Metrics") or {}).get("Shuffle Bytes Written", 0) or 0
        sm["max_task_ms"] = max(sm["max_task_ms"], m.get("Executor Run Time", 0) or 0)
        if r != "Success":
            label = r
            if r == "ExceptionFailure":
                label = f"ExceptionFailure: {reason.get('Class Name', '')}"
                self.task_failure_examples.setdefault(label, _short(reason.get("Description"), 600))
            elif r == "ExecutorLostFailure":
                label = "ExecutorLostFailure"
                self.task_failure_examples.setdefault(label, _short(reason.get("Loss Reason"), 600))
            elif r == "FetchFailed":
                self.task_failure_examples.setdefault(label, _short(reason.get("Message"), 600))
            elif r == "TaskKilled":
                self.task_failure_examples.setdefault(label, _short(reason.get("Kill Reason"), 300))
            self.task_failures[sid][label] += 1

    def _on_SparkListenerExecutorAdded(self, ev: dict) -> None:
        self.executors_added += 1

    def _on_SparkListenerExecutorRemoved(self, ev: dict) -> None:
        self.executors_removed.append({"executor": str(ev.get("Executor ID")), "reason": _short(ev.get("Removed Reason"), 300)})

    def _on_SparkListenerSQLExecutionEnd(self, ev: dict) -> None:
        err = ev.get("errorMessage")
        if err:
            self.sql_failures.append({"execution_id": str(ev.get("executionId")), "error": _short(err, 800)})

    # -- result ------------------------------------------------------------
    def result(self) -> dict[str, Any]:
        app = dict(self.app)
        start, end = app.get("start"), app.get("end")
        failed_jobs = [j for j in self.jobs.values() if j.get("result") == "JobFailed"]
        running_jobs = [j for j in self.jobs.values() if "result" not in j]
        if end is None:
            status = "RUNNING or CRASHED (no ApplicationEnd event - driver may have been killed)"
        elif failed_jobs or self.sql_failures or app.get("exit_code") not in (None, 0):
            status = "FAILED"
        else:
            status = "SUCCEEDED"
        app["status"] = status
        if start and end:
            app["duration"] = human_duration((end - start) / 1000)

        stages = []
        for (sid, attempt), st in sorted(self.stages.items(), key=lambda kv: (kv[0][0] or 0, kv[0][1] or 0)):
            dur = (st["completed"] - st["submitted"]) / 1000 if st.get("completed") and st.get("submitted") else None
            sm = self.stage_metrics.get(sid, Counter())
            stages.append({
                "stage_id": sid, "attempt": attempt, "name": st.get("name"), "tasks": st.get("tasks"),
                "duration_s": round(dur, 1) if dur is not None else None,
                "status": "FAILED" if st.get("failure") else ("RUNNING" if not st.get("completed") else "OK"),
                **({"failure": st["failure"], "root_cause": st.get("root_cause", "")} if st.get("failure") else {}),
                "spill": fmt_mem(sm["mem_spill"] + sm["disk_spill"]) if (sm["mem_spill"] or sm["disk_spill"]) else "",
                "shuffle_read": fmt_mem(sm["shuffle_read"]) if sm["shuffle_read"] else "",
                "gc_pct": round(100 * sm["gc_ms"] / sm["run_ms"], 1) if sm["run_ms"] else None,
                "skew": round(sm["max_task_ms"] / (sm["run_ms"] / sm["tasks"]), 1) if sm["tasks"] and sm["run_ms"] else None,
            })

        slowest = sorted([s for s in stages if s["duration_s"]], key=lambda s: -s["duration_s"])[:5]
        totals = Counter()
        for sm in self.stage_metrics.values():
            totals.update(sm)
        loss_reasons = Counter(e["reason"].split(".")[0][:120] for e in self.executors_removed if e["reason"])

        hints = self._hints(stages, totals, loss_reasons)
        return {
            "application": app,
            "config": self.conf,
            "jobs": {"total": len(self.jobs), "failed": len(failed_jobs), "running_or_unfinished": len(running_jobs)},
            "failed_jobs": failed_jobs[:10],
            "failed_stages": [s for s in stages if s["status"] == "FAILED"][:10],
            "sql_failures": self.sql_failures[:5],
            "task_failures": {str(k): dict(v) for k, v in self.task_failures.items() if v},
            "task_failure_examples": self.task_failure_examples,
            "slowest_stages": slowest,
            "executors": {"added": self.executors_added, "removed": len(self.executors_removed), "removal_reasons": dict(loss_reasons.most_common(5))},
            "io_totals": {
                "input": fmt_mem(totals["input"]), "output": fmt_mem(totals["output"]),
                "shuffle_read": fmt_mem(totals["shuffle_read"]), "shuffle_write": fmt_mem(totals["shuffle_write"]),
                "spill": fmt_mem(totals["mem_spill"] + totals["disk_spill"]),
                "gc_pct": round(100 * totals["gc_ms"] / totals["run_ms"], 1) if totals["run_ms"] else None,
            },
            "hints": hints,
            "parse": {"events": self.events, "bad_lines": self.bad_lines, "truncated": self.truncated},
        }

    def _hints(self, stages: list[dict], totals: Counter, loss_reasons: Counter) -> list[str]:
        hints = []
        text = " ".join(list(loss_reasons) + [s.get("failure", "") for s in stages] + list(self.task_failure_examples.values()))
        if re.search(r"OOMKilled|exit code 137|exceeding memory limits|OutOfMemory", text, re.I):
            hints.append("Executors died from memory pressure: raise spark.executor.memoryOverhead (PySpark/UDF heavy jobs need 20-40%), or spark.executor.memory, or increase spark.sql.shuffle.partitions to shrink tasks.")
        if re.search(r"preempt|node.*(lost|shutdown|terminated)|decommission", text, re.I):
            hints.append("Executors lost to node preemption (spot nodes). Enable spark.decommission.enabled + spark.storage.decommission.enabled, or run on a non-spot pool.")
        if re.search(r"FetchFailed", text):
            hints.append("FetchFailed is a symptom of lost executors; fix the executor loss first.")
        if totals["run_ms"] and totals["gc_ms"] / totals["run_ms"] > 0.15:
            hints.append(f"High GC time ({100 * totals['gc_ms'] / totals['run_ms']:.0f}% of task time): executors are memory-starved; give more memory per core or fewer cores per executor.")
        if totals["disk_spill"] > 10 * 2**30:
            hints.append(f"{fmt_mem(totals['disk_spill'])} spilled to disk: increase partitions (spark.sql.shuffle.partitions) or executor memory; enable AQE.")
        skewed = [s for s in stages if (s.get("skew") or 0) > 8 and (s.get("duration_s") or 0) > 60]
        if skewed:
            hints.append(f"Data skew in stage(s) {', '.join(str(s['stage_id']) for s in skewed[:3])}: the slowest task is >8x the average. Enable spark.sql.adaptive.skewJoin.enabled or salt the join key.")
        if self.conf.get("spark.sql.adaptive.enabled") == "false":
            hints.append("Adaptive Query Execution is disabled; enabling it usually helps shuffle-heavy jobs.")
        return hints


def summarize_lines(lines: Iterable[str]) -> dict[str, Any]:
    s = EventLogSummary()
    for line in lines:
        s.feed(line)
    return s.result()


async def summarize_async(lines: AsyncIterable[str]) -> dict[str, Any]:
    s = EventLogSummary()
    async for line in lines:
        s.feed(line)
    return s.result()


# ---------------------------------------------------------------------------
# Finding spark config inside a pod spec (cronjob / notebook)
# ---------------------------------------------------------------------------
CONF_RE = re.compile(r"(spark\.[A-Za-z0-9_.\-]+)\s*[=\s]\s*['\"]?([^'\"\s]+)")


def spark_conf_from_text(text: str) -> dict[str, str]:
    """Extract spark.* settings from command lines, spark-defaults.conf or Python code."""
    conf: dict[str, str] = {}
    for m in re.finditer(r"--conf[\s=]+['\"]?(spark\.[^=\s'\"]+)=([^\s'\"]+)", text):
        conf[m.group(1)] = m.group(2)
    for m in re.finditer(r"\.config\(\s*['\"](spark\.[^'\"]+)['\"]\s*,\s*['\"]?([^'\")]+)['\"]?\s*\)", text):
        conf[m.group(1)] = m.group(2)
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("spark.") and not line.startswith("#"):
            m = CONF_RE.match(line)
            if m:
                conf.setdefault(m.group(1), m.group(2))
    return conf


def container_command_text(container: dict) -> str:
    parts = (container.get("command") or []) + (container.get("args") or [])
    return " ".join(shlex.quote(p) if " " in p and not p.startswith(("-", "/")) else p for p in parts)
