"""Fake Kubernetes API, GCS and Claude API used by the end-to-end tests and the local demo."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Route

NOW = datetime.now(UTC)


def ts(minutes_ago: float) -> str:
    return (NOW - timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


SA = "test-ac-{u}-job"


def pod(name, user, phase="Running", labels=None, statuses=None, reason=None, message=None, cpu="1", mem="2Gi",
        lim_mem="4Gi", owner_job=None, age=60, node="gke-pool-1-abc"):
    meta = {"name": name, "namespace": "team-a", "creationTimestamp": ts(age), "labels": labels or {}}
    if owner_job:
        meta["ownerReferences"] = [{"kind": "Job", "name": owner_job}]
        meta["labels"]["job-name"] = owner_job
    st = {"phase": phase, "containerStatuses": statuses or [{"name": "main", "restartCount": 0, "state": {"running": {}}}]}
    if reason:
        st["reason"] = reason
    if message:
        st["message"] = message
    return {
        "metadata": meta,
        "spec": {"serviceAccountName": SA.format(u=user), "nodeName": node,
                 "containers": [{"name": statuses[0]["name"] if statuses else "main", "image": "eu-docker.pkg.dev/p/r/etl:1.4",
                                 "resources": {"requests": {"cpu": cpu, "memory": mem}, "limits": {"memory": lim_mem}}}]},
        "status": st,
    }


PODS = [
    pod("etl-driver", "sayan", labels={"spark-role": "driver", "spark-app-selector": "spark-abc123", "spark-app-name": "daily-agg"},
        statuses=[{"name": "spark-kubernetes-driver", "restartCount": 0, "state": {"running": {}}}], cpu="2", mem="8Gi", lim_mem="10Gi"),
    pod("daily-agg-exec-1", "sayan", phase="Failed", labels={"spark-role": "executor", "spark-app-selector": "spark-abc123"},
        statuses=[{"name": "spark-kubernetes-executor", "restartCount": 0,
                   "state": {"terminated": {"reason": "OOMKilled", "exitCode": 137}}}], cpu="4", mem="16Gi", lim_mem="16Gi"),
    pod("nightly-etl-29012345-x7k2p", "sayan", phase="Failed", owner_job="nightly-etl-29012345",
        statuses=[{"name": "main", "restartCount": 0, "state": {"terminated": {"reason": "Error", "exitCode": 1}}}], age=300),
    pod("jupyter-sayan", "hub", labels={"component": "singleuser-server", "hub.jupyter.org/username": "sayan"}, cpu="500m", mem="1Gi", lim_mem="2Gi"),
    pod("big-job-pending", "sayan", phase="Pending", statuses=[], cpu="64", mem="256Gi", lim_mem="256Gi", age=20),
    pod("someone-elses-pod", "priya", phase="Failed",
        statuses=[{"name": "main", "restartCount": 0, "state": {"terminated": {"reason": "Error", "exitCode": 1}}}]),
]
PODS[4]["status"].pop("containerStatuses")

LOGS = {
    "nightly-etl-29012345-x7k2p": "\n".join([
        "2026-11-29 01:00:01 INFO Starting nightly ETL for 2026-11-28",
        "2026-11-29 01:00:05 INFO Reading gs://data-lake/raw/events/dt=2026-11-28",
        "Traceback (most recent call last):",
        '  File "/app/etl.py", line 42, in <module>',
        "    df = spark.read.parquet(path)",
        '  File "/opt/spark/python/pyspark/sql/readwriter.py", line 544, in parquet',
        "pyspark.errors.exceptions.captured.AnalysisException: [PATH_NOT_FOUND] Path does not exist: gs://data-lake/raw/events/dt=2026-11-28.",
    ]),
    "etl-driver": "INFO SparkContext: Running Spark version 3.5.1\nWARN TaskSetManager: Lost task 3.0 in stage 2.0: ExecutorLostFailure (executor 1 exited caused by one of the running tasks) Reason: The executor with id 1 exited with exit code 137(SIGKILL, possible container OOM).",
    "jupyter-sayan": "[I 2026-11-30 Jupyter Server is running]",
}

EVENTS = [
    {"type": "Warning", "reason": "FailedScheduling", "involvedObject": {"kind": "Pod", "name": "big-job-pending"},
     "message": "0/12 nodes are available: 12 Insufficient cpu. preemption: 0/12 nodes are available.", "lastTimestamp": ts(2), "count": 9},
    {"type": "Warning", "reason": "OOMKilling", "involvedObject": {"kind": "Pod", "name": "daily-agg-exec-1"},
     "message": "Memory cgroup out of memory: Killed process 4242 (java)", "lastTimestamp": ts(10)},
    {"type": "Warning", "reason": "BackoffLimitExceeded", "involvedObject": {"kind": "Job", "name": "nightly-etl-29012345"},
     "message": "Job has reached the specified backoff limit", "lastTimestamp": ts(290)},
    {"type": "Warning", "reason": "BackOff", "involvedObject": {"kind": "Pod", "name": "someone-elses-pod"}, "message": "secret stuff", "lastTimestamp": ts(1)},
]

CRONJOB_TMPL = lambda user, cm=None: {  # noqa: E731
    "spec": {"backoffLimit": 0, "template": {"metadata": {"labels": {"app": "etl"}}, "spec": {
        "serviceAccountName": SA.format(u=user),
        "containers": [{"name": "main", "image": "eu-docker.pkg.dev/p/r/etl:1.4",
                        "command": ["/opt/spark/bin/spark-submit"],
                        "args": ["--conf", "spark.executor.memory=12g", "--conf", "spark.executor.instances=4", "/app/etl.py"],
                        "env": [{"name": "RUN_DATE", "value": "yesterday"}, {"name": "DB_PASSWORD", "value": "hunter2"},
                                {"name": "API_TOKEN", "valueFrom": {"secretKeyRef": {"name": "etl-secrets", "key": "token"}}}],
                        "volumeMounts": [{"name": "spark-conf", "mountPath": "/opt/spark/conf"}],
                        "resources": {"requests": {"cpu": "1", "memory": "4Gi"}}}],
        "volumes": [{"name": "spark-conf", "configMap": {"name": cm or "spark-defaults"}}]}}}}

CRONJOBS = [
    {"metadata": {"name": "nightly-etl", "namespace": "team-a", "uid": "uid-1"},
     "spec": {"schedule": "0 1 * * *", "jobTemplate": CRONJOB_TMPL("sayan"), "successfulJobsHistoryLimit": 3, "failedJobsHistoryLimit": 1},
     "status": {"lastScheduleTime": ts(300), "lastSuccessfulTime": ts(300 + 1440)}},
    {"metadata": {"name": "hourly-sync", "namespace": "team-a", "uid": "uid-2"},
     "spec": {"schedule": "0 * * * *", "jobTemplate": CRONJOB_TMPL("sayan")},
     "status": {"lastScheduleTime": ts(30), "lastSuccessfulTime": ts(28)}},
    {"metadata": {"name": "priya-report", "namespace": "team-a", "uid": "uid-3"},
     "spec": {"schedule": "0 6 * * *", "jobTemplate": CRONJOB_TMPL("priya")}, "status": {}},
]


def job(name, cron, state, start_ago, dur_min):
    st = {"startTime": ts(start_ago)}
    if state == "Complete":
        st.update(completionTime=ts(start_ago - dur_min), succeeded=1,
                  conditions=[{"type": "Complete", "status": "True", "lastTransitionTime": ts(start_ago - dur_min)}])
    elif state == "Failed":
        st.update(failed=1, conditions=[{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded",
                                          "message": "Job has reached the specified backoff limit", "lastTransitionTime": ts(start_ago - dur_min)}])
    else:
        st.update(active=1)
    return {"metadata": {"name": name, "namespace": "team-a", "creationTimestamp": ts(start_ago),
                         "ownerReferences": [{"kind": "CronJob", "name": cron}], "labels": {}},
            "spec": {"template": CRONJOB_TMPL("sayan")["spec"]["template"]}, "status": st}


JOBS = [
    job("nightly-etl-29012345", "nightly-etl", "Failed", 300, 2),
    job("nightly-etl-29010905", "nightly-etl", "Complete", 1740, 34),
    job("hourly-sync-29012615", "hourly-sync", "Complete", 30, 2),
    job("hourly-sync-29012675", "hourly-sync", "Running", 1, 0),
]

QUOTA = {"metadata": {"name": "team-a-quota"}, "status": {
    "hard": {"requests.cpu": "64", "requests.memory": "256Gi", "limits.memory": "320Gi", "pods": "100"},
    "used": {"requests.cpu": "49500m", "requests.memory": "180Gi", "limits.memory": "250Gi", "pods": "41"}}}

METRICS = {
    "etl-driver": {"cpu": "1800m", "memory": "7Gi"},
    "jupyter-sayan": {"cpu": "20m", "memory": "600Mi"},
}

CONFIGMAPS = {"spark-defaults": {"metadata": {"name": "spark-defaults"}, "data": {
    "spark-defaults.conf": "spark.eventLog.enabled true\nspark.eventLog.dir gs://spark-logs/events\nspark.sql.adaptive.enabled true\n"}}}


def k8s_app(seen_headers: list | None = None) -> Starlette:
    seen = seen_headers if seen_headers is not None else []

    def check(request: Request) -> str | None:
        seen.append(dict(request.headers))
        imp = request.headers.get("impersonate-user", "")
        if not imp.startswith("system:serviceaccount:team-a:test-ac-") and not imp.startswith("system:serviceaccount:jhub:test-ac-"):
            return imp or "none"
        return None

    def forbidden(who):
        return JSONResponse({"kind": "Status", "message": f'User "{who}" cannot list resource', "code": 403}, status_code=403)

    def items(lst):
        return JSONResponse({"items": lst, "metadata": {}})

    async def pods_list(r: Request):
        if (w := check(r)) is not None:
            return forbidden(w)
        if r.path_params["ns"] != "team-a":
            return items([])
        sel = r.query_params.get("labelSelector", "")
        out = PODS
        for part in filter(None, sel.split(",")):
            key, _, val = part.partition("=")
            out = [p for p in out if p["metadata"]["labels"].get(key) == val]
        return items(out)

    async def pod_get(r: Request):
        if (w := check(r)) is not None:
            return forbidden(w)
        for p in PODS:
            if p["metadata"]["name"] == r.path_params["name"]:
                return JSONResponse(p)
        return JSONResponse({"message": "not found"}, status_code=404)

    async def pod_log(r: Request):
        check(r)
        return PlainTextResponse(LOGS.get(r.path_params["name"], "no logs"))

    async def events(r: Request):
        check(r)
        fs = r.query_params.get("fieldSelector", "")
        out = EVENTS
        for part in filter(None, fs.split(",")):
            key, _, val = part.partition("=")
            field = key.split(".")[-1]
            out = [e for e in out if e["involvedObject"].get(field) == val]
        return items(out if r.path_params["ns"] == "team-a" else [])

    async def cronjobs(r: Request):
        check(r)
        return items(CRONJOBS if r.path_params["ns"] == "team-a" else [])

    async def cronjob_get(r: Request):
        check(r)
        for c in CRONJOBS:
            if c["metadata"]["name"] == r.path_params["name"]:
                if r.method == "PATCH":
                    c["spec"].update(json.loads(await r.body())["spec"])
                return JSONResponse(c)
        return JSONResponse({"message": "not found"}, status_code=404)

    async def jobs(r: Request):
        check(r)
        if r.method == "POST":
            body = json.loads(await r.body())
            return JSONResponse(body, status_code=201)
        return items(JOBS if r.path_params["ns"] == "team-a" else [])

    async def job_get(r: Request):
        check(r)
        for j in JOBS:
            if j["metadata"]["name"] == r.path_params["name"]:
                return JSONResponse(j)
        return JSONResponse({"message": "not found"}, status_code=404)

    async def quotas(r: Request):
        check(r)
        return items([QUOTA] if r.path_params["ns"] == "team-a" else [])

    async def limitranges(r: Request):
        return items([{"spec": {"limits": [{"type": "Container", "default": {"memory": "2Gi"}, "defaultRequest": {"cpu": "250m"}}]}}])

    async def metrics(r: Request):
        check(r)
        return items([{"metadata": {"name": n}, "containers": [{"usage": u}]} for n, u in METRICS.items()])

    async def configmap(r: Request):
        check(r)
        cm = CONFIGMAPS.get(r.path_params["name"])
        return JSONResponse(cm) if cm else JSONResponse({"message": "nf"}, status_code=404)

    return Starlette(routes=[
        Route("/api/v1/namespaces/{ns}/pods", pods_list),
        Route("/api/v1/namespaces/{ns}/pods/{name}", pod_get, methods=["GET", "DELETE"]),
        Route("/api/v1/namespaces/{ns}/pods/{name}/log", pod_log),
        Route("/api/v1/namespaces/{ns}/events", events),
        Route("/apis/batch/v1/namespaces/{ns}/cronjobs", cronjobs),
        Route("/apis/batch/v1/namespaces/{ns}/cronjobs/{name}", cronjob_get, methods=["GET", "PATCH"]),
        Route("/apis/batch/v1/namespaces/{ns}/jobs", jobs, methods=["GET", "POST"]),
        Route("/apis/batch/v1/namespaces/{ns}/jobs/{name}", job_get),
        Route("/api/v1/namespaces/{ns}/resourcequotas", quotas),
        Route("/api/v1/namespaces/{ns}/limitranges", limitranges),
        Route("/apis/metrics.k8s.io/v1beta1/namespaces/{ns}/pods", metrics),
        Route("/api/v1/namespaces/{ns}/configmaps/{name}", configmap),
    ])


# ---------------------------------------------------------------- Spark event log
def spark_event_log() -> str:
    t0 = 1764460800000
    ev = [
        {"Event": "SparkListenerLogStart", "Spark Version": "3.5.1"},
        {"Event": "SparkListenerApplicationStart", "App Name": "daily-agg", "App ID": "spark-abc123", "Timestamp": t0, "User": "spark"},
        {"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {"spark.executor.memory": "12g", "spark.executor.cores": "4",
                                                                        "spark.sql.shuffle.partitions": "200", "spark.executor.memoryOverhead": "1g"}},
        {"Event": "SparkListenerJobStart", "Job ID": 0, "Submission Time": t0 + 1000, "Stage IDs": [0, 1], "Properties": {"callSite.short": "parquet at etl.py:42"}},
        {"Event": "SparkListenerStageSubmitted", "Stage Info": {"Stage ID": 0, "Stage Attempt ID": 0, "Stage Name": "parquet at etl.py:42", "Number of Tasks": 4, "Submission Time": t0 + 1000}},
    ]
    for i in range(4):
        ev.append({"Event": "SparkListenerTaskEnd", "Stage ID": 0, "Task End Reason": {"Reason": "Success"},
                   "Task Metrics": {"Executor Run Time": 1000 if i < 3 else 60000, "JVM GC Time": 400, "Memory Bytes Spilled": 0,
                                    "Disk Bytes Spilled": 6 * 2**30, "Input Metrics": {"Bytes Read": 2**30}}})
    ev += [
        {"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": 0, "Stage Attempt ID": 0, "Stage Name": "parquet at etl.py:42", "Number of Tasks": 4,
                                                                "Submission Time": t0 + 1000, "Completion Time": t0 + 120000}},
        {"Event": "SparkListenerStageSubmitted", "Stage Info": {"Stage ID": 1, "Stage Attempt ID": 0, "Stage Name": "groupBy at etl.py:57", "Number of Tasks": 200, "Submission Time": t0 + 121000}},
        {"Event": "SparkListenerTaskEnd", "Stage ID": 1, "Task End Reason": {"Reason": "ExecutorLostFailure", "Executor ID": "1", "Exit Caused By App": True,
                                                                             "Loss Reason": "The executor with id 1 exited with exit code 137(SIGKILL, possible container OOM)."},
         "Task Metrics": {"Executor Run Time": 5000}},
        {"Event": "SparkListenerExecutorRemoved", "Executor ID": "1", "Removed Reason": "The executor with id 1 exited with exit code 137(SIGKILL, possible container OOM)."},
        {"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": 1, "Stage Attempt ID": 0, "Stage Name": "groupBy at etl.py:57", "Number of Tasks": 200,
                                                                "Submission Time": t0 + 121000, "Completion Time": t0 + 300000,
                                                                "Failure Reason": "Job aborted due to stage failure: Task 7 in stage 1.0 failed 4 times, most recent failure: ExecutorLostFailure (executor 1 exited caused by one of the running tasks) Reason: Container killed... exit code 137"}},
        {"Event": "SparkListenerJobEnd", "Job ID": 0, "Completion Time": t0 + 300000,
         "Job Result": {"Result": "JobFailed", "Exception": {"Message": "Job aborted due to stage failure: Task 7 in stage 1.0 failed 4 times",
                                                             "Stack Trace": "org.apache.spark.SparkException: ...\nCaused by: java.lang.OutOfMemoryError: Java heap space"}}},
        {"Event": "SparkListenerApplicationEnd", "Timestamp": t0 + 301000},
    ]
    return "\n".join(json.dumps(e) for e in ev) + "\n"


def gcs_app() -> Starlette:
    objects = {("spark-logs", "events/spark-abc123"): spark_event_log(),
               ("spark-logs", "events/spark-old999"): spark_event_log(),
               ("secret-bucket", "x"): "nope"}

    async def list_objects(r: Request):
        bucket = r.path_params["bucket"]
        prefix = r.query_params.get("prefix", "")
        found = [{"name": n, "size": str(len(v)), "updated": "2026-11-30T01:05:00Z"} for (b, n), v in objects.items() if b == bucket and n.startswith(prefix)]
        return JSONResponse({"items": found})

    async def get_object(r: Request):
        key = (r.path_params["bucket"], r.path_params["name"])
        if key not in objects:
            return JSONResponse({"error": "nf"}, status_code=404)
        if r.query_params.get("alt") == "media":
            return Response(objects[key].encode(), media_type="application/octet-stream")
        return JSONResponse({"name": key[1], "size": len(objects[key])})

    return Starlette(routes=[Route("/storage/v1/b/{bucket}/o", list_objects), Route("/storage/v1/b/{bucket}/o/{name:path}", get_object)])


# ---------------------------------------------------------------- fake Claude
def llm_app(calls: list | None = None) -> Starlette:
    """Scripted model: first asks for diagnose_job, then answers from the tool result."""
    calls = calls if calls is not None else []

    async def messages(r: Request):
        body = await r.json()
        calls.append(body)
        last = body["messages"][-1]
        if isinstance(last["content"], str):
            return JSONResponse({"content": [
                {"type": "text", "text": "Let me check the latest run."},
                {"type": "tool_use", "id": "tu_1", "name": "diagnose_job", "input": {"namespace": "team-a", "name": "nightly-etl"}}],
                "stop_reason": "tool_use", "usage": {"input_tokens": 100, "output_tokens": 20}})
        result = next(b for b in last["content"] if b["type"] == "tool_result")
        data = json.loads(result["content"])
        cats = [c["category"] for c in data["pods"][0]["log_analysis"]["categories"]]
        cause = "missing-input" if "missing-input" in cats else cats[0]
        return JSONResponse({"content": [{"type": "text", "text": f"**Root cause:** `{cause}` - the input path for 2026-11-28 does not exist.\n\n| Run | State |\n|---|---|\n| nightly-etl-29012345 | Failed |"}],
                             "stop_reason": "end_turn", "usage": {"input_tokens": 200, "output_tokens": 40}})

    return Starlette(routes=[Route("/v1/messages", messages, methods=["POST"])])
