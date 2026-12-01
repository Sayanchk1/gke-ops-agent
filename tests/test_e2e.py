"""End to end: web UI -> MCP server (impersonating) -> fake K8s/GCS, with a scripted fake Claude."""

import json

import anyio
import httpx2
import jwt
from mcp import Client
from mcp.client.streamable_http import streamable_http_client


def token(user="sayan", secret="test-secret-please-change-0123456789abcdef", aud="gke-ops-mcp"):
    import time

    return jwt.encode({"sub": user, "aud": aud, "exp": int(time.time()) + 60}, secret, algorithm="HS256")


async def _call(port, tool, args, user="sayan"):
    async with httpx2.AsyncClient(headers={"Authorization": f"Bearer {token(user)}"}, timeout=30) as http:
        async with Client(streamable_http_client(f"http://127.0.0.1:{port}/mcp", http_client=http)) as c:
            r = await c.call_tool(tool, args)
            text = r.content[0].text
            return (json.loads(text) if not r.is_error else text), r.is_error


def call(stack, tool, args, user="sayan"):
    return anyio.run(_call, stack["ports"]["mcp"], tool, args, user)


def test_rejects_unauthenticated(stack):
    r = httpx2.post(f"http://127.0.0.1:{stack['ports']['mcp']}/mcp", json={})
    assert r.status_code == 401
    bad = httpx2.post(f"http://127.0.0.1:{stack['ports']['mcp']}/mcp", json={}, headers={"Authorization": f"Bearer {token(secret='wrong-wrong-wrong-wrong-wrong-wrong-wrong')}"})
    assert bad.status_code == 401


def test_impersonates_user_sa(stack):
    data, err = call(stack, "list_my_workloads", {"namespace": "team-a"})
    assert not err
    names = {p["name"] for p in data["team-a"]["pods"]}
    assert "etl-driver" in names and "jupyter-sayan" in names
    assert "someone-elses-pod" not in names
    assert any(h.get("impersonate-user") == "system:serviceaccount:team-a:test-ac-sayan-job" for h in stack["k8s_headers"])
    # unhealthy first
    assert data["team-a"]["pods"][0]["status"] != "Running"


def test_cannot_read_other_users_pod(stack):
    msg, err = call(stack, "get_pod_logs", {"namespace": "team-a", "pod": "someone-elses-pod"})
    assert err and "does not belong to you" in msg


def test_capacity_and_usage(stack):
    cap, err = call(stack, "namespace_capacity", {"namespace": "team-a"})
    assert not err
    cpu = next(r for r in cap["quotas"][0]["resources"] if r["resource"] == "requests.cpu")
    assert cpu["left"] == "14.5" and cpu["used_pct"] == 77.3
    usage, _ = call(stack, "my_resource_usage", {"namespace": "team-a"})
    assert usage["team-a"]["totals"]["cpu"]["actual"] == "1.82"


def test_diagnose_cronjob(stack):
    d, err = call(stack, "diagnose_job", {"namespace": "team-a", "name": "nightly-etl"})
    assert not err
    assert d["job"]["state"] == "Failed"
    assert any("BackoffLimitExceeded" in f["cause"] for f in d["findings"])
    cats = [c["category"] for c in d["pods"][0]["log_analysis"]["categories"]]
    assert "missing-input" in cats


def test_diagnose_spark_driver_checks_executors(stack):
    d, _ = call(stack, "diagnose_pod", {"namespace": "team-a", "pod": "etl-driver"})
    assert d["spark"]["unhealthy_executors"][0]["executor"] == "daily-agg-exec-1"
    assert "spark-executor-lost" in [c["category"] for c in d["log_analysis"]["categories"]]


def test_workload_code_redacts_secrets(stack):
    d, _ = call(stack, "get_workload_code", {"namespace": "team-a", "name": "nightly-etl"})
    env = {e["name"]: e for e in d["containers"][0]["env"]}
    assert env["DB_PASSWORD"]["value"] == "***redacted***"
    assert env["RUN_DATE"]["value"] == "yesterday"
    assert d["spark_conf_detected"]["spark.eventLog.dir"] == "gs://spark-logs/events"


def test_spark_event_logs_from_gcs(stack):
    found, err = call(stack, "find_spark_event_logs", {"namespace": "team-a", "cronjob": "nightly-etl"})
    assert not err and found["directory"] == "gs://spark-logs/events/"
    s, err = call(stack, "spark_app_summary", {"event_log_uri": "gs://spark-logs/events/spark-abc123"})
    assert not err and s["application"]["status"] == "FAILED"
    msg, err = call(stack, "read_gcs_file", {"gcs_uri": "gs://secret-bucket/x"})
    assert err and "outside the GCS locations" in msg


def test_write_tools_need_confirmation(stack):
    msg, err = call(stack, "trigger_cronjob_now", {"namespace": "team-a", "cronjob": "nightly-etl"})
    assert err and "confirm" in msg
    ok, err = call(stack, "trigger_cronjob_now", {"namespace": "team-a", "cronjob": "nightly-etl", "confirm": True})
    assert not err and ok["created_job"].startswith("nightly-etl-manual-")
    msg, err = call(stack, "trigger_cronjob_now", {"namespace": "team-a", "cronjob": "priya-report", "confirm": True})
    assert err and "does not belong" in msg


def test_namespace_allowlist(stack):
    msg, err = call(stack, "namespace_capacity", {"namespace": "kube-system"})
    assert err and "not served" in msg


def test_web_overview_and_chat(stack):
    base = f"http://127.0.0.1:{stack['ports']['web']}"
    headers = {"X-Forwarded-Preferred-Username": "Sayan@corp.example"}
    assert httpx2.get(f"{base}/api/me").status_code == 401
    me = httpx2.get(f"{base}/api/me", headers=headers, timeout=30).json()
    assert me["userid"] == "sayan" and "team-a" in me["namespaces"]
    ov = httpx2.get(f"{base}/api/overview", params={"namespace": "team-a"}, headers=headers, timeout=30).json()
    assert ov["cronjobs"][0]["name"] == "nightly-etl" and ov["cronjobs"][0]["last_run_state"] == "Failed"

    events = []
    with httpx2.stream("POST", f"{base}/api/chat", headers=headers, timeout=60,
                       json={"namespace": "team-a", "messages": [{"role": "user", "content": "why did nightly-etl fail?"}],
                             "attachments": [{"name": "etl.py", "content": "df = spark.read.parquet(path)"}]}) as r:
        for line in r.iter_lines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    kinds = [e["type"] for e in events]
    assert "tool" in kinds and "tool_done" in kinds and kinds[-1] == "done"
    text = next(e["text"] for e in events if e["type"] == "text")
    assert "missing-input" in text
    first_call = stack["llm_calls"][0]
    assert "attached_file" in first_call["messages"][-1]["content"]
    assert "sayan" in first_call["system"][0]["text"]
