# GKE Job Assistant: MCP server and web UI

Users run Spark/Python jobs from JupyterHub notebooks and as CronJobs in several GKE namespaces. This project gives them:

* **An MCP server (`mcp_server/`)** with 21 tools. Each tool runs **as the calling user's own service account** (`test-ac-{userid}-job`) through Kubernetes impersonation, so nobody sees more than their own SA can.
* **A web UI (`web/`)** behind Keycloak (oauth2-proxy). It has a live dashboard and a chat where users ask about their jobs, failures, capacity or code. The chat is Claude, using the MCP tools.

```
 Browser ──► oauth2-proxy (Keycloak) ──► web app (127.0.0.1:8000)
                                           │  signs 5-min JWT {sub: userid}
                                           ▼
                                   MCP server (gke-ops ns)
             Impersonate-User: system:serviceaccount:<ns>:test-ac-<userid>-job
                 │                     │                      │
          Kubernetes API        GCS (Spark event logs,   JupyterHub API
          (pods, logs, jobs,    scripts) + Cloud Logging  (user's notebooks)
           quota, metrics)      via Workload Identity
```

## What users can ask

| Question | Tools used |
|---|---|
| "Why did my nightly-etl CronJob fail?" | `diagnose_job` (job conditions, quota/LimitRange errors, missed schedules, failed pods, log error analysis) |
| "Why is my pod pending / restarting / OOMKilled?" | `diagnose_pod` (status, events, current + previous logs; for Spark drivers it also checks the executors) |
| "How much CPU/memory is left in team-a?" | `namespace_capacity` (ResourceQuota hard/used/left, live usage, LimitRange) |
| "Am I over-requesting?" | `my_resource_usage` (requested vs limit vs actual per pod, share of the quota, flags) |
| "Which stage failed in my Spark app, and why is it slow?" | `find_spark_event_logs`, `spark_app_summary` (failed jobs/stages with root `Caused by:`, executor losses, skew, GC, spill, tuning hints) |
| "Review my code" | `get_workload_code` (command, image, env with secrets redacted, mounted ConfigMap scripts, detected Spark conf), `read_notebook`, `read_gcs_file`, or a file attached in the UI |
| "Show logs from last night's run" (pod already deleted) | `search_historical_logs` (Cloud Logging, limited to the user's own CronJob/pod names) |
| "Run it again now" / "pause it" | `trigger_cronjob_now`, `set_cronjob_suspended`, `delete_pod` (off by default; need `confirm=true` after the user says yes) |

Other tools: `whoami`, `list_my_workloads`, `list_my_cronjobs`, `cronjob_history`, `get_pod_logs` (with regex grep), `get_events`, `list_gcs`, `list_my_notebooks`. There are also two MCP prompts: `triage_my_failures` and `right_size_my_jobs`.

The web dashboard shows namespace capacity left at the top, then *my usage* (requested vs actual), *my CronJobs* (the last 5 runs as coloured squares), and *my pods* with unhealthy pods first. Each row has a **Why?** button that asks the assistant about that row.

## Security model

1. **Login:** Keycloak only, through oauth2-proxy. Keycloak is never seen by the MCP server. The web app binds to `127.0.0.1`, so it is reachable only through the proxy that sets `X-Forwarded-Preferred-Username`.
2. **UI → MCP:** For each request, the web app signs a 5-minute HS256 JWT (`sub=userid`) with `MCP_AUTH_SECRET`. A NetworkPolicy allows only the web pods to reach the MCP server.
3. **MCP → Kubernetes:** The MCP server sends `Impersonate-User: system:serviceaccount:<ns>:test-ac-<userid>-job`, so Kubernetes RBAC for that user decides what is visible. On top of RBAC, the tools filter to the user's own objects (the pod's SA matches, or an owner label matches; see `OWNERSHIP_MODE`).
4. **Only namespaced Roles/RoleBindings are used. No ClusterRoles.** The MCP SA gets `impersonate` on `serviceaccounts`, limited by `resourceNames` to exactly the users' SAs.
5. **GCS** reads are limited to `GCS_ALLOWED_PREFIXES` (supports `{userid}`). Secrets in env vars are redacted. The JupyterHub tools only ever address the caller's own server.

## Deploy (manifests only, no kubectl)

1. **Images:** build `mcp_server/Dockerfile` and `web/Dockerfile` (for example with Cloud Build), then push them to Artifact Registry.
2. **Google IAM (one-time, by the GCP admin; or use Config Connector manifests):**
   * `gke-ops-mcp@PROJECT` Google SA: `roles/storage.objectViewer` on the event-log/code buckets, `roles/logging.viewer` on the project (only for historical logs). Bind it to KSA `gke-ops/gke-ops-mcp` with `roles/iam.workloadIdentityUser`.
   * Only if `LLM_PROVIDER=vertex`: a `gke-ops-web@PROJECT` Google SA with `roles/aiplatform.user`, bound to KSA `gke-ops/gke-ops-web`.
3. **Keycloak:** create a confidential OIDC client `gke-ops-assistant` with standard flow and redirect URI `https://<host>/oauth2/callback`. Add a "groups" mapper if you want `--allowed-group`.
4. **Secrets:** fill `deploy/00-namespace-and-secrets.example.yaml` (preferably through External Secrets / Secret Manager CSI). Skip the Namespace object if `gke-ops` already exists.
5. **RBAC:** list user ids in `users.txt`, then:
   ```bash
   python deploy/render_rbac.py --namespaces team-a,team-b,jhub --users users.txt --ops-namespace gke-ops
   ```
   This writes `deploy/rbac/<ns>.yaml` for each namespace. Each file has the impersonation Role plus an optional `gke-ops-user-read` Role for the user SAs. Leave that Role out if the SAs can already read their pods, logs, events, jobs, quotas and `metrics.k8s.io` pods. Add `--write-actions` if you enable actions. Re-run it when users join.
6. **Edit and commit** `deploy/10-mcp-server.yaml` and `deploy/20-web-ui.yaml`. Set namespaces, buckets, `PROJECT`, Keycloak host/realm and the hostname. Your GitOps pipeline (Argo CD / Config Sync) applies them.

### Main settings (MCP ConfigMap)

| Variable | Meaning |
|---|---|
| `WATCHED_NAMESPACES`, `JUPYTERHUB_NAMESPACE` | Namespaces the assistant serves. A Role can't list namespaces, so they are listed here. |
| `USER_SA_TEMPLATE` | `test-ac-{userid}-job` |
| `USER_SA_NAMESPACE` | Empty means the SA is assumed to be in the namespace being queried. Set it if all user SAs live in one namespace. |
| `OWNERSHIP_MODE` | `any` (SA or label), `serviceaccount`, `labels`, `none` (RBAC only) |
| `OWNER_LABEL_KEYS` | Labels that hold the user id (also matches JupyterHub's `hub.jupyter.org/username`) |
| `GCS_ALLOWED_PREFIXES`, `DEFAULT_SPARK_EVENTLOG_DIR` | Where Spark event logs and scripts live |
| `CLOUD_LOGGING_ENABLED`, `GCP_PROJECT`, `GKE_CLUSTER_NAME` | Logs of deleted pods |
| `JUPYTERHUB_URL` + secret `JUPYTERHUB_API_TOKEN` | Enables `read_notebook`. The hub service needs the scopes `access:servers` and `read:users:name`. |
| `ENABLE_WRITE_TOOLS` | Trigger/suspend CronJobs, delete pods |

Web settings: `LLM_PROVIDER` (`anthropic` or `vertex`), `LLM_MODEL`, `USERID_REGEX` (Keycloak username → SA id; default strips `@domain`), `CHATS_PER_MINUTE`, `MAX_TOOL_ROUNDS`.

**Spark event logs:** plain or zstd-compressed (`spark.eventLog.compression.codec=zstd`); rolling logs (`eventlog_v2_*`) are supported. lz4/snappy are not supported, so switch to zstd or `spark.eventLog.compress=false`.

## Try it inside your JupyterHub notebook

You need only `mcp_server/`, `web/` and `dev/jupyterhub/run.sh` (clone the repo into your Jupyter home). Python 3.11+ and `jupyter-server-proxy` are required.

```bash
cd gke-ops-agent
export WATCHED_NAMESPACES=team-a,team-b        # namespaces your jobs run in
export ANTHROPIC_API_KEY=sk-ant-...             # optional: only the chat needs it
bash dev/jupyterhub/run.sh start                # installs packages, starts both servers
```

Then open `https://<your-jupyterhub>/user/<you>/proxy/8000/` (with the trailing slash). In this mode the MCP server uses the notebook pod's own service-account token, without impersonation and without Keycloak. `run.sh status`, `run.sh logs` and `run.sh stop` manage it.

## Run locally / test

```bash
pip install -r mcp_server/requirements.txt pytest
python -m pytest tests            # 17 tests: unit + end-to-end through UI → MCP → fake K8s/GCS/Claude
python tests/run_demo.py          # full UI at http://127.0.0.1:8000 against a fake cluster
DEMO_ANTHROPIC_API_KEY=sk-ant-... python tests/run_demo.py   # same, with a real Claude model
```

To use the MCP server from VS Code or Claude Desktop during development, run it with `MCP_ALLOW_DEBUG_USER=true` and send the header `X-Debug-User: <id>`. **Never enable this in the cluster.**

## Layout

```
mcp_server/gke_ops_mcp/
  server.py     tools, prompts, HTTP app
  k8s.py        async K8s REST client with impersonation + clear 403 explanations
  analysis.py   quantities, ownership, pod/job failure classification, log error signatures
  spark.py      streaming Spark event-log parser + tuning hints
  gcp.py        GCS / Cloud Logging over REST with Workload Identity
  jupyter.py    notebook reading via JupyterHub API
  identity.py   JWT verification
web/app/
  main.py       routes: /api/me, /api/overview, /api/chat (SSE)
  agent.py      Claude tool loop over MCP
  llm.py        Anthropic or Vertex AI
  static/       dashboard + chat (no external CDN)
deploy/         manifests + RBAC generator
tests/          fakes, unit and e2e tests, local demo
dev/jupyterhub/ start script for testing inside a notebook pod
```
