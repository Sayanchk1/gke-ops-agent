#!/usr/bin/env bash
# Run the MCP server and web UI inside your own JupyterHub notebook pod, for testing.
#
#   bash dev/jupyterhub/run.sh start     # install deps (first time) and start both
#   bash dev/jupyterhub/run.sh status    # health checks + the URL to open
#   bash dev/jupyterhub/run.sh logs      # follow both logs
#   bash dev/jupyterhub/run.sh stop
#
# In this mode the MCP server uses the notebook pod's own service account token
# (no impersonation), so it sees exactly what your notebook can see. No Keycloak:
# JupyterHub has already logged you in, and the UI is reached through
# jupyter-server-proxy at  <hub>/user/<you>/proxy/8000/
#
# Override any setting by exporting it before running, e.g.
#   export WATCHED_NAMESPACES=team-a,team-b
#   export ANTHROPIC_API_KEY=sk-ant-...          # needed for the chat, not the dashboard
#   export GCS_ALLOWED_PREFIXES=gs://my-spark-logs/

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUN_DIR="${RUN_DIR:-$HOME/.gke-ops-dev}"
mkdir -p "$RUN_DIR"
SA_DIR=/var/run/secrets/kubernetes.io/serviceaccount

MCP_PORT="${MCP_PORT:-8080}"
WEB_PORT="${WEB_PORT:-8000}"

# ---- settings (defaults suit a notebook pod) --------------------------------
POD_NS="$(cat "$SA_DIR/namespace" 2>/dev/null || echo "")"
export USERID="${USERID:-$(echo "${JUPYTERHUB_USER:-${USER:-$(id -un)}}" | tr '[:upper:]' '[:lower:]')}"
export WATCHED_NAMESPACES="${WATCHED_NAMESPACES:-$POD_NS}"
export JUPYTERHUB_NAMESPACE="${JUPYTERHUB_NAMESPACE:-}"
export IMPERSONATE_USER_SA="${IMPERSONATE_USER_SA:-false}"   # act as this pod's own SA
export OWNERSHIP_MODE="${OWNERSHIP_MODE:-any}"
DEFAULT_SA_TEMPLATE='test-ac-{userid}-job'   # kept separate: braces inside a :- default break bash
export USER_SA_TEMPLATE="${USER_SA_TEMPLATE:-$DEFAULT_SA_TEMPLATE}"
export ENABLE_WRITE_TOOLS="${ENABLE_WRITE_TOOLS:-false}"
export GCS_ALLOWED_PREFIXES="${GCS_ALLOWED_PREFIXES:-}"
export DEFAULT_SPARK_EVENTLOG_DIR="${DEFAULT_SPARK_EVENTLOG_DIR:-}"
export CLOUD_LOGGING_ENABLED="${CLOUD_LOGGING_ENABLED:-false}"
export LLM_PROVIDER="${LLM_PROVIDER:-anthropic}"
export LLM_MODEL="${LLM_MODEL:-claude-sonnet-5-5}"
export MCP_URL="http://127.0.0.1:${MCP_PORT}/mcp"
export DEV_USER="$USERID"                 # web UI trusts this instead of oauth2-proxy
# Notebook tools need a hub service token; keep them off for this test.
unset JUPYTERHUB_URL
SECRET_FILE="$RUN_DIR/mcp_auth_secret"
[ -s "$SECRET_FILE" ] || python3 -c "import secrets;print(secrets.token_urlsafe(48))" > "$SECRET_FILE"
export MCP_AUTH_SECRET="$(cat "$SECRET_FILE")"

need_python() {
  python3 - <<'EOF' || { echo "Python 3.11+ is required (found $(python3 --version))."; exit 1; }
import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)
EOF
}

install_deps() {
  if python3 -c "import mcp.server.mcpserver, jwt, uvicorn" 2>/dev/null; then return; fi
  echo "Installing Python packages (user site)..."
  python3 -m pip install --user --quiet -r "$ROOT/mcp_server/requirements.txt" -r "$ROOT/web/requirements.txt"
}

check_cluster_access() {
  if [ ! -s "$SA_DIR/token" ]; then
    echo "No service account token in this pod ($SA_DIR/token)."
    echo "Ask the platform team to enable automountServiceAccountToken for notebook pods,"
    echo "or export K8S_TOKEN=<a token for test-ac-${USERID}-job> before starting."
    [ -n "${K8S_TOKEN:-}" ] || exit 1
  fi
  local token; token="${K8S_TOKEN:-$(cat "$SA_DIR/token")}"
  local who
  who="$(curl -s --cacert "$SA_DIR/ca.crt" -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
        -d '{"apiVersion":"authentication.k8s.io/v1","kind":"SelfSubjectReview"}' \
        https://kubernetes.default.svc/apis/authentication.k8s.io/v1/selfsubjectreviews \
        | python3 -c "import sys,json;print(json.load(sys.stdin)['status']['userInfo']['username'])" 2>/dev/null || true)"
  echo "Kubernetes identity : ${who:-unknown (SelfSubjectReview not available)}"
  echo "Namespaces          : ${WATCHED_NAMESPACES:-<none - export WATCHED_NAMESPACES>}"
  echo "User id             : $USERID"
  if [[ -n "$who" && "$who" != *"test-ac-${USERID}-job"* ]]; then
    echo "NOTE: this pod is not running as test-ac-${USERID}-job, so you will see what '$who' can see."
    echo "      Set OWNERSHIP_MODE=none if your pods don't carry your SA name or a user label."
  fi
}

launch() {  # name dir command... : run detached, log to $RUN_DIR/<name>.log
  local name="$1" dir="$2"; shift 2
  ( cd "$dir" && exec nohup "$@" > "$RUN_DIR/$name.log" 2>&1 < /dev/null ) &
  echo $! > "$RUN_DIR/$name.pid"
}

start() {
  need_python
  install_deps
  check_cluster_access
  stop quiet
  launch mcp "$ROOT/mcp_server" python3 -c \
    "import uvicorn; from gke_ops_mcp.server import create_app; uvicorn.run(create_app(), host='127.0.0.1', port=$MCP_PORT)"
  sleep 2
  launch web "$ROOT/web" env HOST=127.0.0.1 PORT="$WEB_PORT" python3 -m app.main
  sleep 2
  status
}

stop() {
  for svc in web mcp; do
    if [ -f "$RUN_DIR/$svc.pid" ]; then
      kill "$(cat "$RUN_DIR/$svc.pid")" 2>/dev/null || true
      rm -f "$RUN_DIR/$svc.pid"
    fi
  done
  [ "${1:-}" = quiet ] || echo "Stopped."
}

status() {
  local ok=1
  curl -sf "http://127.0.0.1:${MCP_PORT}/healthz" >/dev/null && echo "MCP server : running on 127.0.0.1:${MCP_PORT}" \
    || { echo "MCP server : NOT running - see $RUN_DIR/mcp.log"; ok=0; }
  curl -sf "http://127.0.0.1:${WEB_PORT}/healthz" >/dev/null && echo "Web UI     : running on 127.0.0.1:${WEB_PORT}" \
    || { echo "Web UI     : NOT running - see $RUN_DIR/web.log"; ok=0; }
  if [ "$ok" = 1 ]; then
    echo
    echo "Open in your browser (keep the trailing slash):"
    echo "  <your-jupyterhub-url>${JUPYTERHUB_SERVICE_PREFIX:-/user/$USERID/}proxy/${WEB_PORT}/"
    [ -n "${ANTHROPIC_API_KEY:-}" ] || [ "$LLM_PROVIDER" != anthropic ] || \
      echo "(Dashboard works now. For the chat, export ANTHROPIC_API_KEY and run start again.)"
  fi
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  logs) tail -n 50 -f "$RUN_DIR/mcp.log" "$RUN_DIR/web.log" ;;
  *) echo "usage: $0 start|stop|status|logs"; exit 2 ;;
esac
