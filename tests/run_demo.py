"""Run the whole stack locally against fake K8s/GCS/Claude: python tests/run_demo.py
Then open http://127.0.0.1:8000 (signed in as DEV_USER=sayan)."""

import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "mcp_server"), str(ROOT / "web"), str(ROOT / "tests")]

from conftest import ServerThread  # noqa: E402  (sets test env; overridden below)

os.environ.update({
    "MCP_AUTH_SECRET": "local-demo-secret-0123456789abcdef0123",
    "WATCHED_NAMESPACES": "team-a,team-b",
    "K8S_API_URL": "http://127.0.0.1:18001", "K8S_TOKEN": "x", "K8S_VERIFY_TLS": "false",
    "GCS_ALLOWED_PREFIXES": "gs://spark-logs/", "GCS_API_URL": "http://127.0.0.1:18002", "GCP_ACCESS_TOKEN": "x",
    # Set DEMO_ANTHROPIC_API_KEY to try a real Claude model against the fake cluster.
    "ANTHROPIC_BASE_URL": "https://api.anthropic.com" if os.environ.get("DEMO_ANTHROPIC_API_KEY") else "http://127.0.0.1:18003",
    "ANTHROPIC_API_KEY": os.environ.get("DEMO_ANTHROPIC_API_KEY", "fake"),
    "MCP_URL": "http://127.0.0.1:18080/mcp", "DEV_USER": "sayan", "ENABLE_WRITE_TOOLS": "true",
})

import fakes  # noqa: E402
from gke_ops_mcp.server import create_app as create_mcp  # noqa: E402
from app.main import create_app as create_web  # noqa: E402

if __name__ == "__main__":
    servers = [ServerThread(fakes.k8s_app(), 18001), ServerThread(fakes.gcs_app(), 18002), ServerThread(create_mcp(), 18080),
               ServerThread(create_web(), 8000)]
    if "127.0.0.1:18003" in os.environ["ANTHROPIC_BASE_URL"]:
        servers.append(ServerThread(fakes.llm_app(), 18003))
    for s in servers:
        s.start()
    for s in servers:
        s.wait()
    print("Demo running at http://127.0.0.1:8000  (Ctrl-C to stop)")
    while True:
        time.sleep(3600)
