import os
import socket
import sys
import threading
import time
from pathlib import Path

import pytest
import uvicorn

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "mcp_server"), str(ROOT / "web"), str(ROOT / "tests")]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


PORTS = {name: free_port() for name in ("k8s", "gcs", "llm", "mcp", "web")}

os.environ.update({
    "MCP_AUTH_SECRET": "test-secret-please-change-0123456789abcdef",
    "WATCHED_NAMESPACES": "team-a,team-b",
    "K8S_API_URL": f"http://127.0.0.1:{PORTS['k8s']}",
    "K8S_TOKEN": "server-token",
    "K8S_VERIFY_TLS": "false",
    "GCS_ALLOWED_PREFIXES": "gs://spark-logs/,gs://user-code/{userid}/",
    "GCS_API_URL": f"http://127.0.0.1:{PORTS['gcs']}",
    "GCP_ACCESS_TOKEN": "fake",
    "ENABLE_WRITE_TOOLS": "true",
    "MCP_URL": f"http://127.0.0.1:{PORTS['mcp']}/mcp",
    "LLM_PROVIDER": "anthropic",
    "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{PORTS['llm']}",
    "ANTHROPIC_API_KEY": "fake",
    "DEV_USER": "",
})


class ServerThread(threading.Thread):
    def __init__(self, app, port):
        super().__init__(daemon=True)
        self.server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", lifespan="on"))

    def run(self):
        self.server.run()

    def wait(self):
        for _ in range(100):
            if self.server.started:
                return
            time.sleep(0.05)
        raise RuntimeError("server did not start")


@pytest.fixture(scope="session")
def stack():
    import fakes
    from gke_ops_mcp.server import create_app as create_mcp
    from app.main import create_app as create_web

    seen_headers, llm_calls = [], []
    threads = [
        ServerThread(fakes.k8s_app(seen_headers), PORTS["k8s"]),
        ServerThread(fakes.gcs_app(), PORTS["gcs"]),
        ServerThread(fakes.llm_app(llm_calls), PORTS["llm"]),
        ServerThread(create_mcp(), PORTS["mcp"]),
        ServerThread(create_web(), PORTS["web"]),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.wait()
    yield {"ports": PORTS, "k8s_headers": seen_headers, "llm_calls": llm_calls}
    for t in threads:
        t.server.should_exit = True
