from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _bool(name: str, default: bool = False) -> bool:
    v = _env(name)
    return default if not v else v.lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class WebSettings:
    # Identity: oauth2-proxy (Keycloak) in front of this app sets these headers.
    # The app listens on 127.0.0.1 inside the pod, so only the proxy can reach it.
    user_header: str = field(default_factory=lambda: _env("USER_HEADER", "X-Forwarded-Preferred-Username"))
    email_header: str = field(default_factory=lambda: _env("EMAIL_HEADER", "X-Forwarded-Email"))
    groups_header: str = field(default_factory=lambda: _env("GROUPS_HEADER", "X-Forwarded-Groups"))
    # Optional regex with one group to turn the Keycloak username into the SA userid.
    userid_regex: str = field(default_factory=lambda: _env("USERID_REGEX", r"^([^@]+)"))
    required_group: str = field(default_factory=lambda: _env("REQUIRED_GROUP"))
    dev_user: str = field(default_factory=lambda: _env("DEV_USER"))  # local only

    # MCP server
    mcp_url: str = field(default_factory=lambda: _env("MCP_URL", "http://gke-ops-mcp:8080/mcp"))
    mcp_auth_secret: str = field(default_factory=lambda: _env("MCP_AUTH_SECRET"))
    mcp_auth_audience: str = field(default_factory=lambda: _env("MCP_AUTH_AUDIENCE", "gke-ops-mcp"))
    namespaces: list[str] = field(default_factory=lambda: [n.strip() for n in _env("WATCHED_NAMESPACES").split(",") if n.strip()])

    # LLM: "anthropic" (API key) or "vertex" (Claude on Vertex AI via Workload Identity)
    llm_provider: str = field(default_factory=lambda: _env("LLM_PROVIDER", "anthropic"))
    llm_model: str = field(default_factory=lambda: _env("LLM_MODEL", "claude-sonnet-5-5"))
    anthropic_api_key: str = field(default_factory=lambda: _env("ANTHROPIC_API_KEY"))
    anthropic_base_url: str = field(default_factory=lambda: _env("ANTHROPIC_BASE_URL", "https://api.anthropic.com"))
    vertex_project: str = field(default_factory=lambda: _env("VERTEX_PROJECT"))
    vertex_region: str = field(default_factory=lambda: _env("VERTEX_REGION", "global"))
    vertex_base_url: str = field(default_factory=lambda: _env("VERTEX_BASE_URL"))
    gcp_access_token: str = field(default_factory=lambda: _env("GCP_ACCESS_TOKEN"))  # dev override
    max_tokens: int = field(default_factory=lambda: int(_env("LLM_MAX_TOKENS", "4096")))
    max_tool_rounds: int = field(default_factory=lambda: int(_env("MAX_TOOL_ROUNDS", "12")))
    tool_result_chars: int = field(default_factory=lambda: int(_env("TOOL_RESULT_CHARS", "24000")))

    # Abuse protection (per user, per replica)
    chats_per_minute: int = field(default_factory=lambda: int(_env("CHATS_PER_MINUTE", "10")))
    max_attachment_chars: int = field(default_factory=lambda: int(_env("MAX_ATTACHMENT_CHARS", "150000")))
    app_title: str = field(default_factory=lambda: _env("APP_TITLE", "GKE Job Assistant"))


settings = WebSettings()


def reload() -> WebSettings:
    global settings
    settings = WebSettings()
    return settings
