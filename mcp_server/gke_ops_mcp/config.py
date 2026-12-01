"""Runtime configuration, read once from environment variables.

Every setting has a safe default so the server starts in-cluster with only
MCP_AUTH_SECRET and WATCHED_NAMESPACES set.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _env_bool(name: str, default: bool = False) -> bool:
    raw = _env(name)
    if not raw:
        return default
    return raw.lower() in {"1", "true", "yes", "on"}


def _env_list(name: str, default: str = "") -> list[str]:
    return [item.strip() for item in _env(name, default).split(",") if item.strip()]


@dataclass(frozen=True)
class Settings:
    # --- Auth between the web UI and this server -------------------------
    # HS256 secret shared with the web UI backend. The UI signs a short-lived
    # JWT whose `sub` is the Keycloak user id; this server trusts nothing else.
    auth_secret: str = field(default_factory=lambda: _env("MCP_AUTH_SECRET"))
    auth_audience: str = field(default_factory=lambda: _env("MCP_AUTH_AUDIENCE", "gke-ops-mcp"))
    # Only for local development: accept a plain X-Debug-User header.
    allow_debug_user: bool = field(default_factory=lambda: _env_bool("MCP_ALLOW_DEBUG_USER"))

    # --- Kubernetes API ----------------------------------------------------
    k8s_api: str = field(default_factory=lambda: _env("K8S_API_URL", "https://kubernetes.default.svc"))
    k8s_token_file: str = field(
        default_factory=lambda: _env("K8S_TOKEN_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/token")
    )
    k8s_token: str = field(default_factory=lambda: _env("K8S_TOKEN"))  # dev override
    k8s_ca_file: str = field(
        default_factory=lambda: _env("K8S_CA_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
    )
    k8s_verify_tls: bool = field(default_factory=lambda: _env_bool("K8S_VERIFY_TLS", True))

    # Act as the user's own service account (recommended). When false the
    # server uses its own identity - only for local development.
    impersonate: bool = field(default_factory=lambda: _env_bool("IMPERSONATE_USER_SA", True))
    # Name of each user's existing service account; {userid} is substituted.
    user_sa_template: str = field(default_factory=lambda: _env("USER_SA_TEMPLATE", "test-ac-{userid}-job"))
    # Namespace the user SA lives in. Empty = the namespace being queried
    # (i.e. every user has test-ac-<id>-job in each namespace they use).
    user_sa_namespace: str = field(default_factory=lambda: _env("USER_SA_NAMESPACE"))

    # Namespaces users run jobs in. Needed because a Role cannot list namespaces.
    namespaces: list[str] = field(default_factory=lambda: _env_list("WATCHED_NAMESPACES"))
    # Namespace where JupyterHub single-user notebook pods run (optional).
    jupyterhub_namespace: str = field(default_factory=lambda: _env("JUPYTERHUB_NAMESPACE"))

    # How to decide that a pod/cronjob belongs to the user, on top of RBAC:
    #   serviceaccount -> pod runs as the user's SA
    #   labels         -> one of OWNER_LABEL_KEYS equals the user id
    #   any            -> either of the above (default)
    #   none           -> trust RBAC alone (show everything the SA can read)
    ownership_mode: str = field(default_factory=lambda: _env("OWNERSHIP_MODE", "any"))
    owner_label_keys: list[str] = field(
        default_factory=lambda: _env_list("OWNER_LABEL_KEYS", "user,owner,userid,hub.jupyter.org/username")
    )

    # --- Google Cloud ------------------------------------------------------
    # gs:// prefixes a user may read (Spark event logs, scripts). {userid} is
    # substituted. Empty list disables GCS tools.
    gcs_allowed_prefixes: list[str] = field(default_factory=lambda: _env_list("GCS_ALLOWED_PREFIXES"))
    gcs_max_read_bytes: int = field(default_factory=lambda: int(_env("GCS_MAX_READ_BYTES", "200000")))
    spark_eventlog_max_bytes: int = field(
        default_factory=lambda: int(_env("SPARK_EVENTLOG_MAX_BYTES", str(1024 * 1024 * 1024)))
    )
    # Default spark.eventLog.dir if a job does not set one.
    default_spark_eventlog_dir: str = field(default_factory=lambda: _env("DEFAULT_SPARK_EVENTLOG_DIR"))
    # Enables Cloud Logging search for pods that are already deleted.
    gcp_project: str = field(default_factory=lambda: _env("GCP_PROJECT"))
    gke_cluster_name: str = field(default_factory=lambda: _env("GKE_CLUSTER_NAME"))
    cloud_logging_enabled: bool = field(default_factory=lambda: _env_bool("CLOUD_LOGGING_ENABLED"))
    # Dev override instead of the metadata server.
    gcp_access_token: str = field(default_factory=lambda: _env("GCP_ACCESS_TOKEN"))
    gcs_api: str = field(default_factory=lambda: _env("GCS_API_URL", "https://storage.googleapis.com"))
    logging_api: str = field(default_factory=lambda: _env("LOGGING_API_URL", "https://logging.googleapis.com"))

    # --- JupyterHub (optional: read notebooks) -----------------------------
    jupyterhub_url: str = field(default_factory=lambda: _env("JUPYTERHUB_URL").rstrip("/"))
    jupyterhub_api_token: str = field(default_factory=lambda: _env("JUPYTERHUB_API_TOKEN"))
    jupyterhub_username_template: str = field(
        default_factory=lambda: _env("JUPYTERHUB_USERNAME_TEMPLATE", "{userid}")
    )

    # --- Behaviour ---------------------------------------------------------
    enable_write_tools: bool = field(default_factory=lambda: _env_bool("ENABLE_WRITE_TOOLS"))
    max_log_lines: int = field(default_factory=lambda: int(_env("MAX_LOG_LINES", "2000")))
    userid_pattern: str = field(default_factory=lambda: _env("USERID_PATTERN", r"^[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?$"))

    def user_sa_name(self, userid: str) -> str:
        return self.user_sa_template.format(userid=userid)

    def user_sa_namespace_for(self, namespace: str) -> str:
        return self.user_sa_namespace or namespace

    def user_sa_username(self, userid: str, namespace: str) -> str:
        return f"system:serviceaccount:{self.user_sa_namespace_for(namespace)}:{self.user_sa_name(userid)}"

    def gcs_prefixes_for(self, userid: str) -> list[str]:
        return [p.format(userid=userid) for p in self.gcs_allowed_prefixes]

    def valid_userid(self, userid: str) -> bool:
        return bool(re.match(self.userid_pattern, userid or ""))

    def all_namespaces(self) -> list[str]:
        ns = list(self.namespaces)
        if self.jupyterhub_namespace and self.jupyterhub_namespace not in ns:
            ns.append(self.jupyterhub_namespace)
        return ns


settings = Settings()


def reload_settings() -> Settings:
    """Re-read the environment (used by tests)."""
    global settings
    settings = Settings()
    return settings
