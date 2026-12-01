"""The chat agent: Claude + the user's MCP tools, streamed as events."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from . import llm, mcp_bridge
from . import settings as cfg

SYSTEM_PROMPT = """\
You are the GKE Job Assistant for a data platform. Users run Spark and Python jobs \
from JupyterHub notebooks and as Kubernetes CronJobs on GKE, in several namespaces.

You are talking to user `{userid}`. Every tool runs as their own Kubernetes service \
account and only returns their workloads. Namespaces: {namespaces}. The user is \
currently looking at namespace `{namespace}`. Current time: {now} UTC.

How to work:
- Check real state with the tools before answering questions about jobs, pods, \
capacity, logs or failures. Don't guess. Prefer diagnose_pod / diagnose_job for \
"why did X fail"; use spark_app_summary for Spark stage/task detail; \
get_workload_code or read_notebook to look at the code that ran.
- When the user pastes or attaches code, review it for real problems (Spark \
anti-patterns like collect()/toPandas() on big data, missing partitioning, UDF \
overhead, driver-side loops, memory settings, hard-coded paths, retries) and relate \
it to any failure you found.
- Give the root cause first, in one or two sentences, then the evidence (the \
exact error line, event, or metric), then the fix as a concrete change: a YAML \
snippet for resources, a spark conf line, or a code diff.
- Quote sizes with units (e.g. 4Gi, 500m CPU). Keep answers short and scannable; \
use markdown tables for lists of jobs/pods.
- Never reveal or guess other users' data. If a tool says something is forbidden \
or not theirs, say so plainly.
- Actions that change the cluster (trigger, suspend, delete) need the user's \
explicit "yes" in this chat before you call the tool with confirm=true.
"""


def _clean_history(messages: list[dict], attachments: list[dict]) -> list[dict]:
    """Browser sends [{role, content: str}]; make it a valid alternating Claude history."""
    s = cfg.settings
    out: list[dict] = []
    for m in messages[-24:]:
        role = m.get("role")
        content = str(m.get("content") or "")[:20000]
        if role not in ("user", "assistant") or not content.strip():
            continue
        if out and out[-1]["role"] == role:
            out[-1]["content"] += "\n\n" + content
        else:
            out.append({"role": role, "content": content})
    while out and out[0]["role"] != "user":
        out.pop(0)
    if not out or out[-1]["role"] != "user":
        raise ValueError("last message must be from the user")

    if attachments:
        budget = s.max_attachment_chars
        blocks = []
        for a in attachments[:10]:
            text = str(a.get("content") or "")[:budget]
            budget -= len(text)
            name = str(a.get("name") or "file")[:120]
            blocks.append(f"<attached_file name=\"{name}\">\n{text}\n</attached_file>")
            if budget <= 0:
                break
        out[-1]["content"] = out[-1]["content"] + "\n\n" + "\n\n".join(blocks)
    return out


def _preview(text: str, n: int = 240) -> str:
    try:
        data = json.loads(text)
        if isinstance(data, dict):
            keys = ", ".join(list(data.keys())[:6])
            return f"{{{keys}}}"
    except ValueError:
        pass
    return text[:n]


async def run(userid: str, namespace: str, messages: list[dict], attachments: list[dict]) -> AsyncIterator[dict[str, Any]]:
    s = cfg.settings
    history = _clean_history(messages, attachments)
    system = [{
        "type": "text",
        "text": SYSTEM_PROMPT.format(userid=userid, namespaces=", ".join(s.namespaces) or "(see whoami)",
                                     namespace=namespace or "(none selected)", now=datetime.now(UTC).strftime("%Y-%m-%d %H:%M")),
    }]

    async with mcp_bridge.session(userid) as mcp:
        tools = await mcp.tools()
        if tools:
            tools = [*tools[:-1], {**tools[-1], "cache_control": {"type": "ephemeral"}}]  # cache the big tool block
        usage = {"input_tokens": 0, "output_tokens": 0}

        for round_no in range(s.max_tool_rounds + 1):
            final_round = round_no == s.max_tool_rounds
            if final_round:  # out of budget: force an answer from what we have
                history[-1]["content"].append({"type": "text", "text": "Tool budget reached. Answer now with what you found, and say what is still unknown."})
            yield {"type": "status", "text": "Thinking…"}
            resp = await llm.create_message(system, history, tools, tool_choice={"type": "none"} if final_round else None)
            for key in usage:
                usage[key] += (resp.get("usage") or {}).get(key, 0)
            content = resp.get("content") or []
            history.append({"role": "assistant", "content": content})

            text = "".join(b.get("text", "") for b in content if b.get("type") == "text").strip()
            tool_uses = [b for b in content if b.get("type") == "tool_use"]
            if text and tool_uses:
                yield {"type": "thought", "text": text}
            if not tool_uses:
                yield {"type": "text", "text": text or "(no answer)"}
                yield {"type": "done", "usage": usage}
                return

            results = []
            for tu in tool_uses:
                yield {"type": "tool", "id": tu["id"], "name": tu["name"], "args": tu.get("input") or {}}
                out, is_error = await mcp.call(tu["name"], tu.get("input") or {})
                if len(out) > s.tool_result_chars:
                    out = out[: s.tool_result_chars] + f"\n...[truncated {len(out) - s.tool_result_chars} chars - narrow the query]"
                yield {"type": "tool_done", "id": tu["id"], "ok": not is_error, "preview": _preview(out) if not is_error else out[:300]}
                results.append({"type": "tool_result", "tool_use_id": tu["id"], "content": out, "is_error": is_error})
            history.append({"role": "user", "content": results})
