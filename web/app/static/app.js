(function () {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const state = { me: null, ns: "", history: [], attachments: [], busy: false };

  const SUGGESTIONS = [
    "Why did my last failed job fail?",
    "How much CPU and memory is left in this namespace?",
    "Am I over-requesting resources? Suggest better requests.",
    "Show my CronJobs that failed in the last runs",
    "Summarize my latest Spark application from its event log",
  ];

  const store = {
    get(k) { try { return localStorage.getItem(k); } catch (_) { return null; } },
    set(k, v) { try { localStorage.setItem(k, v); } catch (_) { /* storage unavailable */ } },
  };

  function el(tag, attrs, ...children) {
    const n = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (k === "class") n.className = v;
      else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
      else if (v !== undefined && v !== null) n.setAttribute(k, v);
    }
    for (const c of children.flat()) {
      if (c === null || c === undefined || c === false) continue;
      n.append(c instanceof Node ? c : document.createTextNode(String(c)));
    }
    return n;
  }

  async function api(path, opts) {
    const r = await fetch(path, Object.assign({ credentials: "same-origin" }, opts || {}));
    if (r.status === 401) {
      const body = await r.json().catch(() => ({}));
      throw new Error(body.error || "Your session expired - reload the page to sign in again.");
    }
    if (!r.ok) {
      const body = await r.json().catch(() => ({}));
      throw new Error(body.error || r.statusText);
    }
    return r.json();
  }

  function banner(text) {
    const b = $("banner");
    b.hidden = !text;
    b.textContent = text || "";
  }

  // ------------------------------------------------------------------ dashboard
  function statusClass(s) {
    s = String(s || "");
    if (/Succeeded|Running|Complete|^OK$/i.test(s)) return "ok";
    if (/Pending|ContainerCreating|Terminating|Suspended|never ran/i.test(s)) return "warn";
    if (/Fail|Error|OOM|BackOff|Evicted|Unknown|Crash|Killed/i.test(s)) return "bad";
    return "info";
  }

  function meter(label, usedPct, rightText, actualPct) {
    const p = Math.max(0, Math.min(100, usedPct || 0));
    const cls = p >= 90 ? "bad" : p >= 75 ? "warn" : "";  // high = little headroom
    const bar = el("div", { class: "bar " + cls }, el("span", { style: "width:" + p + "%" }));
    if (actualPct !== undefined && actualPct !== null) {
      bar.append(el("div", { class: "actual", style: "width:" + Math.max(0, Math.min(100, actualPct)) + "%" }));
    }
    return el("div", { class: "meter" },
      el("div", { class: "label" }, el("b", {}, label), el("span", { class: "left" }, rightText)), bar);
  }

  function renderCapacity(cap) {
    const box = $("capacity");
    box.replaceChildren();
    if (cap.error) { box.append(el("p", { class: "muted" }, cap.error)); return; }
    const rows = (cap.quotas || []).flatMap((q) => q.resources || []);
    const pick = (keys) => rows.find((r) => keys.includes(r.resource));
    const wanted = [
      ["CPU (requests)", ["requests.cpu", "cpu"]],
      ["Memory (requests)", ["requests.memory", "memory"]],
      ["CPU (limits)", ["limits.cpu"]],
      ["Memory (limits)", ["limits.memory"]],
      ["GPUs", ["requests.nvidia.com/gpu"]],
      ["Pods", ["pods", "count/pods"]],
    ];
    let shown = 0;
    for (const [label, keys] of wanted) {
      const r = pick(keys);
      if (!r) continue;
      shown++;
      box.append(meter(label, r.used_pct, r.left + " left of " + r.hard));
    }
    if (!shown) box.append(el("p", { class: "muted" }, cap.note || "No ResourceQuota on this namespace."));
    const live = cap.live_usage;
    $("cap-sub").textContent = live ? "live: " + live.cpu_in_use + " CPU · " + live.memory_in_use : "";
  }

  function renderUsage(u) {
    const box = $("usage");
    box.replaceChildren();
    if (!u || u.error) { box.append(el("p", { class: "muted" }, (u && u.error) || "No data")); return; }
    const t = u.totals, raw = t.raw;
    if (!u.pods.length) { box.append(el("p", { class: "muted" }, "You have no running pods in this namespace.")); return; }
    const effPct = (use, req) => (req ? Math.round((100 * use) / req) : 0);
    const cpuEff = effPct(raw.cpu_use, raw.cpu_req), memEff = effPct(raw.mem_use, raw.mem_req);
    box.append(
      meter("CPU", cpuEff, t.cpu.actual + " used of " + t.cpu.requested + " requested (" + cpuEff + "%)"),
      meter("Memory", memEff, t.memory.actual + " used of " + t.memory.requested + " requested (" + memEff + "%)"),
      el("p", { class: "muted", style: "margin:4px 0 0" }, "Bar = how much of what you requested you actually use. Low means you can request less."),
    );
    const share = Object.entries(u.share_of_quota || {}).map(([k, v]) => k + ": " + v).join(" · ");
    if (share) box.append(el("p", { class: "muted", style: "margin:8px 0 0" }, "Your share - " + share));
    if ((u.flags || []).length) box.append(el("ul", { class: "flags" }, u.flags.slice(0, 4).map((f) => el("li", {}, f))));
  }

  function renderCronjobs(list) {
    const box = $("cronjobs");
    box.replaceChildren();
    if (!Array.isArray(list)) { box.append(el("p", { class: "muted" }, (list && list.error) || "No data")); return; }
    $("cj-sub").textContent = list.length ? list.filter((c) => c.last_run_state === "Failed").length + " failing of " + list.length : "";
    if (!list.length) { box.append(el("p", { class: "muted" }, "No CronJobs of yours in this namespace.")); return; }
    const rows = list.map((c) => {
      const state = c.suspended ? "Suspended" : c.last_run_state;
      const runs = (c.recent_runs || []).slice().reverse().map((r) => el("i", { class: r.state, title: r.job + ": " + r.state + (r.failure ? " - " + r.failure : "") }));
      return el("tr", {},
        el("td", { class: "name" }, c.name),
        el("td", { class: "num" }, c.schedule),
        el("td", {}, el("span", { class: "badge " + statusClass(state) }, state)),
        el("td", {}, el("span", { class: "runs" }, runs)),
        el("td", { class: "num" }, c.last_success ? timeAgo(c.last_success) : "-"),
        el("td", {}, state === "Failed"
          ? el("button", { class: "why", onclick: () => ask("Why did my CronJob " + c.name + " in " + state_ns() + " fail?") }, "Why?")
          : el("button", { class: "why", onclick: () => ask("Tell me about my CronJob " + c.name + " in " + state_ns() + ": recent runs, duration trend and resources.") }, "Ask")),
      );
    });
    box.append(el("table", {}, el("thead", {}, el("tr", {}, ["CronJob", "Schedule", "Last run", "History", "Last success", ""].map((h) => el("th", {}, h)))), el("tbody", {}, rows)));
  }

  function renderPods(w) {
    const box = $("pods");
    box.replaceChildren();
    if (!w || w.error) { box.append(el("p", { class: "muted" }, (w && w.error) || "No data")); return; }
    const counts = Object.entries(w.by_status || {}).map(([k, v]) => v + " " + k).join(" · ");
    $("pods-sub").textContent = counts;
    if (!w.pods.length) { box.append(el("p", { class: "muted" }, "No active pods of yours here.")); return; }
    const rows = w.pods.map((p) => {
      const bad = statusClass(p.status) === "bad" || (p.problems || []).length || (p.phase === "Pending" && p.status !== "ContainerCreating");
      return el("tr", {},
        el("td", { class: "name" }, p.name, (p.problems || [])[0] ? el("div", { class: "problem" }, p.problems[0].reason + (p.problems[0].exit_code != null ? " (exit " + p.problems[0].exit_code + ")" : "")) : null),
        el("td", {}, el("span", { class: "badge" }, p.kind)),
        el("td", {}, el("span", { class: "badge " + statusClass(p.status) }, p.status)),
        el("td", { class: "num" }, p.restarts),
        el("td", { class: "num" }, (p.usage ? p.usage.cpu : "-") + " / " + p.requests.cpu),
        el("td", { class: "num" }, (p.usage ? p.usage.memory : "-") + " / " + p.requests.memory),
        el("td", { class: "num" }, p.age),
        el("td", {}, el("button", { class: "why", onclick: () => ask((bad ? "Why is my pod " : "Check my pod ") + p.name + " in " + state_ns() + (bad ? " failing?" : " - is it healthy and sized right?")) }, bad ? "Why?" : "Ask")),
      );
    });
    box.append(el("table", {}, el("thead", {}, el("tr", {}, ["Pod", "Kind", "Status", "Restarts", "CPU used/req", "Mem used/req", "Age", ""].map((h) => el("th", {}, h)))), el("tbody", {}, rows)));
  }

  function state_ns() { return state.ns; }

  function timeAgo(iso) {
    const s = (Date.now() - new Date(iso).getTime()) / 1000;
    if (s < 3600) return Math.max(1, Math.round(s / 60)) + "m ago";
    if (s < 172800) return Math.round(s / 3600) + "h ago";
    return Math.round(s / 86400) + "d ago";
  }

  async function loadOverview() {
    if (!state.ns) return;
    for (const id of ["capacity", "usage", "cronjobs", "pods"]) $(id).replaceChildren(el("div", { class: "skeleton" }), el("div", { class: "skeleton" }));
    try {
      const d = await api("/api/overview?namespace=" + encodeURIComponent(state.ns));
      banner("");
      renderCapacity(d.capacity || {});
      renderUsage(d.usage);
      renderCronjobs(d.cronjobs);
      renderPods(d.workloads);
    } catch (e) {
      banner("Couldn't load the dashboard: " + e.message);
    }
  }

  // ------------------------------------------------------------------ chat
  function scrollDown() { const m = $("messages"); m.scrollTop = m.scrollHeight; }

  function addUserMessage(text, files) {
    $("empty-state").hidden = true;
    $("messages").append(el("div", { class: "msg user" }, text, files.length ? el("div", { class: "files" }, "📎 " + files.join(", ")) : null));
    scrollDown();
  }

  function argsText(args) {
    return Object.entries(args || {}).filter(([, v]) => v !== "" && v !== false && v !== null).map(([k, v]) => k + "=" + (typeof v === "string" ? v : JSON.stringify(v))).join(" ");
  }

  async function send(text) {
    text = (text || "").trim();
    if (!text || state.busy) return;
    state.busy = true;
    $("send").disabled = true;
    const files = state.attachments.map((a) => a.name);
    addUserMessage(text, files);
    state.history.push({ role: "user", content: text + (files.length ? "\n\n(attached: " + files.join(", ") + ")" : "") });
    const attachments = state.attachments;
    state.attachments = [];
    renderAttachments();

    const steps = el("div", { class: "steps" });
    const thinking = el("div", { class: "thinking" }, "Thinking…");
    const body = el("div", { class: "md" });
    const bubble = el("div", { class: "msg assistant" }, steps, thinking, body);
    $("messages").append(bubble);
    scrollDown();
    const stepEls = {};
    let answer = "";

    try {
      const resp = await fetch("/api/chat", {
        method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ messages: state.history.slice(0, -1).concat([{ role: "user", content: text }]), attachments, namespace: state.ns }),
      });
      if (!resp.ok) {
        const e = await resp.json().catch(() => ({}));
        throw new Error(e.error || resp.statusText);
      }
      const reader = resp.body.getReader();
      const decoder = new TextDecoder();
      let buf = "";
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        let idx;
        while ((idx = buf.indexOf("\n\n")) >= 0) {
          const chunk = buf.slice(0, idx);
          buf = buf.slice(idx + 2);
          if (!chunk.startsWith("data: ")) continue;
          const ev = JSON.parse(chunk.slice(6));
          if (ev.type === "tool") {
            const s = el("div", { class: "step running" }, el("span", { class: "dot" }), el("span", {}, ev.name), el("span", { class: "args" }, argsText(ev.args)));
            stepEls[ev.id] = s;
            steps.append(s);
          } else if (ev.type === "tool_done") {
            const s = stepEls[ev.id];
            if (s) { s.classList.remove("running"); s.classList.add(ev.ok ? "ok" : "err"); if (!ev.ok) s.title = ev.preview; }
          } else if (ev.type === "status") {
            thinking.textContent = ev.text;
          } else if (ev.type === "thought") {
            steps.append(el("div", { class: "step" }, el("span", { class: "args" }, ev.text.slice(0, 200))));
          } else if (ev.type === "text") {
            answer = ev.text;
            body.innerHTML = window.renderMarkdown(answer);
          } else if (ev.type === "error") {
            body.append(el("p", { class: "error-text" }, ev.text));
          }
          scrollDown();
        }
      }
    } catch (e) {
      body.append(el("p", { class: "error-text" }, "Request failed: " + e.message));
    } finally {
      thinking.remove();
      if (answer) state.history.push({ role: "assistant", content: answer });
      else state.history.pop();
      state.busy = false;
      $("send").disabled = false;
      scrollDown();
    }
  }

  function ask(text) {
    $("input").value = "";
    send(text);
  }

  // ------------------------------------------------------------------ attachments
  function notebookToText(json) {
    try {
      const nb = JSON.parse(json);
      return (nb.cells || []).map((c, i) => {
        const src = Array.isArray(c.source) ? c.source.join("") : c.source || "";
        let out = "# --- cell " + i + " [" + c.cell_type + "] ---\n" + src;
        for (const o of c.outputs || []) {
          if (o.output_type === "error") out += "\n# ERROR OUTPUT: " + o.ename + ": " + o.evalue + "\n# " + (o.traceback || []).join("\n").replace(/\x1b\[[0-9;]*m/g, "").slice(-1500).replace(/\n/g, "\n# ");
        }
        return out;
      }).join("\n\n");
    } catch (_) { return json; }
  }

  async function addFiles(fileList) {
    for (const f of fileList) {
      if (f.size > 2 * 1024 * 1024) { banner(f.name + " is larger than 2 MB - attach a smaller excerpt."); continue; }
      let text = await f.text();
      if (f.name.endsWith(".ipynb")) text = notebookToText(text);
      state.attachments.push({ name: f.name, content: text });
    }
    renderAttachments();
  }

  function renderAttachments() {
    $("attachments").replaceChildren(...state.attachments.map((a, i) =>
      el("span", { class: "chip" }, a.name, el("button", { type: "button", "aria-label": "Remove " + a.name, onclick: () => { state.attachments.splice(i, 1); renderAttachments(); } }, "×"))));
  }

  // ------------------------------------------------------------------ init
  function resetChat() {
    state.history = [];
    $("messages").replaceChildren($("empty-state"));
    $("empty-state").hidden = false;
  }

  async function init() {
    $("suggestions").replaceChildren(...SUGGESTIONS.map((s) => el("button", { type: "button", onclick: () => ask(s) }, s)));
    const input = $("input");
    input.addEventListener("input", () => { input.style.height = "auto"; input.style.height = Math.min(200, input.scrollHeight) + "px"; });
    input.addEventListener("keydown", (e) => { if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); $("composer").requestSubmit(); } });
    input.addEventListener("paste", (e) => {
      const text = e.clipboardData && e.clipboardData.getData("text");
      if (text && text.length > 4000) {  // long paste -> attachment, keeps the prompt readable
        e.preventDefault();
        state.attachments.push({ name: "pasted-" + (state.attachments.length + 1) + ".txt", content: text });
        renderAttachments();
      }
    });
    $("composer").addEventListener("submit", (e) => { e.preventDefault(); const t = input.value; input.value = ""; input.style.height = "auto"; send(t); });
    $("file-input").addEventListener("change", (e) => { addFiles(e.target.files); e.target.value = ""; });
    $("messages").addEventListener("click", (e) => {
      if (e.target.classList.contains("copy")) {
        const code = e.target.parentElement.querySelector("code").textContent;
        navigator.clipboard && navigator.clipboard.writeText(code);
        e.target.textContent = "Copied";
        setTimeout(() => (e.target.textContent = "Copy"), 1200);
      }
    });
    $("new-chat").addEventListener("click", resetChat);
    $("refresh").addEventListener("click", loadOverview);
    $("ns-select").addEventListener("change", (e) => { state.ns = e.target.value; store.set("gkeops.ns", state.ns); loadOverview(); });

    try {
      state.me = await api("/api/me");
    } catch (e) {
      banner(e.message);
      for (const id of ["capacity", "usage", "cronjobs", "pods"]) $(id).replaceChildren(el("p", { class: "muted" }, "Unavailable"));
      return;
    }
    document.title = state.me.title;
    $("app-title").textContent = state.me.title;
    $("user-chip").textContent = state.me.userid;
    const nss = state.me.namespaces || [];
    $("ns-select").replaceChildren(...nss.map((n) => el("option", { value: n }, n)));
    const saved = store.get("gkeops.ns");
    state.ns = nss.includes(saved) ? saved : nss[0] || "";
    $("ns-select").value = state.ns;
    loadOverview();
  }

  init();
})();
