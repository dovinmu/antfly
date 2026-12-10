# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Read-only views over run directories: overview, TLA and sim detail, and
TLC counterexample parsing. Nothing here writes to the run store."""

from __future__ import annotations

import json
import os
import re
import shlex
import socket
import threading
import time
from pathlib import Path

import runstore

GENERATED = (runstore.ZIG_DIR / "specs" / "tla" / ".generated").resolve()


# --- incremental file readers --------------------------------------------------------

class JsonlTail:
    """Parse a growing JSON Lines file, reading only appended complete lines."""

    def __init__(self):
        self.offset = 0
        self.ino = None
        self.records: list[dict] = []

    def read(self, path: Path) -> list[dict]:
        try:
            st = path.stat()
        except OSError:
            return self.records
        if st.st_ino != self.ino or st.st_size < self.offset:
            self.offset, self.ino, self.records = 0, st.st_ino, []
        if st.st_size == self.offset:
            return self.records
        with path.open("rb") as f:
            f.seek(self.offset)
            chunk = f.read(st.st_size - self.offset)
        end = chunk.rfind(b"\n")
        if end < 0:
            return self.records
        for raw in chunk[: end + 1].splitlines():
            try:
                rec = json.loads(raw)
            except ValueError:
                continue
            if isinstance(rec, dict):  # run-store data: keep only objects
                self.records.append(rec)
        self.offset += end + 1
        return self.records


_tails: dict[str, JsonlTail] = {}
_tails_lock = threading.Lock()


def jsonl(path: Path) -> list[dict]:
    with _tails_lock:
        tail = _tails.setdefault(str(path), JsonlTail())
        return list(tail.read(path))


def tail_text(path: Path, max_bytes: int = 16384) -> str:
    try:
        with path.open("rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - max_bytes))
            data = f.read()
    except OSError:
        return ""
    text = data.decode("utf-8", "replace")
    return text.split("\n", 1)[1] if size > max_bytes and "\n" in text else text


def inside(path: Path, *roots: Path) -> bool:
    try:
        real = path.resolve()
    except (OSError, RuntimeError):
        return False
    return any(real == r or r in real.parents for r in roots)


def run_file(run_dir: Path, name: str) -> Path | None:
    """<run_dir>/<name>, or None if it resolves (through symlinks) outside the
    run directory. Every run-store file the server reads goes through here, so
    a symlink planted in a copied run cannot expose files elsewhere."""
    p = run_dir / name
    try:
        root = run_dir.resolve()
    except (OSError, RuntimeError):
        return None
    return p if inside(p, root) and p.resolve() != root else None


def read_run_json(run_dir: Path, name: str, default=None):
    p = run_file(run_dir, name)
    return runstore.read_json(p, default) if p else default


def run_jsonl(run_dir: Path, name: str) -> list[dict]:
    p = run_file(run_dir, name)
    return jsonl(p) if p else []


def num_or_none(v):
    """A JSON number from run-store data, or None (bools and strings rejected)."""
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def int_or_none(v):
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def str_or_none(v):
    return v if isinstance(v, str) else None


# --- run status --------------------------------------------------------------------------

STATUSES = frozenset({"running", "passed", "failed", "cancelled", "error"})


def run_status(meta: dict) -> str:
    status = meta.get("status")
    if status not in STATUSES:
        return "unknown"
    if status == "running" and meta.get("host") == socket.gethostname() and not runstore.pid_alive(meta.get("runner_pid")):
        return "abandoned"
    return status


def _store_root() -> Path | None:
    try:
        return runstore.runs_dir().resolve()
    except (OSError, RuntimeError):
        return None


def list_runs(limit: int = 60) -> list[Path]:
    base = runstore.runs_dir()
    root = _store_root()
    try:
        dirs = [p for p in base.iterdir() if p.is_dir() and runstore.RUN_ID_RE.match(p.name)
                and root is not None and inside(p, root)]
    except OSError:
        return []
    dirs.sort(key=lambda p: p.name.split("-", 1)[1], reverse=True)
    return dirs[:limit]


def run_path(run_id: str) -> Path | None:
    if not runstore.RUN_ID_RE.match(run_id or ""):
        return None
    p = runstore.runs_dir() / run_id
    root = _store_root()
    if root is None or not inside(p, root):
        return None
    meta = run_file(p, "meta.json")
    return p if meta is not None and meta.is_file() else None


# --- TLA ---------------------------------------------------------------------------------------

PROGRESS_RE = re.compile(
    r"^Progress\((?P<depth>\d+)\) at (?P<at>[0-9-]+ [0-9:]+): (?P<generated>[\d,]+) states generated"
    r"(?: \((?P<per_min>[\d,]+) s/min\))?, (?P<distinct>[\d,]+) distinct states found"
    r"(?: \((?P<distinct_per_min>[\d,]+) ds/min\))?, (?P<queue>[\d,]+) states left on queue")


def classify(result: dict) -> tuple[str, str]:
    """(status, reason) for a finished check record."""
    kind, outcome, ok = result.get("kind"), result.get("outcome"), result.get("ok")
    violated, expect = result.get("violated"), result.get("expected_property")
    if ok:
        if kind == "mutant":
            return "caught", f"violated {violated}" + ("" if expect else " (no expect= pinned)")
        return "pass", "no error found"
    if result.get("message"):
        return "unexpected", result["message"]
    if kind == "mutant":
        if outcome == "pass":
            return "unexpected", "mutant passed: the bug was not caught"
        if outcome == "violation":
            return "unexpected", f"violated {violated}, expected {expect}"
        return "unexpected", f"TLC {outcome} (exit {result.get('tlc_exit')})"
    if outcome == "violation":
        return "unexpected", f"violated {violated}"
    if outcome == "deadlock":
        return "unexpected", "deadlock reached"
    return "unexpected", f"TLC {outcome} (exit {result.get('tlc_exit')}; spec or config error?)"


def live_progress(log: str | None, run_dir: Path) -> dict | None:
    if not isinstance(log, str) or not log:
        return None
    path = Path(log)
    if not inside(path, GENERATED, run_dir.resolve()):
        return None
    text = tail_text(path, 32768)
    out: dict = {}
    for line in text.splitlines():
        m = PROGRESS_RE.match(line)
        if m:
            g = m.groupdict()
            out = {k: (g[k] if k == "at" else int(g[k].replace(",", "")) if g[k] else None) for k in g}
        elif line.startswith("Finished computing initial states") and not out:
            out = {"phase": "initial states computed"}
        elif line.startswith("Checking temporal properties"):
            out = dict(out, phase="checking temporal properties")
    return out or None


def sort_key_check(c: dict) -> tuple:
    order = {"positive": 0, "mutant": 2}
    return (order.get(c.get("kind"), 1), c.get("section") != "positive", c.get("section", ""))


def tla_detail(run_dir: Path, meta: dict) -> dict:
    plan = read_run_json(run_dir, "plan.json", [])
    if not isinstance(plan, list):
        plan = []
    events = run_jsonl(run_dir, "events.jsonl")
    checks: dict[str, dict] = {}
    for row in plan:
        if not isinstance(row, dict) or not isinstance(row.get("id"), str):
            continue
        checks[row["id"]] = {"id": row["id"], "model": row.get("model"), "section": row.get("section"),
                             "tier": row.get("tier"), "kind": row.get("kind"),
                             "expected_property": None if row.get("expect") in (None, "-") else row["expect"],
                             "status": "pending"}
    stage = None
    for ev in events:
        kind = ev.get("event")
        if kind == "stage":
            stage = ev.get("name")
            continue
        cid = ev.get("id")
        if not isinstance(cid, str) or not cid:
            continue
        c = checks.setdefault(cid, {"id": cid, "status": "pending", "unplanned": True})
        if kind == "start":
            c.update(status="running", started=num_or_none(ev.get("t")), workers=ev.get("workers"),
                     live_log=ev.get("log"))
        elif kind == "finish":
            res = ev.get("result")
            res = res if isinstance(res, dict) else {}
            c["result"] = res
            c["finished"] = num_or_none(ev.get("t"))
            for k in ("model", "section", "tier", "kind", "expected_property"):
                if res.get(k) is not None:
                    c[k] = res[k]
            c["status"], c["reason"] = classify(res)
    # Results written at the end are authoritative for anything events missed.
    for res in run_jsonl(run_dir, "results.jsonl"):
        c = checks.get(res.get("id")) if isinstance(res.get("id"), str) else None
        if c is not None and "result" not in c:
            c["result"] = res
            c["status"], c["reason"] = classify(res)
    status = run_status(meta)
    for c in checks.values():
        if c["status"] == "running":
            if status == "running":
                c["progress"] = live_progress(c.get("live_log"), run_dir)
            else:
                c["status"], c["reason"] = "skipped", f"run {status} before this check finished"
        elif c["status"] == "pending" and status != "running":
            c["status"], c["reason"] = "skipped", f"not run (run {status})"
        c.pop("live_log", None)
        r = c.get("result") or {}
        c["distinct_states"] = num_or_none(r.get("distinct_states"))
        c["states_generated"] = num_or_none(r.get("states_generated"))
        c["depth"] = num_or_none(r.get("depth"))
        c["wall_seconds"] = num_or_none(r.get("wall_seconds"))
        c["has_counterexample"] = bool(r.get("counterexample"))
        c["has_log"] = bool(r.get("log"))
        c.pop("result", None)
        if c.get("unplanned") and not c.get("model"):
            c["model"] = "(other)"

    models: dict[str, list] = {}
    for c in checks.values():
        models.setdefault(c.get("model") or "(other)", []).append(c)
    grid = [{"model": m, "checks": sorted(cs, key=sort_key_check)} for m, cs in models.items()]
    counts: dict[str, int] = {}
    for c in checks.values():
        counts[c["status"]] = counts.get(c["status"], 0) + 1
    finished = [c for c in checks.values() if c.get("wall_seconds") is not None]
    slowest = sorted(finished, key=lambda c: c["wall_seconds"], reverse=True)[:10]
    totals = {
        "planned": len(checks),
        "done": sum(counts.get(k, 0) for k in ("pass", "caught", "unexpected")),
        "distinct_states": sum(c.get("distinct_states") or 0 for c in finished),
        "states_generated": sum(c.get("states_generated") or 0 for c in finished),
        "check_seconds": round(sum(c["wall_seconds"] for c in finished), 1),
    }
    return {"stage": stage, "counts": counts, "totals": totals, "grid": grid,
            "slowest": [{"id": c["id"], "wall_seconds": c["wall_seconds"], "distinct_states": c.get("distinct_states"),
                         "status": c["status"]} for c in slowest],
            "running": [c for c in checks.values() if c["status"] == "running"],
            "unexpected": [c for c in checks.values() if c["status"] == "unexpected"]}


def check_record(run_dir: Path, check_id: str) -> dict | None:
    for ev in reversed(run_jsonl(run_dir, "events.jsonl")):
        if ev.get("event") == "finish" and ev.get("id") == check_id:
            return ev.get("result") or {}
    for res in run_jsonl(run_dir, "results.jsonl"):
        if res.get("id") == check_id:
            return res
    return None


def artifact_path(run_dir: Path, value: str | None) -> Path | None:
    if not isinstance(value, str) or not value:
        return None
    p = Path(value)
    return p if inside(p, run_dir.resolve()) and p.is_file() else None


# --- counterexamples ------------------------------------------------------------------------

STATE_RE = re.compile(r"^State (\d+): (.*)$")
BACK_RE = re.compile(r"^Back to state (\d+)(?:: (.*))?$")
LOC_RE = re.compile(r"^<?(.*?)(?: line (\d+), col \d+ to line \d+, col \d+ of module (\w+))?>?$")


def tla_text(v) -> str:
    """Render a TLC JSON value in TLA+ notation (sets and sequences are both
    JSON arrays in TLC's dump; arrays are shown as sequences)."""
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, str):
        return json.dumps(v)
    if isinstance(v, (int, float)) or v is None:
        return str(v)
    if isinstance(v, list):
        return "<<" + ", ".join(tla_text(x) for x in v) + ">>"
    if isinstance(v, dict):
        return "[" + ", ".join(f"{k} |-> {tla_text(x)}" for k, x in v.items()) + "]"
    return str(v)


def deep_diff(a, b, path: str = "", out: list | None = None, limit: int = 24) -> list:
    out = [] if out is None else out
    if len(out) >= limit or a == b:
        return out
    if isinstance(a, dict) and isinstance(b, dict):
        for k in list(a.keys()) + [k for k in b.keys() if k not in a]:
            sub = f"{path}.{k}" if path else str(k)
            if k not in a:
                out.append({"path": sub, "before": None, "after": tla_text(b[k])})
            elif k not in b:
                out.append({"path": sub, "before": tla_text(a[k]), "after": None})
            else:
                deep_diff(a[k], b[k], sub, out, limit)
            if len(out) >= limit:
                break
        return out
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b) and any(isinstance(x, (dict, list)) for x in a):
        for i, (x, y) in enumerate(zip(a, b)):
            deep_diff(x, y, f"{path}[{i + 1}]", out, limit)
        return out
    out.append({"path": path, "before": tla_text(a), "after": tla_text(b)})
    return out


def field_paths(paths: list) -> list:
    """Field-level diffs worth showing: none when the whole value is the only change."""
    return paths if len(paths) > 1 or (paths and paths[0]["path"]) else []


def parse_log_trace(text: str) -> tuple[list[dict], list[str]]:
    """States from TLC's textual error trace: [{n, label, vars{name: text}}]."""
    errors = [l for l in text.splitlines() if l.startswith("Error: ") and "behavior up to this point" not in l]
    states: list[dict] = []
    cur, var = None, None
    for line in text.splitlines():
        m = STATE_RE.match(line)
        b = BACK_RE.match(line)
        if m or b:
            if b:
                cur = {"n": None, "back_to": int(b.group(1)), "label": (b.group(2) or "").strip(), "vars": {}}
            elif m.group(2).strip().lower().startswith("stuttering"):
                # TLC's "State N: Stuttering": from state N-1 the behavior takes
                # no further step, forever. It is not a state of its own.
                cur = {"n": None, "stuttering": True, "label": "Stuttering", "vars": {}}
            else:
                cur = {"n": int(m.group(1)), "label": m.group(2).strip(), "vars": {}}
            states.append(cur)
            var = None
            if cur.get("stuttering"):
                cur = None  # it has no variables; TLC's next lines are status text
            continue
        if cur is None:
            continue
        if not line.strip():
            cur, var = None, None
            continue
        if line.startswith("/\\ ") and " = " in line:
            name, _, val = line[3:].partition(" = ")
            var = name.strip()
            cur["vars"][var] = val
        elif var is not None:
            cur["vars"][var] += "\n" + line
        elif "=" in line and not cur["vars"]:  # single-variable specs print "x = v"
            name, _, val = line.partition(" = ")
            var = name.strip()
            cur["vars"][var] = val
    return states, errors


def parse_label(label: str) -> tuple[str, str | None]:
    label = label.strip()
    if label.startswith("<Initial predicate>"):
        return "Initial predicate", None
    if label.lower().startswith("stuttering"):
        return "Stuttering", None
    m = LOC_RE.match(label)
    if m:
        return m.group(1), (f"{m.group(3)}.tla line {m.group(2)}" if m.group(2) else None)
    return label.strip("<>"), None


def counterexample(run_dir: Path, check_id: str) -> dict | None:
    rec = check_record(run_dir, check_id)
    if rec is None:
        return None
    cex_path = artifact_path(run_dir, rec.get("counterexample"))
    log_path = artifact_path(run_dir, rec.get("log"))
    json_states: list[dict] = []
    json_actions: dict[int, dict] = {}
    var_order: list[str] = []
    if cex_path:
        try:
            data = json.loads(cex_path.read_text())
        except (OSError, ValueError):
            data = {}
        var_order = list(data.get("vars") or [])
        cx = data.get("counterexample") or {}
        for item in cx.get("state") or []:
            if isinstance(item, list) and len(item) == 2:
                json_states.append(item[1])
        for item in cx.get("action") or []:
            if isinstance(item, list) and len(item) == 3 and isinstance(item[1], dict):
                json_actions[item[2][0]] = item[1]
    log_states, errors = parse_log_trace(log_path.read_text(errors="replace")) if log_path else ([], [])

    steps = []
    if log_states:
        prev_text: dict | None = None
        for i, st in enumerate(log_states):
            n = st["n"]
            jstate = json_states[n - 1] if n and 0 < n <= len(json_states) else None
            jprev = json_states[n - 2] if n and 2 <= n <= len(json_states) else None
            if st.get("stuttering"):
                prev_n = next((x["n"] for x in reversed(log_states[:i]) if x.get("n")), None)
                steps.append({"n": None, "stuttering": True, "stutters_at": prev_n, "action": "Stuttering",
                              "location": None, "changed": [], "state": {}})
                continue
            if st.get("back_to"):
                action, loc = parse_label(st["label"]) if st["label"] else ("(loop)", None)
                steps.append({"n": None, "back_to": st["back_to"], "action": action, "location": loc,
                              "changed": [], "state": {}})
                continue
            action, loc = parse_label(st["label"])
            ja = json_actions.get(n)
            if ja and ja.get("location"):
                l = ja["location"]
                loc = loc or f"{l.get('module')}.tla line {l.get('beginLine')}"
            vars_text = st["vars"]
            changed = []
            if prev_text is not None:
                for name in vars_text:
                    if vars_text[name] != prev_text.get(name):
                        paths = []
                        if jstate is not None and jprev is not None and name in jstate and name in jprev:
                            paths = deep_diff(jprev[name], jstate[name])
                        changed.append({"var": name, "before": prev_text.get(name), "after": vars_text[name],
                                        "paths": field_paths(paths)})
            steps.append({"n": n, "action": action, "location": loc, "changed": changed, "state": vars_text,
                          "initial": i == 0})
            prev_text = vars_text
            if not var_order:
                var_order = list(vars_text.keys())
    elif json_states:
        for i, st in enumerate(json_states):
            n = i + 1
            ja = json_actions.get(n) or {}
            loc = ja.get("location") or {}
            state = {k: tla_text(v) for k, v in st.items()}
            changed = []
            if i:
                prev = json_states[i - 1]
                for k in st:
                    if st[k] != prev.get(k):
                        paths = deep_diff(prev.get(k), st[k])
                        changed.append({"var": k, "before": tla_text(prev.get(k)), "after": state[k],
                                        "paths": field_paths(paths)})
            steps.append({"n": n, "action": "Initial predicate" if i == 0 else ja.get("name", "?"),
                          "location": f"{loc.get('module')}.tla line {loc.get('beginLine')}" if loc else None,
                          "changed": changed, "state": state, "initial": i == 0})
    if len(steps) > 400:
        steps = steps[:200] + [{"n": None, "action": f"... {len(steps) - 400} steps omitted ...", "changed": [],
                                "state": {}, "gap": True}] + steps[-200:]
    return {"id": check_id, "violated": rec.get("violated"), "expected_property": rec.get("expected_property"),
            "kind": rec.get("kind"), "outcome": rec.get("outcome"), "errors": errors[:6], "vars": var_order,
            "steps": steps, "source": "log+json" if log_states and json_states else ("log" if log_states else "json")}


# --- sim --------------------------------------------------------------------------------------

TERMINAL = runstore.SIM_TERMINAL_PHASES


def sim_detail(run_dir: Path, meta: dict) -> dict:
    params = meta.get("params") or {}
    events = run_jsonl(run_dir, "events.jsonl")
    hist: dict[int, dict] = {}
    errors = []
    done_times: list[float] = []
    transitions_known = faults_known = 0
    fault_kinds: dict[str, int] = {}
    for ev in events:
        t = num_or_none(ev.get("t"))
        if ev.get("event") == "error":
            errors.append({"t": t, "line": str_or_none(ev.get("line")) or ""})
            continue
        hn = int_or_none(ev.get("history"))
        if ev.get("event") != "history" or hn is None:
            continue
        phase = str_or_none(ev.get("phase"))
        h = hist.setdefault(hn, {"history": hn, "seed": str_or_none(ev.get("seed"))})
        if phase == "recording" and "started" not in h:
            h["started"] = t
        h["phase"] = phase
        h["t"] = t
        if phase in TERMINAL:
            done_times.append(t or 0)
            for k in ("transitions", "faults", "transition_budget"):
                if num_or_none(ev.get(k)) is not None:
                    h[k] = ev[k]
            if isinstance(ev.get("trace"), str):
                h["trace"] = ev["trace"]
            if isinstance(ev.get("failures"), list):
                h["failures"] = [f for f in ev["failures"] if isinstance(f, dict)]
            if ev.get("faults_uncounted") or (h.get("trace") and "faults" not in h):
                h["faults_uncounted"] = True  # trace too large to scan for faults
            transitions_known += num_or_none(ev.get("transitions")) or 0
            faults_known += num_or_none(ev.get("faults")) or 0
            kinds = ev.get("fault_kinds")
            for k, n in (kinds.items() if isinstance(kinds, dict) else ()):
                if num_or_none(n) is not None:
                    fault_kinds[k] = fault_kinds.get(k, 0) + n
    # A harness error ends that history (and its worker) without a final
    # progress phase; attach the error line to the history it names.
    for e in errors:
        m = re.search(r"\bhistory=(\d+)", e.get("line") or "")
        if m and int(m.group(1)) in hist:
            h = hist[int(m.group(1))]
            if h.get("phase") not in TERMINAL:
                h["phase"] = "harness_error"
                done_times.append(e.get("t") or 0)
            h["error"] = e["line"]
            e["history"] = h["history"]
    # A history still recording or replaying when the run stopped will never
    # finish: show it as interrupted, not in flight.
    if run_status(meta) != "running":
        for h in hist.values():
            if h.get("phase") in ("recording", "replaying"):
                h["phase"] = "interrupted"
    counts = {"recording": 0, "replaying": 0, "completed_clean": 0, "completed_finding": 0,
              "completed_duplicate": 0, "replay_diverged": 0, "harness_error": 0, "interrupted": 0}
    for h in hist.values():
        counts[h.get("phase")] = counts.get(h.get("phase"), 0) + 1
    hints = meta["replay_hint"]  # clean_meta keeps only string values
    failures = []
    for h in sorted(hist.values(), key=lambda h: h["history"]):
        if h.get("phase") not in ("completed_finding", "replay_diverged", "harness_error"):
            continue
        trace = h.get("trace")
        cmds = []
        if trace:
            q = shlex.quote(trace)
            cmds = [hints.get("zig_build", "cd zig && zig build vopr-replay -- --trace {trace}").replace("{trace}", q),
                    hints.get("binary", "").replace("{trace}", q)]
        failures.append({"history": h["history"], "seed": h.get("seed"), "phase": h["phase"], "error": h.get("error"),
                         "failures": h.get("failures") or [], "transitions": h.get("transitions"),
                         "trace": trace, "replay": [c for c in cmds if c]})
    in_flight = sorted((h for h in hist.values() if h.get("phase") in ("recording", "replaying")),
                       key=lambda h: h["history"])
    started = meta.get("started") or time.time()
    end = meta.get("finished") or time.time()
    span = max(1.0, end - started)
    bucket = max(5.0, span / 60.0)
    nb = int(span // bucket) + 1
    rates = [0] * nb
    for t in done_times:
        i = int(max(0.0, t - started) // bucket)
        if 0 <= i < nb:
            rates[i] += 1
    recent = [t for t in done_times if t >= end - 60]
    summary = read_run_json(run_dir, "summary.json")
    if isinstance(summary, dict):
        campaign, props = summary.get("campaign"), summary.get("properties")
        summary = dict(summary,
                       campaign=campaign if isinstance(campaign, dict) else None,
                       properties=[x for x in props if isinstance(x, dict)] if isinstance(props, list) else [])
        if isinstance(summary.get("results"), dict):
            res = summary.pop("results")
            summary["results_brief"] = {k: res.get(k) for k in ("source_revision", "optimize", "target",
                                                                "corpus_entries") if k in res}
    else:
        summary = None
    return {
        "counts": counts,
        "done": sum(counts.get(k, 0) for k in TERMINAL) + counts["harness_error"],
        "total": params.get("histories"),
        "transitions_known": transitions_known,
        "faults_known": faults_known,
        "fault_kinds": sorted(fault_kinds.items(), key=lambda kv: -kv[1])[:12],
        "retained_known": sum(1 for h in hist.values() if h.get("trace")),
        # Retained traces whose faults were not counted (too large to scan):
        # faults_known excludes them, and the UI says so.
        "faults_uncounted": sum(1 for h in hist.values() if h.get("faults_uncounted")),
        "failures": failures,
        "errors": [e for e in errors if "history" not in e][-20:],
        "in_flight": in_flight[:24],
        "throughput": {"bucket_seconds": bucket, "counts": rates},
        "recent_per_min": len(recent) * 60.0 / min(60.0, span),
        "summary": summary,
    }


# --- overview -------------------------------------------------------------------------------

def _scalar(v) -> bool:
    return v is None or isinstance(v, (str, int, float, bool))


def clean_meta(raw, run_id: str) -> dict | None:
    """meta.json with every field the dashboard uses checked for type. The run
    store may hold copied or hand-edited runs, so nothing in it is trusted to
    be the type the runners write; a field of the wrong type becomes None.
    Returns None when the file is not a run record at all."""
    if not isinstance(raw, dict) or raw.get("kind") not in ("tla", "sim"):
        return None
    git = raw.get("git") if isinstance(raw.get("git"), dict) else {}
    params = raw.get("params") if isinstance(raw.get("params"), dict) else {}
    command = raw.get("command")
    reasons = raw.get("verdict_reasons")
    hint = raw.get("replay_hint") if isinstance(raw.get("replay_hint"), dict) else {}
    pid = int_or_none(raw.get("runner_pid"))
    return {
        "id": run_id,  # the directory name, already matched against RUN_ID_RE
        "kind": raw["kind"],
        "title": str_or_none(raw.get("title")),
        "params": {k: v for k, v in params.items() if isinstance(k, str) and _scalar(v)},
        "started": num_or_none(raw.get("started")),
        "finished": num_or_none(raw.get("finished")),
        "exit_code": int_or_none(raw.get("exit_code")),
        "status": raw.get("status") if raw.get("status") in STATUSES else None,
        "host": str_or_none(raw.get("host")),
        "runner_pid": pid if pid is not None and pid > 0 else None,
        "git": {"rev": str_or_none(git.get("rev")), "branch": str_or_none(git.get("branch")),
                "dirty": git.get("dirty") is True, "commit_time": num_or_none(git.get("commit_time"))},
        "command": [c for c in command if isinstance(c, str)] if isinstance(command, list) else [],
        "sample": raw.get("sample") is True,
        "binary_older_than_commit": raw.get("binary_older_than_commit") is True,
        "verdict_reasons": [r for r in reasons if isinstance(r, str)] if isinstance(reasons, list) else [],
        "replay_hint": {k: v for k, v in hint.items() if isinstance(v, str)},
    }


def run_view(run_dir: Path, detail: bool) -> dict | None:
    meta = clean_meta(read_run_json(run_dir, "meta.json"), run_dir.name)
    if not meta:
        return None
    view = {k: meta[k] for k in ("id", "kind", "title", "params", "started", "finished", "exit_code", "git",
                                 "host", "command", "verdict_reasons", "sample")}
    view["status"] = run_status(meta)
    if meta["kind"] == "tla":
        d = tla_detail(run_dir, meta)
        view["progress"] = {"done": d["totals"]["done"], "total": d["totals"]["planned"]}
        view["counts"] = d["counts"]
        view["stage"] = d["stage"]
        if detail:
            view["tla"] = d
    else:
        prm = meta["params"]
        view["binary"] = {"path": str_or_none(prm.get("vopr")), "built": num_or_none(prm.get("vopr_built")),
                          "older_than_commit": meta["binary_older_than_commit"]}
        d = sim_detail(run_dir, meta)
        view["progress"] = {"done": d["done"], "total": d["total"]}
        view["counts"] = d["counts"]
        view["findings"] = len(d["failures"]) + len(d["errors"])
        if detail:
            view["sim"] = d
    if not detail:
        view.pop("command", None)
    return view


def overview() -> dict:
    runs = [v for v in (run_view(p, False) for p in list_runs()) if v]
    return {"now": time.time(), "host": socket.gethostname(), "runs_dir": str(runstore.runs_dir()), "runs": runs}
