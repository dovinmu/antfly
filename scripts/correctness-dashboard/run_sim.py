#!/usr/bin/env python3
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

# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///

"""Start a VOPR simulation campaign that the correctness dashboard can watch.

Runs `vopr campaign` (the binary from `zig build vopr-build`) with its artifact
directory inside the run, and records into <runs>/<run-id>/:
  meta.json      run identity, parameters, status (running/passed/failed/cancelled)
  events.jsonl   one line per history phase change, derived from the campaign's
                 own history-<n>-<seed>.progress.json files (recording,
                 replaying, completed_clean|completed_finding|
                 completed_duplicate|replay_diverged), plus harness errors
  summary.json   the campaign's final summary, property and failure lines
  artifacts/     the campaign artifact directory: retained .voprtrace files,
                 flight recordings, results.json/results.html
  output.log     the campaign's terminal output

Example (from the repository root, after `cd zig && zig build vopr-build`):
  uv run scripts/correctness-dashboard/run_sim.py --scenario metadata --histories 500
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import sys
import threading
import time
from pathlib import Path

import runstore

VOPR_CLI = runstore.ZIG_DIR / "pkg" / "antfly" / "src" / "vopr" / "cli.zig"
CAMPAIGN_USAGE_RE = re.compile(r"vopr campaign --scenario ([a-z0-9|-]+)")
# Used only when cli.zig cannot be read; the test suite checks it against cli.zig.
FALLBACK_SCENARIOS = ("metadata transaction distributed-data distributed-transaction transaction-occ data-plane "
                      "derived-workflow backup-restore clock-fault node-drain placement-evidence ha-handoff "
                      "ha-handoff-colony-wait serverless-publication wal persistent index-manager db-split raft "
                      "lsm standby standby-scaling").split()


def campaign_scenarios(cli_source: Path = VOPR_CLI) -> list[str]:
    """Scenarios from `vopr campaign`'s own usage line in cli.zig."""
    try:
        m = CAMPAIGN_USAGE_RE.search(cli_source.read_text())
    except OSError:
        m = None
    return m.group(1).split("|") if m else list(FALLBACK_SCENARIOS)


PROGRESS_RE = re.compile(r"^history-(\d+)-([0-9a-f]+)\.progress\.json$")
TERMINAL = runstore.SIM_TERMINAL_PHASES
# Traces larger than this are only tail-read (summary and failures live at the
# end); fault records sit mid-file and are counted only for smaller traces.
FULL_SCAN_LIMIT = 64 * 1024 * 1024


def default_vopr() -> Path:
    return runstore.ZIG_DIR / "zig-out" / "bin" / "vopr"


def read_trace_facts(path: Path) -> dict:
    """Summary, failures, and fault counts from a vopr-trace-v1 NDJSON file."""
    facts: dict = {"trace": str(path)}
    try:
        size = path.stat().st_size
    except OSError:
        return facts
    facts["trace_bytes"] = size
    faults = 0
    kinds: dict[str, int] = {}
    lines: list[str] = []
    try:
        with path.open("rb") as f:
            if size <= FULL_SCAN_LIMIT:
                for raw in f:
                    if b'"type":"fault"' in raw:
                        try:
                            rec = json.loads(raw)
                        except ValueError:
                            continue
                        if rec.get("phase") != "end":  # start/pulse inject; end heals
                            faults += 1
                            kinds[rec.get("name", "?")] = kinds.get(rec.get("name", "?"), 0) + 1
                        continue
                    if raw.startswith((b'{"type":"failure"', b'{"type":"summary"', b'{"type":"property"', b'{"type":"config"')):
                        lines.append(raw.decode("utf-8", "replace"))
                facts["faults"] = faults
                facts["fault_kinds"] = kinds
            else:
                facts["faults_uncounted"] = True  # too large to scan; the dashboard says so
                f.seek(max(0, size - 256 * 1024))
                lines = f.read().decode("utf-8", "replace").splitlines()[1:]
    except OSError:
        return facts
    failures, prop_names = [], {}
    for line in lines:
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        kind = rec.get("type")
        if kind == "summary":
            facts["transitions"] = rec.get("transitions")
            facts["property_failures"] = rec.get("property_failures")
        elif kind == "failure":
            failures.append({"class": rec.get("class"), "identity": rec.get("identity"),
                             "fingerprint": f"{rec.get('fingerprint', 0):x}", "property_id": rec.get("property_id")})
        elif kind == "property" and not rec.get("condition", True):
            prop_names[rec.get("property_id")] = rec.get("name")
        elif kind == "config":
            facts["transition_budget"] = rec.get("transition_budget")
    for fl in failures:
        fl["property"] = prop_names.get(fl.pop("property_id"))
    if failures:
        facts["failures"] = failures
    return facts


class ProgressWatcher(threading.Thread):
    """Turn the campaign's per-history progress files into an event stream."""

    def __init__(self, art: Path, events: Path, lock: threading.Lock, total: int, interval: float = 0.5):
        super().__init__(daemon=True)
        self.art, self.events, self.lock, self.interval, self.total = art, events, lock, interval, total
        self.findings = 0
        self.last_report = 0.0
        self.phase: dict[str, str] = {}
        self.done: set[str] = set()
        self.stop = threading.Event()

    def scan(self) -> None:
        try:
            entries = list(os.scandir(self.art))
        except OSError:
            return
        for entry in entries:
            name = entry.name
            if name in self.done:
                continue
            m = PROGRESS_RE.match(name)
            if not m:
                continue
            data = runstore.read_json(Path(entry.path))
            if not data:
                continue  # mid-write; the campaign writes atomically, but be safe
            phase = data.get("phase")
            if phase == self.phase.get(name):
                continue
            self.phase[name] = phase
            ev = {"t": time.time(), "event": "history", "history": data.get("history"),
                  "seed": f"{data.get('seed', 0):x}", "phase": phase}
            if phase in TERMINAL:
                self.done.add(name)
                if phase in ("completed_finding", "replay_diverged"):
                    self.findings += 1
                    print(f"run_sim: FINDING history {data.get('history')} seed {data.get('seed', 0):#x} ({phase})",
                          flush=True)
                trace = self.art / f"history-{m.group(1)}-{m.group(2)}.voprtrace"
                if trace.exists():
                    ev.update(read_trace_facts(trace))
            runstore.append_jsonl(self.events, ev, self.lock)

    def run(self) -> None:
        while not self.stop.is_set():
            self.scan()
            if time.time() - self.last_report >= 10:
                self.last_report = time.time()
                print(f"run_sim: {len(self.done)}/{self.total} histories done, {self.findings} findings", flush=True)
            self.stop.wait(self.interval)
        self.scan()


KV_RE = re.compile(r"(\w+)=('[^']*'|\S+)")


def parse_kv(line: str) -> dict:
    out = {}
    for k, v in KV_RE.findall(line):
        v = v.strip("'")
        out[k] = int(v) if v.isdigit() else v
    return out


def parse_campaign_line(rest: str) -> dict:
    """The `VOPR campaign ...` summary. Its last field, artifacts=, is an
    unquoted path that may contain spaces or `k=v` text, so it is split off
    before the other fields are parsed. Display only: the verdict comes from
    the exit status and results.json."""
    head, sep, artifacts = rest.partition(" artifacts=")
    out = parse_kv(head)
    if sep:
        out["artifacts"] = artifacts
    return out


def campaign_verdict(code: int | None, cancelled: bool, results, histories: int, scenario: str,
                     errors: list[str]) -> tuple[str, list[str]]:
    """(status, reasons). Passed only when the campaign (run with
    --fail-on-findings) exited 0 and its results.json shows every requested
    history consumed with no failure, divergence, harness error, or seeded
    finding. Terminal text is never evidence of a pass."""
    if cancelled:
        return "cancelled", ["cancelled"]
    reasons = []
    if code != 0:
        reasons.append(f"vopr exited {code}")
    if errors:
        reasons.append(f"{len(errors)} harness/replay error line(s)")
    if not isinstance(results, dict) or not str(results.get("format", "")).startswith("vopr-"):
        reasons.append("no readable results.json")
    else:
        def count(section: str, key: str):
            sec = results.get(section)
            v = sec.get(key) if isinstance(sec, dict) else None
            return v if isinstance(v, int) and not isinstance(v, bool) else None

        if results.get("scenario") != scenario:
            reasons.append(f"results.json is for scenario {results.get('scenario')!r}")
        for section, key in (("histories", "failed"), ("histories", "replay_divergences"),
                             ("histories", "harness_errors"), ("corpus", "seeded_findings")):
            v = count(section, key)
            if v is None:
                reasons.append(f"results.json lacks {section}.{key}")
            elif v:
                reasons.append(f"{section}.{key}={v}")
        consumed = count("budget", "histories_consumed")
        if consumed != histories:
            reasons.append(f"{consumed} of {histories} histories consumed")
    return ("failed" if reasons else "passed"), reasons


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", default="metadata", choices=campaign_scenarios(),
                    help="a scenario listed in `vopr campaign` usage (cli.zig)")
    ap.add_argument("--histories", "--seeds", type=int, default=200, help="histories (seeds) to run")
    ap.add_argument("--transitions", type=int, help="transition budget per history (only metadata and "
                    "standby-scaling accept a non-default value)")
    ap.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) // 4))
    ap.add_argument("--seed", default="0xa17f1000", help="campaign base seed (default %(default)s)")
    ap.add_argument("--policy", choices=("cooperative", "bounded-fair", "adversarial"))
    ap.add_argument("--diagnostics", action="store_true",
                    help="reduce and analyze findings inline (slower; default defers, like the soak tier)")
    ap.add_argument("--vopr", type=Path, default=default_vopr(), help="vopr executable (default %(default)s)")
    args = ap.parse_args()

    if not args.vopr.exists():
        print(f"run_sim: {args.vopr} not found; build it first (from zig/): "
              "python3 tools/run_bounded_zig_build.py --zig zig -- build vopr-build "
              "(make correctness-run-sim does this unless NO_BUILD=1)", file=sys.stderr)
        return 2
    seed = int(args.seed, 0)
    run_dir = runstore.new_run_dir("sim", args.scenario)
    art = run_dir / "artifacts"
    art.mkdir()
    events = run_dir / "events.jsonl"
    events.touch()
    command = [str(args.vopr), "campaign", "--scenario", args.scenario, "--histories", str(args.histories),
               "--workers", str(args.workers), "--seed", str(seed), "--artifact-dir", str(art),
               "--fail-on-findings"]
    if args.transitions:
        command += ["--transitions", str(args.transitions)]
    if args.policy:
        command += ["--exploration-policy", args.policy]
    if not args.diagnostics:
        command.append("--defer-diagnostics")

    vopr_stat = args.vopr.stat()
    params = {"scenario": args.scenario, "histories": args.histories, "transitions": args.transitions,
              "workers": args.workers, "seed": f"{seed:#x}", "policy": args.policy or "bounded-fair",
              "diagnostics": args.diagnostics, "vopr": str(args.vopr),
              "vopr_built": vopr_stat.st_mtime}
    meta = runstore.base_meta("sim", run_dir, f"VOPR {args.scenario}", params, command)
    # meta.git describes the checkout, not the executable. A binary older than
    # the checked-out commit (e.g. NO_BUILD=1 after switching branches) may not
    # contain it; record that so the dashboard can say so.
    commit_time = meta["git"].get("commit_time")
    meta["binary_older_than_commit"] = bool(commit_time and vopr_stat.st_mtime < commit_time)
    meta["replay_hint"] = {
        "binary": f"{shlex.quote(str(args.vopr))} replay --trace {{trace}}",
        "zig_build": "cd zig && zig build vopr-replay -- --trace {trace}",
    }
    runstore.write_json_atomic(run_dir / "meta.json", meta)
    print(f"correctness run {run_dir.name}: {args.histories} {args.scenario} histories; recording to {run_dir}",
          flush=True)

    lock = threading.Lock()
    summary: dict = {"campaign": None, "properties": [], "failures": [], "errors": []}

    def on_line(line: str) -> None:
        if line.startswith("VOPR campaign "):
            summary["campaign"] = parse_campaign_line(line[len("VOPR campaign "):])
        elif line.startswith("VOPR property "):
            summary["properties"].append(parse_kv(line[len("VOPR property "):]))
        elif line.startswith("VOPR failure "):
            summary["failures"].append(parse_kv(line[len("VOPR failure "):]))
        elif line.startswith(("VOPR harness error", "VOPR exact replay failed", "VOPR seed replay failed")):
            summary["errors"].append(line)
            runstore.append_jsonl(events, {"t": time.time(), "event": "error", "line": line}, lock)

    watcher = ProgressWatcher(art, events, lock, args.histories)
    watcher.start()
    # Scenario debug logging stays in output.log; the terminal gets results and progress.
    child = runstore.ChildRun(command, runstore.ZIG_DIR, run_dir / "output.log", on_line=on_line,
                              echo=lambda line: not line.startswith(("debug:", "info:")))
    try:
        code = child.run()
    except Exception as exc:
        watcher.stop.set()
        runstore.finish_meta(run_dir / "meta.json", meta, "error", None, error=repr(exc))
        raise
    watcher.stop.set()
    watcher.join()
    results = runstore.read_json(art / "results.json")
    if results is not None:
        summary["results"] = results
    runstore.write_json_atomic(run_dir / "summary.json", summary)

    status, reasons = campaign_verdict(code, child.cancelled, results, args.histories, args.scenario,
                                       summary["errors"])
    return runstore.finish_verdict(run_dir, meta, status, code, reasons)


if __name__ == "__main__":
    sys.exit(main())
