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

"""Start a TLA+ model-checking run that the correctness dashboard can watch.

Wraps scripts/tla-check.sh, recording into <runs>/<run-id>/:
  meta.json      run identity, parameters, status (running/passed/failed/cancelled)
  plan.json      the checks this run will execute (from `tla-check.sh list --tsv`)
  events.jsonl   live events from `tla-check.sh --events` (stage/start/finish)
  results.jsonl  the dispatcher's --json output (written when the run ends)
  artifacts/     each check's TLC log and, for violations, counterexample JSON
  output.log     the dispatcher's terminal output

Examples (from the repository root):
  uv run scripts/correctness-dashboard/run_tla.py --tier fast
  uv run scripts/correctness-dashboard/run_tla.py --gate    # full run, tens of minutes
  uv run scripts/correctness-dashboard/run_tla.py --quick
  uv run scripts/correctness-dashboard/run_tla.py --check AntflyNodeDrainLifecycle --check AntflyNodeDrainLifecycleBadApplyTrustsPreflight
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys

import runstore

TLA_CHECK = runstore.REPO / "scripts" / "tla-check.sh"


def catalogue() -> list[dict]:
    out = subprocess.run(["bash", str(TLA_CHECK), "list", "--tsv"], cwd=runstore.ZIG_DIR,
                         capture_output=True, text=True, check=True).stdout
    lines = [l for l in out.splitlines() if l.strip()]
    header = lines[0].split("\t")
    return [dict(zip(header, l.split("\t"))) for l in lines[1:]]


def read_results(path) -> dict[str, dict]:
    """The dispatcher's --json records by check id (later records win)."""
    out: dict[str, dict] = {}
    try:
        text = path.read_text()
    except OSError:
        return out
    for line in text.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if isinstance(rec, dict) and isinstance(rec.get("id"), str):
            out[rec["id"]] = rec
    return out


def run_verdict(code: int | None, cancelled: bool, plan: list[dict], results_path) -> tuple[str, list[str]]:
    """(status, reasons). Passed needs exit 0 *and* an ok result record for
    every planned check: a dispatcher that exits 0 without running its checks
    (e.g. it could not write its session files) must not read as a pass."""
    if cancelled:
        return "cancelled", ["cancelled"]
    reasons = []
    if code != 0:
        reasons.append(f"tla-check.sh exited {code}")
    results = read_results(results_path)
    missing = [c["id"] for c in plan if c["id"] not in results]
    not_ok = [c["id"] for c in plan if c["id"] in results and results[c["id"]].get("ok") is not True]
    if missing:
        reasons.append(f"{len(missing)} of {len(plan)} planned checks have no result record"
                       f" (first: {', '.join(missing[:3])})")
    if not_ok:
        reasons.append(f"{len(not_ok)} checks did not get their expected outcome (first: {', '.join(not_ok[:3])})")
    if not plan:
        reasons.append("no checks were planned")
    return ("failed" if reasons else "passed"), reasons


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument("--tier", help="core|fast|heavy|manual, or gate|quick|negative")
    what.add_argument("--gate", action="store_true", help="the full run: audit + SANY + core + fast + heavy + every mutant")
    what.add_argument("--quick", action="store_true", help="the full run without the heavy tier")
    what.add_argument("--negative", action="store_true", help="every gate Bad* mutant (tier=heavy mutants run with --tier heavy)")
    what.add_argument("--check", action="append", metavar="ID", help="run named checks (repeatable)")
    ap.add_argument("-j", "--jobs", type=int, help="parallel TLC runs for fast checks and mutants")
    ap.add_argument("--label", help="suffix for the run id (default: the tier or 'checks')")
    args = ap.parse_args()

    if args.tier == "gate":
        args.gate, args.tier = True, None
    elif args.tier == "quick":
        args.quick, args.tier = True, None
    elif args.tier == "negative":
        args.negative, args.tier = True, None

    cat = [c for c in catalogue() if c["kind"] != "trace"]
    if args.gate:
        mode, sub = "gate", ["gate"]
        plan = [c for c in cat if c["tier"] in ("core", "fast", "negative", "heavy")]
    elif args.quick:
        mode, sub = "quick", ["quick"]
        plan = [c for c in cat if c["tier"] in ("core", "fast", "negative")]
    elif args.negative:
        # Same selection as tla-check.sh run_negative: tier=heavy mutants run
        # only with `tier heavy`.
        mode, sub = "negative", ["negative"]
        plan = [c for c in cat if c["kind"] == "mutant" and c["tier"] == "negative"]
    elif args.tier:
        mode, sub = f"tier {args.tier}", ["tier", args.tier]
        plan = [c for c in cat if c["tier"] == args.tier]
        if not plan:
            ap.error(f"no checks in tier {args.tier!r}")
    else:
        ids = [i for chunk in args.check for i in chunk.split()]
        known = {c["id"]: c for c in cat}
        unknown = [i for i in ids if i not in known]
        if unknown:
            ap.error("unknown check id(s): " + ", ".join(unknown) + " (see: make tla-list)")
        mode, sub = "checks", ["run", *ids]
        plan = [known[i] for i in ids]

    label = args.label or args.tier or mode
    run_dir = runstore.new_run_dir("tla", label)
    art = run_dir / "artifacts"
    art.mkdir()
    command = ["bash", str(TLA_CHECK), "--json", str(run_dir / "results.jsonl"), "--artifacts", str(art),
               "--events", str(run_dir / "events.jsonl")]
    if args.jobs:
        command += ["--jobs", str(args.jobs)]
    command += sub

    meta = runstore.base_meta("tla", run_dir, f"TLA+ {mode}", {"mode": mode, "jobs": args.jobs}, command)
    meta["planned"] = len(plan)
    runstore.write_json_atomic(run_dir / "plan.json", plan)
    runstore.write_json_atomic(run_dir / "meta.json", meta)
    print(f"correctness run {run_dir.name}: {len(plan)} checks planned; recording to {run_dir}", flush=True)

    child = runstore.ChildRun(command, runstore.ZIG_DIR, run_dir / "output.log")
    try:
        code = child.run()
    except Exception as exc:  # record the failure rather than leave the run "running"
        runstore.finish_meta(run_dir / "meta.json", meta, "error", None, error=repr(exc))
        raise
    status, reasons = run_verdict(code, child.cancelled, plan, run_dir / "results.jsonl")
    return runstore.finish_verdict(run_dir, meta, status, code, reasons)


if __name__ == "__main__":
    sys.exit(main())
