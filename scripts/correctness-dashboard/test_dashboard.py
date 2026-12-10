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

"""Unit tests for the correctness dashboard (standard library only).

  python3 scripts/correctness-dashboard/test_dashboard.py
  cd zig && make correctness-dashboard-test
"""

from __future__ import annotations

import http.client
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import run_sim  # noqa: E402
import run_tla  # noqa: E402
import runview  # noqa: E402
import server  # noqa: E402

RUN_ID = "tla-20260101-000000-test"
SIM_ID = "sim-20260101-000000-test"


class StoreCase(unittest.TestCase):
    """A temporary run store, plus a directory outside it."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name).resolve()
        self.store = root / "store"
        self.outside = root / "outside"
        self.store.mkdir()
        self.outside.mkdir()
        self.secret = self.outside / "secret.txt"
        self.secret.write_text("TOP-SECRET-CONTENT\n")
        self._old = os.environ.get("CORRECTNESS_RUNS_DIR")
        os.environ["CORRECTNESS_RUNS_DIR"] = str(self.store)

    def tearDown(self):
        if self._old is None:
            os.environ.pop("CORRECTNESS_RUNS_DIR", None)
        else:
            os.environ["CORRECTNESS_RUNS_DIR"] = self._old
        self.tmp.cleanup()

    def make_run(self, run_id=RUN_ID, meta=None) -> Path:
        d = self.store / run_id
        d.mkdir()
        m = {"kind": run_id.split("-")[0], "title": "t", "status": "passed", "exit_code": 0, "started": 1.0,
             "finished": 2.0, "params": {"histories": 1}, "git": {"rev": "abc", "branch": "b", "dirty": False}}
        (d / "meta.json").write_text(json.dumps(m if meta is None else meta))
        return d


# --- finding 1: TLA+ pass needs a result record for every planned check ---------------

class TlaVerdict(unittest.TestCase):
    PLAN = [{"id": "A"}, {"id": "B"}]

    def write(self, records) -> Path:
        tmp = tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False)
        tmp.write("".join(json.dumps(r) + "\n" for r in records))
        tmp.close()
        self.addCleanup(os.unlink, tmp.name)
        return Path(tmp.name)

    def test_exit_zero_without_results_is_not_a_pass(self):
        missing = Path(tempfile.gettempdir()) / "does-not-exist-correctness.jsonl"
        status, reasons = run_tla.run_verdict(0, False, self.PLAN, missing)
        self.assertEqual(status, "failed")
        self.assertIn("2 of 2 planned checks have no result record", reasons[0])

    def test_exit_zero_with_one_missing_result_is_not_a_pass(self):
        status, _ = run_tla.run_verdict(0, False, self.PLAN, self.write([{"id": "A", "ok": True}]))
        self.assertEqual(status, "failed")

    def test_result_not_ok_is_not_a_pass(self):
        path = self.write([{"id": "A", "ok": True}, {"id": "B", "ok": False}])
        self.assertEqual(run_tla.run_verdict(0, False, self.PLAN, path)[0], "failed")

    def test_complete_results_pass(self):
        path = self.write([{"id": "A", "ok": True}, {"id": "B", "ok": True}, {"id": "extra", "ok": False}])
        self.assertEqual(run_tla.run_verdict(0, False, self.PLAN, path), ("passed", []))

    def test_nonzero_exit_fails_and_cancel_wins(self):
        path = self.write([{"id": "A", "ok": True}, {"id": "B", "ok": True}])
        self.assertEqual(run_tla.run_verdict(1, False, self.PLAN, path)[0], "failed")
        self.assertEqual(run_tla.run_verdict(1, True, self.PLAN, path)[0], "cancelled")


# --- finding 2: VOPR verdict from exit status and results.json, not stdout ---------------

def results(**over):
    r = {"format": "vopr-run-results-v1", "scenario": "metadata",
         "budget": {"histories_limit": 10, "histories_consumed": 10},
         "histories": {"clean": 10, "failed": 0, "replay_divergences": 0, "harness_errors": 0},
         "corpus": {"seeded_findings": 0}}
    for k, v in over.items():
        r[k] = dict(r[k], **v) if isinstance(v, dict) else v
    return r


class SimVerdict(unittest.TestCase):
    def test_campaign_line_artifact_path_cannot_override_counts(self):
        rest = "scenario=metadata histories=10 failed=1 divergent=0 artifacts=/runs/campaign failed=0 archive"
        camp = run_sim.parse_campaign_line(rest)
        self.assertEqual(camp["failed"], 1)
        self.assertEqual(camp["artifacts"], "/runs/campaign failed=0 archive")

    def test_property_failure_is_not_a_pass_even_if_exit_zero(self):
        status, reasons = run_sim.campaign_verdict(0, False, results(histories={"failed": 1}), 10, "metadata", [])
        self.assertEqual(status, "failed")
        self.assertIn("histories.failed=1", reasons)

    def test_missing_results_json_is_not_a_pass(self):
        self.assertEqual(run_sim.campaign_verdict(0, False, None, 10, "metadata", [])[0], "failed")

    def test_wrongly_typed_counts_are_not_a_pass(self):
        r = results(histories={"failed": "0"})
        self.assertEqual(run_sim.campaign_verdict(0, False, r, 10, "metadata", [])[0], "failed")

    def test_short_or_foreign_campaign_is_not_a_pass(self):
        short = results(budget={"histories_consumed": 7})
        self.assertEqual(run_sim.campaign_verdict(0, False, short, 10, "metadata", [])[0], "failed")
        other = results(scenario="raft")
        self.assertEqual(run_sim.campaign_verdict(0, False, other, 10, "metadata", [])[0], "failed")

    def test_nonzero_exit_and_error_lines_fail(self):
        self.assertEqual(run_sim.campaign_verdict(1, False, results(), 10, "metadata", [])[0], "failed")
        errs = ["VOPR harness error scenario=metadata history=3"]
        self.assertEqual(run_sim.campaign_verdict(0, False, results(), 10, "metadata", errs)[0], "failed")

    def test_clean_campaign_passes(self):
        self.assertEqual(run_sim.campaign_verdict(0, False, results(), 10, "metadata", []), ("passed", []))

    def test_wrapper_asks_vopr_to_fail_on_findings(self):
        self.assertIn('"--fail-on-findings"', Path(run_sim.__file__).read_text())


class SimScenarios(unittest.TestCase):
    def test_scenarios_come_from_vopr_campaign_usage(self):
        parsed = run_sim.campaign_scenarios()
        for name in ("transaction-occ", "node-drain", "serverless-publication", "metadata", "standby-scaling"):
            self.assertIn(name, parsed)
        # The fallback (used only if cli.zig is unreadable) must not drift.
        self.assertEqual(sorted(parsed), sorted(run_sim.FALLBACK_SCENARIOS))


# --- finding 3: nothing the server reads may resolve outside the run store ---------------

class Containment(StoreCase):
    def test_output_log_symlink_is_refused(self):
        d = self.make_run()
        (d / "output.log").symlink_to(self.secret)
        self.assertIsNone(runview.run_file(d, "output.log"))

    def test_regular_output_log_is_allowed(self):
        d = self.make_run()
        (d / "output.log").write_text("hello\n")
        self.assertEqual(runview.run_file(d, "output.log"), d / "output.log")

    def test_meta_symlink_and_run_dir_symlink_are_refused(self):
        d = self.make_run()
        (d / "meta.json").unlink()
        outside_meta = self.outside / "meta.json"
        outside_meta.write_text(json.dumps({"kind": "tla", "status": "passed"}))
        (d / "meta.json").symlink_to(outside_meta)
        self.assertIsNone(runview.run_path(RUN_ID))

        real = self.outside / "elsewhere"
        real.mkdir()
        (real / "meta.json").write_text(json.dumps({"kind": "sim", "status": "passed"}))
        (self.store / SIM_ID).symlink_to(real)
        self.assertIsNone(runview.run_path(SIM_ID))
        self.assertNotIn(SIM_ID, [p.name for p in runview.list_runs()])

    def test_events_symlink_is_not_read(self):
        d = self.make_run()
        bogus = self.outside / "events.jsonl"
        bogus.write_text(json.dumps({"event": "stage", "name": "LEAKED"}) + "\n")
        (d / "events.jsonl").symlink_to(bogus)
        view = runview.run_view(d, True)
        self.assertIsNone(view["tla"]["stage"])

    def test_http_output_endpoint_does_not_serve_symlink_target(self):
        d = self.make_run()
        (d / "output.log").symlink_to(self.secret)
        server.Handler.allowed_hosts = {"127.0.0.1"}
        server.Handler.quiet = True
        stopping = threading.Event()
        srv = server.Server(("127.0.0.1", 0), server.Handler, stopping)
        t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t.start()
        try:
            conn = http.client.HTTPConnection("127.0.0.1", srv.server_address[1], timeout=10)
            conn.request("GET", f"/api/runs/{RUN_ID}/output")
            body = conn.getresponse().read().decode()
            conn.close()
        finally:
            stopping.set()
            srv.shutdown()
            srv.server_close()
        self.assertNotIn("TOP-SECRET", body)


# --- finding 6: meta.json types are validated before they reach the page -----------------

class MetaValidation(StoreCase):
    def test_markup_and_wrong_types_are_dropped(self):
        raw = {"kind": "tla", "title": "x", "status": "<img src=x>", "exit_code": "<b>finished</b>",
               "started": "<i>", "finished": True, "runner_pid": "1",
               "git": {"rev": 5, "branch": "main", "dirty": "yes"}, "params": {"ok": 1, "nested": {"a": 1}},
               "command": "rm -rf /", "verdict_reasons": ["x", 3]}
        m = runview.clean_meta(raw, RUN_ID)
        self.assertIsNone(m["exit_code"])
        self.assertIsNone(m["status"])
        self.assertIsNone(m["started"])
        self.assertIsNone(m["finished"])
        self.assertIsNone(m["runner_pid"])
        self.assertEqual(m["git"], {"rev": None, "branch": "main", "dirty": False, "commit_time": None})
        self.assertEqual(m["params"], {"ok": 1})
        self.assertEqual(m["command"], [])
        self.assertEqual(m["verdict_reasons"], ["x"])
        self.assertEqual(runview.run_status(m), "unknown")

    def test_run_view_of_hostile_meta(self):
        d = self.make_run(meta={"kind": "tla", "id": "<script>", "status": "passed", "exit_code": "<b>finished</b>"})
        view = runview.run_view(d, True)
        self.assertIsNone(view["exit_code"])
        self.assertEqual(view["id"], RUN_ID)  # the directory name, not meta's claim
        self.assertEqual(view["status"], "passed")

    def test_non_run_records_are_skipped(self):
        self.assertIsNone(runview.clean_meta(["not", "a", "dict"], RUN_ID))
        self.assertIsNone(runview.clean_meta({"kind": "<b>"}, RUN_ID))

    def test_malformed_jsonl_records_do_not_break_the_view(self):
        d = self.make_run()
        (d / "plan.json").write_text(json.dumps([{"id": "A"}, "junk", {"id": 3}]))
        lines = [1, "x", {"event": "start", "id": ["A"]}, {"event": "finish", "id": "A", "result": "nope"},
                 {"event": "finish", "id": "A", "result": {"ok": True, "wall_seconds": "<b>"}}]
        (d / "events.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
        view = runview.run_view(d, True)
        a = [c for row in view["tla"]["grid"] for c in row["checks"] if c["id"] == "A"][0]
        self.assertIsNone(a["wall_seconds"])


# --- findings 5 and 9 ----------------------------------------------------------------------

class SimStopped(StoreCase):
    def test_cancelled_run_has_no_histories_in_flight(self):
        d = self.make_run(SIM_ID, meta={"kind": "sim", "status": "cancelled", "started": 1.0, "finished": 9.0,
                                        "params": {"histories": 5}})
        ev = [{"event": "history", "history": 0, "seed": "1", "phase": "recording", "t": 2.0},
              {"event": "history", "history": 1, "seed": "2", "phase": "replaying", "t": 3.0}]
        (d / "events.jsonl").write_text("".join(json.dumps(x) + "\n" for x in ev))
        sim = runview.run_view(d, True)["sim"]
        self.assertEqual(sim["in_flight"], [])
        self.assertEqual(sim["counts"]["interrupted"], 2)
        self.assertEqual(sim["counts"]["recording"] + sim["counts"]["replaying"], 0)

    def test_oversized_traces_are_reported_as_uncounted(self):
        d = self.make_run(SIM_ID, meta={"kind": "sim", "status": "passed", "started": 1.0, "finished": 9.0,
                                        "params": {"histories": 2}})
        ev = [{"event": "history", "history": 0, "seed": "1", "phase": "completed_clean", "t": 2.0,
               "trace": "/x/a.voprtrace", "faults": 3, "fault_kinds": {"crash": 3}},
              {"event": "history", "history": 1, "seed": "2", "phase": "completed_clean", "t": 3.0,
               "trace": "/x/b.voprtrace", "faults_uncounted": True}]
        (d / "events.jsonl").write_text("".join(json.dumps(x) + "\n" for x in ev))
        sim = runview.run_view(d, True)["sim"]
        self.assertEqual((sim["faults_known"], sim["retained_known"], sim["faults_uncounted"]), (3, 2, 1))


class Stuttering(unittest.TestCase):
    LOG = ("Error: Temporal properties were violated.\n\n"
           "State 1: <Initial predicate>\n/\\ x = 0\n\n"
           "State 2: <Next line 5, col 1 to line 5, col 9 of module M>\n/\\ x = 1\n\n"
           "State 3: Stuttering\n")

    def test_stuttering_marker_is_not_a_state(self):
        states, _ = runview.parse_log_trace(self.LOG)
        self.assertEqual([s["n"] for s in states], [1, 2, None])
        self.assertTrue(states[2]["stuttering"])


class StutteringCounterexample(StoreCase):
    def test_counterexample_marks_stuttering_after_last_state(self):
        d = self.make_run()
        (d / "artifacts").mkdir()
        log = d / "artifacts" / "C.log"
        log.write_text(Stuttering.LOG)
        rec = {"id": "C", "kind": "positive", "outcome": "violation", "ok": False, "log": str(log)}
        (d / "events.jsonl").write_text(json.dumps({"event": "finish", "id": "C", "result": rec}) + "\n")
        steps = runview.counterexample(d, "C")["steps"]
        self.assertEqual([s["n"] for s in steps], [1, 2, None])
        self.assertTrue(steps[-1]["stuttering"])
        self.assertEqual(steps[-1]["stutters_at"], 2)
        self.assertNotIn("back_to", steps[-1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
