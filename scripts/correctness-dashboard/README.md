# Correctness dashboard

A read-only web page for watching TLA+ model checking and VOPR simulation runs
live, from another device on the tailnet. Runs start from a terminal; the
browser can only look.

```sh
cd zig
make correctness-dashboard                       # serve (Ctrl-C stops)
make correctness-run-tla TIER=fast               # in another terminal
make correctness-run-sim SCENARIO=metadata SEEDS=500
```

Open the printed URL, for example `http://100.118.144.126:47821/`. A TLA+ run
and a simulation run can go at the same time. Each one is a separate process
that writes its own run directory.

## Commands

| Make target | What it does |
|---|---|
| `correctness-dashboard` | Serves the UI on this machine's Tailscale IPv4 and on 127.0.0.1. `PORT=47821`; `LOCAL=1` serves localhost only. |
| `correctness-run-tla` | `TIER=gate` (the default: the full run, tens of minutes), `quick`, `core`, `fast`, `heavy`, `manual`, or `negative`; or `CHECK="<id> <id>..."`; `JOBS=<n>`. |
| `correctness-run-sim` | `SCENARIO=metadata SEEDS=200`, plus optional `TRANSITIONS= WORKERS= SEED= POLICY= DIAGNOSTICS=1`. Builds `zig build vopr-build` first unless `NO_BUILD=1`. |

The scripts use only the Python standard library. The Make targets run them
with `uv run --script`; set `CORRECTNESS_PY=python3` to skip uv. They can also
be run directly, for example `server.py --help`, `run_tla.py --help`, or
`run_sim.py --help`.

## Network and access

By default the server binds two addresses: the address from `tailscale ip -4`
and `127.0.0.1`. It never binds `0.0.0.0`. If Tailscale is not available, it
serves localhost only and says so. `--host ADDR` (repeatable) overrides the
addresses.

**There is no authentication.** Anyone who can reach the address can read
every recorded run. On the tailnet, that means every device your Tailscale ACLs
let reach this machine. The server answers GET requests only, refuses
requests whose `Host` header is not one of its own addresses or names (to block
DNS rebinding), and reads only from the run store and the live TLC logs under
`zig/specs/tla/.generated/`. It cannot start or stop runs.

## Run store

Runs are kept in `zig/.correctness-runs/<run-id>/`, which is gitignored. Set
`CORRECTNESS_RUNS_DIR` to use another directory. The run id is
`<tla|sim>-<YYYYmmdd-HHMMSS>-<label>`. Delete a run's directory to remove it.

```
meta.json        kind, title, parameters, command, git rev, host, runner pid,
                 started/finished, status (running|passed|failed|cancelled|error)
output.log       the child process's terminal output
TLA+ runs:
  plan.json      the checks this run will execute (from tla-check.sh list --tsv)
  events.jsonl   tla-check.sh --events: stage, start (with live log path), finish
  results.jsonl  tla-check.sh --json, written when the run ends
  artifacts/     <check>.log and <check>.counterexample.json (TLC JSON trace)
Simulation runs:
  events.jsonl   one line for each history phase change, from the campaign's
                 history-*.progress.json files, plus harness/replay errors
  summary.json   the campaign's final summary, property, and failure lines
  artifacts/     the vopr campaign --artifact-dir (retained .voprtrace files,
                 flight recordings, results.json, results.html)
```

If a runner is killed without writing an end state, the dashboard shows the run
as `abandoned`. It checks this by looking for the runner's process id on the
same host.

## What the views show

- **Overview:** TLA+ runs and simulation runs side by side, each with its
  status, elapsed time, and progress.
- **TLA+ run:** counts, a list of unexpected results, the checks that are
  running now (with TLC's states per second and queue size, when TLC has
  printed a progress line), a models-by-checks grid, and the slowest checks.
  Click a check to see its numbers. For a violation, the counterexample opens
  as a step-by-step trace. Each step shows the action, its source line, and the
  variables that changed. Record fields that changed are shown separately.
  Lassos (liveness violations) show the state that the behavior loops back to.
- **Simulation run:** histories done out of the total, clean results and
  findings, histories in flight, histories per minute over time, and findings
  with their seed and exact replay commands. When the campaign ends, the view
  also shows property coverage and the campaign summary.

Status always has a shape and a word as well as a color. Pass is a check
mark in a circle. A caught mutant is a cross in a square. UNEXPECTED is a
triangle with an exclamation mark. Running is a spinning arc. Pending is a
dashed circle.

## Limits

- TLC prints a progress line about once a minute, so checks that take only a
  few seconds show no live progress. Only their final numbers appear.
- A campaign reports transitions and properties only when it ends. While it
  runs, the dashboard counts transitions and injected faults only for histories
  whose trace was kept (new coverage or a finding). Histories with no new
  coverage are deleted by the campaign before they can be read.
- A VOPR harness error stops the worker that hit it, so a campaign can end
  before it reaches `SEEDS`. The dashboard reports the error with its history
  and seed, and says that the campaign ended early.
- Liveness counterexamples come from the TLC log. Sets and sequences are shown
  in TLA+ notation from the log text, but the field-level diffs come from TLC's
  JSON dump, which does not tell sets and sequences apart.
