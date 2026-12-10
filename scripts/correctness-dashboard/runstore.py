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

"""Run-store layout shared by the runners (writers) and the server (reader).

A run is a directory <runs>/<run-id>/ holding meta.json plus kind-specific
files. Runners own every write; the dashboard server only reads.
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

FORMAT = "correctness-run-v1"
HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
ZIG_DIR = REPO / "zig"
RUN_ID_RE = re.compile(r"^(tla|sim)-[0-9]{8}-[0-9]{6}-[A-Za-z0-9._-]{1,64}$")
# VOPR history phases after which a history does not change again.
SIM_TERMINAL_PHASES = frozenset({"completed_clean", "completed_finding", "completed_duplicate", "replay_diverged"})


def runs_dir() -> Path:
    override = os.environ.get("CORRECTNESS_RUNS_DIR")
    return Path(override).resolve() if override else ZIG_DIR / ".correctness-runs"


def new_run_dir(kind: str, label: str) -> Path:
    slug = re.sub(r"[^A-Za-z0-9._-]+", "-", label).strip("-")[:48] or kind
    stamp = _dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    base = runs_dir()
    base.mkdir(parents=True, exist_ok=True)
    for n in range(100):
        run_id = f"{kind}-{stamp}-{slug}" + (f".{n}" if n else "")
        path = base / run_id
        try:
            path.mkdir()
            return path
        except FileExistsError:
            continue
    raise RuntimeError("could not allocate a run directory")


def write_json_atomic(path: Path, value) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    os.replace(tmp, path)


def read_json(path: Path, default=None):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return default


def append_jsonl(path: Path, value, lock: threading.Lock | None = None) -> None:
    line = json.dumps(value, separators=(",", ":")) + "\n"
    with lock or contextlib.nullcontext(), path.open("a") as f:
        f.write(line)


def git_info() -> dict:
    def git(*args: str) -> str:
        try:
            return subprocess.run(["git", *args], cwd=REPO, capture_output=True, text=True, timeout=10).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""

    # The checkout's state when the run started; it does not identify an
    # executable built earlier (see run_sim's binary_older_than_commit).
    commit_time = git("log", "-1", "--format=%ct", "HEAD")
    return {
        "rev": git("rev-parse", "--short=12", "HEAD"),
        "branch": git("rev-parse", "--abbrev-ref", "HEAD"),
        "dirty": bool(git("status", "--porcelain", "--untracked-files=no")),
        "commit_time": int(commit_time) if commit_time.isdigit() else None,
    }


def base_meta(kind: str, run_dir: Path, title: str, params: dict, command: list[str]) -> dict:
    return {
        "format": FORMAT,
        "kind": kind,
        "id": run_dir.name,
        "title": title,
        "params": params,
        "command": command,
        "cwd": str(ZIG_DIR),
        "host": socket.gethostname(),
        "runner_pid": os.getpid(),
        "git": git_info(),
        "started": time.time(),
        "finished": None,
        "status": "running",
        "exit_code": None,
    }


class ChildRun:
    """Run a child process, tee its output to the terminal and output.log,
    and forward Ctrl-C/SIGTERM so the run ends as `cancelled`, not orphaned."""

    def __init__(self, command: list[str], cwd: Path, log_path: Path, on_line=None, echo=None):
        self.echo = echo or (lambda line: True)  # which lines to also show on the terminal
        self.command = command
        self.cwd = cwd
        self.log_path = log_path
        self.on_line = on_line
        self.cancelled = False
        self.proc: subprocess.Popen | None = None

    def _forward(self, signum, _frame):
        self.cancelled = True
        if self.proc and self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except OSError:
                pass

    def run(self) -> int:
        old_int = signal.signal(signal.SIGINT, self._forward)
        old_term = signal.signal(signal.SIGTERM, self._forward)
        try:
            with self.log_path.open("w") as log:
                # Own process group: the forwarded signal reaches TLC/xargs
                # children too, and terminal Ctrl-C is handled exactly once.
                self.proc = subprocess.Popen(
                    self.command, cwd=self.cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL, text=True, bufsize=1, start_new_session=True,
                )
                assert self.proc.stdout is not None
                for line in self.proc.stdout:
                    if self.echo(line):
                        sys.stdout.write(line)
                        sys.stdout.flush()
                    log.write(line)
                    log.flush()
                    if self.on_line:
                        self.on_line(line.rstrip("\n"))
                return self.proc.wait()
        finally:
            signal.signal(signal.SIGINT, old_int)
            signal.signal(signal.SIGTERM, old_term)


def finish_meta(meta_path: Path, meta: dict, status: str, exit_code: int | None, **extra) -> None:
    meta.update(extra)
    meta["status"] = status
    meta["exit_code"] = exit_code
    meta["finished"] = time.time()
    write_json_atomic(meta_path, meta)


def finish_verdict(run_dir: Path, meta: dict, status: str, exit_code: int | None, reasons: list[str]) -> int:
    """Record a runner's verdict in meta.json, print it, and return the runner's
    exit status (non-zero when the run failed, even if the child exited 0)."""
    failed = status == "failed"
    extra = {"verdict_reasons": reasons} if failed else {}
    finish_meta(run_dir / "meta.json", meta, status, exit_code, **extra)
    detail = f"; {'; '.join(reasons)}" if failed else ""
    print(f"correctness run {run_dir.name}: {status} (exit {exit_code}{detail})", flush=True)
    return exit_code if exit_code else (1 if failed else 0)


def pid_alive(pid) -> bool:
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except (PermissionError, ValueError, TypeError):
        return True
    return True
