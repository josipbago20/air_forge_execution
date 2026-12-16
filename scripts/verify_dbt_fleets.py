"""Gate: the dbt fleet launcher (dbt_fleets.py) with real processes and signals.

    .venv/bin/python scripts/verify_dbt_fleets.py

A fake backend serves ``GET /api/v1/worker/dbt/queues``; the launcher runs as a
real process and starts a stand-in for the worker (a script that records its
environment, traps SIGTERM and "finishes its run" before it leaves) in place of
``python -m main``. Checked: one fleet per queue with its own queue and
instance id and no exporter port; a new queue gets a fleet without the others
restarting; a queue no dbt project names any more has its fleet stopped by
SIGTERM, and a fleet is never started twice for one queue; a fleet that dies is
started again and takes its orphans with it; the backend away or without the
route keeps what runs; SIGTERM drains every fleet before the launcher exits,
and a second SIGTERM is passed on. Statically: ``airforge_worker/`` and
``deploy/job-base.Dockerfile`` are unchanged against ``main``.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import dbt_fleets  # noqa: E402

PASSED = FAILED = 0


def check(name: str, ok: bool, detail: object = "") -> None:
    global PASSED, FAILED
    if ok:
        PASSED += 1
        print(f"  ok    {name}")
    else:
        FAILED += 1
        print(f"  FAIL  {name}  {detail}")


# What stands in for `python -m main`: writes <queue>.<pid>.json on start,
# <queue>.<pid>.term on SIGTERM, then waits DRAIN seconds ("its run finishes")
# unless a second SIGTERM arrives; a file <queue>.crash makes it exit 1 at once.
STAND_IN = r"""
import json, os, signal, sys, time
out = os.environ["FLEET_OUT"]; q = os.environ["WORKER_QUEUE_ID"]; pid = os.getpid()
if os.path.exists(f"{out}/{q}.crash"):
    child = os.fork()
    if child == 0:           # an orphan worker process the supervisor leaves behind
        open(f"{out}/{q}.orphan", "w").write(str(os.getpid())); time.sleep(600); os._exit(0)
    time.sleep(0.3); os.remove(f"{out}/{q}.crash"); sys.exit(1)
json.dump({k: os.environ.get(k) for k in ("WORKER_QUEUE_ID", "WORKER_INSTANCE_ID", "WORKER_PROMETHEUS_PORT",
                                           "WORKER_JOB_IMAGE", "WORKER_POOL_SIZE")},
          open(f"{out}/{q}.{pid}.json", "w"))
terms = []
def on_term(signum, frame):
    terms.append(time.time()); open(f"{out}/{q}.{pid}.term", "a").write("x")
signal.signal(signal.SIGTERM, on_term)
while not terms:
    time.sleep(0.05)
deadline = time.time() + float(os.environ.get("FLEET_DRAIN", "1.0"))
while time.time() < deadline and len(terms) < 2:
    time.sleep(0.05)
open(f"{out}/{q}.{pid}.done", "w").write("dropped" if len(terms) > 1 else "drained")
"""


class Backend:
    def __init__(self) -> None:
        self.queues: list[str] = []
        self.status = 200
        self.tokens: list[str | None] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                outer.tokens.append(self.headers.get("X-Worker-Token"))
                if self.path != "/api/v1/worker/dbt/queues" or outer.status != 200:
                    self.send_response(outer.status if outer.status != 200 else 404)
                    self.end_headers()
                    return
                body = json.dumps({"queue_ids": outer.queues, "poll_seconds": 0.3}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):  # quiet
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


def wait(predicate, timeout: float = 15.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


def main() -> int:
    out = Path(tempfile.mkdtemp(prefix="airforge-dbt-fleets-"))
    stand_in = out / "stand_in.py"
    stand_in.write_text(STAND_IN)
    backend = Backend()
    qa, qb, qc = "aaaaaaaa-0000-4000-8000-000000000001", "bbbbbbbb-0000-4000-8000-000000000002", \
        "cccccccc-0000-4000-8000-000000000003"

    def starts(q: str) -> list[Path]:
        return sorted(out.glob(f"{q}.*.json"), key=lambda p: p.stat().st_mtime)

    def pid_of(path: Path) -> int:
        return int(path.name.split(".")[1])

    def launch(drain: str = "1.0") -> subprocess.Popen:
        driver = (
            "import sys, logging; sys.path.insert(0, %r); import dbt_fleets as f\n"
            "logging.basicConfig(level=logging.INFO, format='%%(message)s')\n"
            "f.RESTART_PAUSE_SECONDS = 0.5\n"
            "f.Launcher(fetch=lambda: f.fetch_queues(%r, 'tok-123'), command=[sys.executable, %r]).run()\n"
        ) % (str(ROOT), backend.url, str(stand_in))
        env = {**os.environ, "FLEET_OUT": str(out), "FLEET_DRAIN": drain, "WORKER_INSTANCE_ID": "inst",
               "WORKER_JOB_IMAGE": "airforge/job-dbt:t", "WORKER_POOL_SIZE": "1", "WORKER_PROMETHEUS_PORT": "9100"}
        env.pop("WORKER_QUEUE_ID", None)
        return subprocess.Popen([sys.executable, "-c", driver], env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)

    print("fleets per queue")
    launcher = launch()
    time.sleep(1.2)
    check("no queue named: nothing is started", not list(out.glob("*.json")) and launcher.poll() is None)
    check("the launcher sends the worker token", backend.tokens and set(backend.tokens) == {"tok-123"}, backend.tokens[:3])
    backend.queues = [qa, qb]
    check("two queues named → two fleets", wait(lambda: len(starts(qa)) == 1 and len(starts(qb)) == 1))
    env_a = json.loads(starts(qa)[0].read_text())
    env_b = json.loads(starts(qb)[0].read_text())
    check("each fleet has its own queue id", env_a["WORKER_QUEUE_ID"] == qa and env_b["WORKER_QUEUE_ID"] == qb, (env_a, env_b))
    check("each fleet has its own instance id, under the launcher's",
          env_a["WORKER_INSTANCE_ID"] == f"inst-dbt-{qa}" and env_b["WORKER_INSTANCE_ID"] == f"inst-dbt-{qb}", (env_a, env_b))
    check("the pool exporter is off in a fleet, the rest of the environment is passed on",
          env_a["WORKER_PROMETHEUS_PORT"] == "0" and env_a["WORKER_JOB_IMAGE"] == "airforge/job-dbt:t"
          and env_a["WORKER_POOL_SIZE"] == "1", env_a)
    pid_a, pid_b = pid_of(starts(qa)[0]), pid_of(starts(qb)[0])

    backend.queues = [qa, qb, qc]
    check("a third queue gets a fleet", wait(lambda: len(starts(qc)) == 1))
    time.sleep(0.8)
    check("the other fleets were not restarted for it",
          len(starts(qa)) == 1 and len(starts(qb)) == 1 and alive(pid_a) and alive(pid_b))

    print("a queue no dbt project names any more")
    backend.queues = [qa, qc]
    check("its fleet gets SIGTERM", wait(lambda: (out / f"{qb}.{pid_b}.term").exists()))
    backend.queues = [qa, qb, qc]          # named again while the old fleet still finishes its run
    time.sleep(0.5)
    check("no second fleet while the first still drains", len(starts(qb)) == 1 and alive(pid_b), starts(qb))
    check("the old fleet finished its run, then a new one started",
          wait(lambda: (out / f"{qb}.{pid_b}.done").exists() and len(starts(qb)) == 2)
          and (out / f"{qb}.{pid_b}.done").read_text() == "drained", starts(qb))
    check("the new fleet started after the old one had left",
          starts(qb)[1].stat().st_mtime >= (out / f"{qb}.{pid_b}.done").stat().st_mtime)

    print("a fleet that dies")
    (out / f"{qa}.crash").write_text("x")
    os.kill(pid_a, signal.SIGKILL)
    check("it is started again", wait(lambda: len(starts(qa)) == 2), starts(qa))
    orphan = out / f"{qa}.orphan"
    check("the first restart crashed again and left a process behind", wait(orphan.exists), list(out.iterdir()))
    orphan_pid = int(orphan.read_text())
    check("what a dead fleet left behind is killed", wait(lambda: not alive(orphan_pid)), orphan_pid)

    print("the backend away, or without the route")
    before = {q: len(starts(q)) for q in (qa, qb, qc)}
    backend.status = 503
    time.sleep(1.2)
    check("backend errors keep every fleet running",
          all(len(starts(q)) == before[q] and alive(pid_of(starts(q)[-1])) for q in (qa, qb, qc)))
    backend.status = 404
    time.sleep(1.2)
    check("a backend without the route keeps them too",
          all(len(starts(q)) == before[q] and alive(pid_of(starts(q)[-1])) for q in (qa, qb, qc)))
    backend.status = 200

    print("stop")
    time.sleep(1.5)
    pids = {q: pid_of(starts(q)[-1]) for q in (qa, qb, qc)}
    t0 = time.time()
    launcher.send_signal(signal.SIGTERM)
    check("SIGTERM reaches every fleet", wait(lambda: all((out / f"{q}.{p}.term").exists() for q, p in pids.items())))
    check("the launcher waits while they finish their runs", launcher.poll() is None and time.time() - t0 < 0.9)
    launcher.wait(timeout=15)
    took = time.time() - t0
    check("it exits 0 once every fleet has drained",
          launcher.returncode == 0 and all((out / f"{q}.{p}.done").read_text() == "drained" for q, p in pids.items())
          and took >= 0.9, (launcher.returncode, took))
    log = launcher.stdout.read()
    check("the log names queues and says what happened, without the token",
          "Serving 2 dbt queue(s)" in log and "starting it again" in log and "Bye." in log and "tok-123" not in log, log[-600:])
    check("backend problems are logged once each, not once per poll",
          log.count("Could not ask the backend") == 1 and log.count("does not list the queues") == 1, log[-900:])

    print("a second SIGTERM")
    for path in out.glob("*.json"):
        path.unlink()
    backend.queues = [qa]
    launcher = launch(drain="30")
    check("a fleet is up", wait(lambda: len(starts(qa)) == 1))
    pid = pid_of(starts(qa)[0])
    launcher.send_signal(signal.SIGTERM)
    wait(lambda: (out / f"{qa}.{pid}.term").exists())
    time.sleep(0.6)
    check("still draining after the first", launcher.poll() is None)
    launcher.send_signal(signal.SIGTERM)
    launcher.wait(timeout=15)
    check("the second SIGTERM is passed on and the launcher exits",
          launcher.returncode == 0 and (out / f"{qa}.{pid}.done").read_text() == "dropped")

    print("static")
    diff = subprocess.run(["git", "diff", "--stat", "main", "--", "airforge_worker", "deploy/job-base.Dockerfile"],
                          cwd=ROOT, capture_output=True, text=True)
    check("airforge_worker/ and job-base.Dockerfile are unchanged against main",
          diff.returncode == 0 and not diff.stdout.strip(), diff.stdout or diff.stderr)
    env = dbt_fleets.fleet_env({"A": "1"}, qa)
    check("without an instance id the fleets still get distinct ones", env["WORKER_INSTANCE_ID"] == f"airforge-dbt-{qa}", env)

    print(f"\n{PASSED} passed, {FAILED} failed")
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
