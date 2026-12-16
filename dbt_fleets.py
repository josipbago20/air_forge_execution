"""dbt worker fleets, without a queue id set by hand.

Run it::

    python -m dbt_fleets

A dbt fleet is a second deployment of the unchanged worker that drains one
AirForge queue with the dbt job image (``WORKER_QUEUE_ID``, see
deploy/DEPLOY.md, "A dbt worker fleet"). A dbt project names one of its
AirForge project's own queues, so an install with dbt projects in several
AirForge projects needs one fleet per queue, and somebody has to carry each
queue's id from the web app into a worker's environment.

This launcher does that carrying. It asks the backend which queues dbt projects
name (``GET /api/v1/worker/dbt/queues``, the worker token) and keeps one stock
worker deployment — ``python -m main``, exactly what a hand-configured fleet
runs — alive per queue:

* a queue a dbt project starts to name gets a fleet within one poll;
* a queue no dbt project names any more has its fleet stopped, which finishes
  its current run first;
* a fleet that exits is started again, with a growing pause;
* SIGTERM stops every fleet the same way and waits for them, so the
  container's stop grace covers a running dbt run as it does for the ordinary
  workers. A second SIGTERM is passed on too: the fleets then drop their runs.

Every fleet gets the launcher's environment plus its own ``WORKER_QUEUE_ID``
and ``WORKER_INSTANCE_ID`` (``<WORKER_INSTANCE_ID>-dbt-<queue id>``): a fleet's
startup cleanup removes the run containers labelled with its instance id, and
must never see another fleet's. Pool size, job image and per-run caps are the
ordinary ``WORKER_*`` settings, the same for every queue. ``airforge_worker/``
is not involved: the launcher only starts and stops processes.

The AirForge Console runs this as its ``worker-dbt`` service. A droplet with
one dbt queue can keep using ``airforge-worker-dbt.service`` with a fixed
``WORKER_QUEUE_ID``.
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from typing import Callable

logger = logging.getLogger("airforge.dbt_fleets")

# Until the backend says how often to ask (and when it cannot be reached).
DEFAULT_POLL_SECONDS = 10.0
# A backend without the route (an AirForge version before dbt fleets) is asked rarely.
UNSUPPORTED_POLL_SECONDS = 60.0
# A fleet that exits by itself is started again after this long, doubling up
# to the cap; a fleet that stayed up this long starts from the first pause again.
RESTART_PAUSE_SECONDS = 5.0
RESTART_PAUSE_MAX_SECONDS = 60.0
STABLE_AFTER_SECONDS = 60.0


class Unsupported(Exception):
    """The backend has no dbt queues route."""


def fetch_queues(backend_url: str, token: str, *, timeout: float = 10.0) -> tuple[list[str], float]:
    """The queues dbt projects name, and how often the backend wants to be asked."""
    import httpx

    resp = httpx.get(
        f"{backend_url.rstrip('/')}/api/v1/worker/dbt/queues",
        headers={"X-Worker-Token": token},
        timeout=timeout,
    )
    if resp.status_code == 404:
        raise Unsupported()
    resp.raise_for_status()
    body = resp.json()
    return [str(q) for q in body.get("queue_ids") or []], float(body.get("poll_seconds") or DEFAULT_POLL_SECONDS)


def fleet_env(base: dict[str, str], queue_id: str) -> dict[str, str]:
    """One fleet's environment: the launcher's, its queue, and an instance id
    of its own. The pool exporter is off: several fleets in one container
    cannot share its port."""
    instance = base.get("WORKER_INSTANCE_ID", "").strip() or "airforge"
    return {
        **base,
        "WORKER_QUEUE_ID": queue_id,
        "WORKER_INSTANCE_ID": f"{instance}-dbt-{queue_id}",
        "WORKER_PROMETHEUS_PORT": "0",
    }


@dataclass
class Fleet:
    queue_id: str
    proc: subprocess.Popen | None = None
    started_at: float = 0.0
    # No queue names it any more (or the launcher stops): finish and leave.
    retiring: bool = False
    pause: float = field(default_factory=lambda: RESTART_PAUSE_SECONDS)
    restart_at: float = 0.0


@dataclass
class Launcher:
    fetch: Callable[[], tuple[list[str], float]]
    command: list[str] = field(default_factory=lambda: [sys.executable, "-m", "main"])
    env: dict[str, str] = field(default_factory=lambda: dict(os.environ))
    clock: Callable[[], float] = time.monotonic
    fleets: dict[str, Fleet] = field(default_factory=dict)
    poll_seconds: float = DEFAULT_POLL_SECONDS
    stopping: bool = False
    _last_problem: str = ""

    # ── One fleet ─────────────────────────────────────────────────────────────
    def _start(self, fleet: Fleet) -> None:
        # Its own session: a signal reaches a fleet only when the launcher
        # passes it on, and a fleet that died leaves no worker process behind
        # (see _bury).
        fleet.proc = subprocess.Popen(self.command, env=fleet_env(self.env, fleet.queue_id), start_new_session=True)
        fleet.started_at = self.clock()
        logger.info("Queue %s: started a dbt fleet (pid %s)", fleet.queue_id, fleet.proc.pid)

    @staticmethod
    def _signal(fleet: Fleet, signum: int) -> None:
        if fleet.proc is not None and fleet.proc.poll() is None:
            try:
                fleet.proc.send_signal(signum)
            except ProcessLookupError:
                pass

    @staticmethod
    def _bury(fleet: Fleet) -> None:
        """A fleet's supervisor is gone: take whatever it left with it. A worker
        process that outlived its supervisor would keep claiming runs, and the
        next fleet's startup cleanup would remove its run's container."""
        try:
            os.killpg(fleet.proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        fleet.proc = None

    # ── One pass ──────────────────────────────────────────────────────────────
    def reconcile(self, wanted: list[str] | None) -> None:
        """Bring the fleets in line with ``wanted`` (None: the backend did not
        answer, so keep what runs)."""
        now = self.clock()
        if wanted is not None and not self.stopping:
            for queue_id in wanted:
                fleet = self.fleets.get(queue_id)
                if fleet is None:
                    self.fleets[queue_id] = fleet = Fleet(queue_id)
                    self._start(fleet)
                elif fleet.retiring and fleet.proc is None:
                    # Named again after its fleet had finished leaving.
                    fleet.retiring = False
                    self._start(fleet)
            for queue_id, fleet in self.fleets.items():
                if queue_id not in wanted and not fleet.retiring:
                    fleet.retiring = True
                    logger.info("Queue %s: no dbt project names it any more, stopping its fleet "
                                "(a running dbt run finishes first)", queue_id)
                    self._signal(fleet, signal.SIGTERM)
        for queue_id, fleet in list(self.fleets.items()):
            if fleet.proc is not None and fleet.proc.poll() is not None:
                code = fleet.proc.returncode
                self._bury(fleet)
                if fleet.retiring or self.stopping:
                    logger.info("Queue %s: its fleet stopped", queue_id)
                else:
                    if now - fleet.started_at >= STABLE_AFTER_SECONDS:
                        fleet.pause = RESTART_PAUSE_SECONDS
                    fleet.restart_at = now + fleet.pause
                    logger.warning("Queue %s: its fleet exited (code %s); starting it again in %.0f s",
                                   queue_id, code, fleet.pause)
                    fleet.pause = min(fleet.pause * 2, RESTART_PAUSE_MAX_SECONDS)
            if fleet.proc is None:
                if self.stopping or (fleet.retiring and wanted is not None and queue_id not in wanted):
                    del self.fleets[queue_id]
                elif not fleet.retiring and now >= fleet.restart_at:
                    self._start(fleet)

    def poll(self) -> list[str] | None:
        try:
            wanted, self.poll_seconds = self.fetch()
        except Unsupported:
            self._problem("This AirForge version does not list the queues dbt projects name "
                          "(no GET /worker/dbt/queues): there is nothing to serve.")
            self.poll_seconds = UNSUPPORTED_POLL_SECONDS
            return None
        except Exception as exc:  # noqa: BLE001 - keep what runs, ask again
            self._problem(f"Could not ask the backend which queues dbt projects name: {exc}")
            return None
        if self._last_problem:
            logger.info("The backend answers again.")
            self._last_problem = ""
        return wanted

    def _problem(self, text: str) -> None:
        if text != self._last_problem:  # once per problem, not once per poll
            logger.warning(text)
            self._last_problem = text

    # ── The loop ──────────────────────────────────────────────────────────────
    def stop(self, signum: int = signal.SIGTERM) -> None:
        """Ask every fleet to finish its run and leave; called again, pass the
        signal on once more (a fleet then drops its runs)."""
        if not self.stopping:
            logger.info("Shutting down: %d dbt fleet(s) finish their current runs", len(self.fleets))
        else:
            logger.warning("Second signal: the dbt fleets drop their runs")
        self.stopping = True
        for fleet in self.fleets.values():
            fleet.retiring = True
            self._signal(fleet, signal.SIGTERM)

    def run(self, sleep: Callable[[float], None] = time.sleep) -> None:
        signal.signal(signal.SIGTERM, lambda signum, frame: self.stop(signum))
        signal.signal(signal.SIGINT, lambda signum, frame: self.stop(signum))
        logger.info("dbt fleets: one worker deployment per queue a dbt project names")
        served: list[str] | None = None
        next_poll = 0.0
        while True:
            if self.stopping:
                self.reconcile(None)
                if not self.fleets:
                    break
                sleep(0.5)
                continue
            wanted = None
            if self.clock() >= next_poll:
                wanted = self.poll()
                next_poll = self.clock() + self.poll_seconds
                if wanted is not None and sorted(wanted) != served:
                    served = sorted(wanted)
                    logger.info("Serving %d dbt queue(s)%s", len(served), ": " + ", ".join(served) if served else "")
            self.reconcile(wanted)
            sleep(1.0)
        logger.info("All dbt fleets stopped. Bye.")


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-8s [dbt-fleets] %(name)s: %(message)s",
    )
    # The launcher asks every few seconds; one line per question would be most
    # of this service's log. A failed question is logged by the launcher itself.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    backend_url = os.environ.get("BACKEND_URL", "http://127.0.0.1:8001")
    token = os.environ.get("WORKER_API_TOKEN", "")
    Launcher(fetch=lambda: fetch_queues(backend_url, token)).run()


if __name__ == "__main__":
    main()
