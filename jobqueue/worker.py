"""The worker: a long-running process that pulls jobs and runs them."""
import logging
import os
import signal
import socket
import threading
import time
import traceback
import uuid

from jobqueue import config, ratelimit, registry, tasks  # noqa: F401  (tasks import registers demo tasks)
from jobqueue.broker import Broker
from jobqueue.retry import compute_backoff

log = logging.getLogger("worker")


class LeaseKeeper(threading.Thread):
    """Background thread that keeps renewing a job's lease while it runs.

    Without it, any job slower than the visibility timeout would be
    re-queued while still running. If the worker dies, this thread dies
    with it, renewals stop, and the lease expires: that's the crash signal.
    After `max_runtime` we deliberately stop renewing so a *hung* job is
    eventually recovered too."""

    def __init__(self, broker: Broker, job_id: str, max_runtime: float, vt: float):
        super().__init__(daemon=True)
        self.broker, self.job_id, self.vt = broker, job_id, vt
        self.max_runtime = max_runtime
        self._halt = threading.Event()
        self._start_time = time.time()

    def run(self):
        interval = max(self.vt / 3, 0.05)
        while not self._halt.wait(interval):
            if time.time() - self._start_time > self.max_runtime:
                log.warning("job %s exceeded its timeout; no longer renewing lease", self.job_id)
                return
            self.broker.extend_lease(self.job_id, self.vt)

    def stop(self):
        self._halt.set()


class Worker:
    def __init__(self, broker: Broker | None = None, worker_id: str | None = None,
                 poll_interval: float | None = None, visibility_timeout: float | None = None):
        self.broker = broker or Broker()
        self.id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:4]}"
        self.poll = poll_interval if poll_interval is not None else config.WORKER_POLL_INTERVAL
        self.vt = visibility_timeout or config.VISIBILITY_TIMEOUT
        self.stopping = False
        self.current_job: str | None = None
        self.processed = 0

    # --------------------------------------------------------------- loop
    def run(self):
        """Main loop. SIGTERM/SIGINT finish the current job, then exit."""
        signal.signal(signal.SIGTERM, self._request_stop)
        signal.signal(signal.SIGINT, self._request_stop)
        threading.Thread(target=self._presence_loop, daemon=True).start()
        log.info("worker %s started (visibility timeout %ss)", self.id, self.vt)
        while not self.stopping:
            if self.run_one() is None:
                time.sleep(self.poll)
        log.info("worker %s stopped gracefully", self.id)

    def _request_stop(self, *_):
        self.stopping = True

    def _presence_loop(self):
        while not self.stopping:
            self.broker.worker_heartbeat(self.id, {
                "id": self.id, "pid": os.getpid(), "current_job": self.current_job,
                "processed": self.processed, "last_seen": time.time()})
            time.sleep(3)

    def run_one(self) -> str | None:
        """Reserve and process at most one job. Returns its id, or None if idle."""
        job_id = self.broker.reserve(self.id, self.vt)
        if job_id is None:
            return None
        self.current_job = job_id
        try:
            self._execute(job_id)
        finally:
            self.current_job = None
            self.processed += 1
        return job_id

    # ----------------------------------------------------------- execution
    def _execute(self, job_id: str):
        job = self.broker.get_job(job_id)
        attempt = job["attempts"]

        tdef = registry.get_task(job["type"])
        if tdef is None:
            self._record_failure(job_id, attempt, f"unknown task type '{job['type']}'")
            return

        if not ratelimit.allow(job["type"], r=self.broker.r):
            self.broker.defer(job_id, delay=1.0)      # try again next second
            log.info("rate limited %s (%s); deferred", job_id, job["type"])
            return

        ctx = registry.JobContext(job_id, job["type"], attempt, job["max_attempts"])
        keeper = LeaseKeeper(self.broker, job_id, tdef.timeout, self.vt)
        keeper.start()
        try:
            result = tdef.fn(job["payload"], ctx)
        except Exception:
            keeper.stop()
            self._record_failure(job_id, attempt, traceback.format_exc()[-2000:])
            return
        keeper.stop()
        if self.broker.complete(job_id, result):
            log.info("job %s (%s) succeeded on attempt %d", job_id, job["type"], attempt)
        else:
            log.warning("job %s finished but its lease was lost; result discarded", job_id)

    def _record_failure(self, job_id: str, attempt: int, error: str):
        retry_at = time.time() + compute_backoff(attempt)
        outcome = self.broker.fail(job_id, error, retry_at)
        label = {0: "lease lost", 1: "will retry", 2: "moved to dead-letter queue"}[outcome]
        log.warning("job %s failed on attempt %d: %s", job_id, attempt, label)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    Worker().run()


if __name__ == "__main__":
    main()
