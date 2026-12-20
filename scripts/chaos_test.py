#!/usr/bin/env python3
"""Chaos test: prove no job is lost while workers are being murdered.

What it does
  1. Starts a scheduler and several REAL worker processes.
  2. Enqueues hundreds of jobs, including ones that crash their own worker
     (`crash_once`), a "poison pill" that ALWAYS crashes (`poison`), and a
     job that always raises (`always_fail`).
  3. While jobs run, randomly kills workers with SIGKILL (kill -9) and
     replaces them.
  4. Waits until every job is finished, then checks the guarantees.

Run:  python scripts/chaos_test.py            (needs Redis on localhost)
"""
import os
import random
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/14")   # separate test DB
os.environ.update(VISIBILITY_TIMEOUT="2", BACKOFF_BASE="0.2", BACKOFF_CAP="1",
                  OUTPUT_DIR="/tmp/jobqueue-chaos-output")
sys.path.insert(0, ROOT)

from jobqueue import config, keys               # noqa: E402
from jobqueue.broker import Broker              # noqa: E402
from jobqueue.redis_client import get_redis     # noqa: E402

N_WORKERS = int(os.getenv("CHAOS_WORKERS", "4"))
N_JOBS = int(os.getenv("CHAOS_JOBS", "150"))
N_CRASHERS = 5
TIME_LIMIT = 120


def spawn(module: str) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-m", module], cwd=ROOT, env=os.environ.copy(),
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main() -> int:
    r = get_redis()
    r.flushdb()
    broker = Broker()

    ids_normal = [broker.enqueue("record_effect", {"work_seconds": 0.05}, max_attempts=6)
                  for _ in range(N_JOBS)]
    ids_crash = [broker.enqueue("crash_once", max_attempts=6) for _ in range(N_CRASHERS)]
    poison = broker.enqueue("poison", max_attempts=3)
    failing = broker.enqueue("always_fail", max_attempts=3)
    everything = ids_normal + ids_crash + [poison, failing]
    print(f"enqueued {len(everything)} jobs; starting {N_WORKERS} workers + scheduler")

    scheduler = spawn("jobqueue.scheduler")
    workers = [spawn("jobqueue.worker") for _ in range(N_WORKERS)]
    kills, respawns = 0, 0
    start, last_kill = time.time(), time.time()

    try:
        while time.time() - start < TIME_LIMIT:
            s = broker.stats()["states"]
            if s["succeeded"] + s["dead"] == len(everything):
                break
            # replace workers that died (crash tasks kill their own worker)
            for i, w in enumerate(workers):
                if w.poll() is not None:
                    workers[i] = spawn("jobqueue.worker")
                    respawns += 1
            # murder a random worker every ~1.5 s
            if time.time() - last_kill > 1.5:
                victim = random.choice(workers)
                if victim.poll() is None:
                    victim.send_signal(signal.SIGKILL)
                    kills += 1
                last_kill = time.time()
            time.sleep(0.2)
    finally:
        for p in [scheduler, *workers]:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        time.sleep(0.5)
        for p in [scheduler, *workers]:
            if p.poll() is None:
                p.kill()

    # ------------------------------------------------------------ verify
    states = {j: broker.get_job(j)["state"] for j in everything}
    effects = r.smembers(f"{config.KEY_PREFIX}chaos:effects")
    runs = {k: int(v) for k, v in r.hgetall(f"{config.KEY_PREFIX}chaos:runs").items()}
    dupes = sum(1 for v in runs.values() if v > 1)
    checks = {
        "no job lost (every job reached a final state)": all(s in ("succeeded", "dead") for s in states.values()),
        "all normal jobs succeeded": all(states[j] == "succeeded" for j in ids_normal),
        "crash_once jobs recovered after their worker died": all(states[j] == "succeeded" for j in ids_crash),
        "poison pill ended in the DLQ (did not loop forever)": states[poison] == "dead",
        "always_fail ended in the DLQ": states[failing] == "dead",
        "every effect applied exactly once (idempotent)": len(effects) == N_JOBS,
        "nothing left in flight": r.zcard(keys.PROCESSING) == 0,
    }
    print(f"\nworkers killed with SIGKILL: {kills} | respawned after self-crash: {respawns}")
    print(f"jobs that executed more than once (at-least-once in action): {dupes}")
    print(f"finished in {time.time() - start:.1f}s\n")
    ok = True
    for name, passed in checks.items():
        print(("PASS  " if passed else "FAIL  ") + name)
        ok &= passed
    r.flushdb()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
