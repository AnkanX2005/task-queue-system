"""The scheduler: the queue's housekeeping process.

Each tick (once per second) it:
  1. promotes delayed / retrying jobs whose time has come,
  2. reaps jobs whose lease expired (crashed workers),
  3. fires cron schedules that are due.
It is safe to run several copies: every step is atomic or lock-guarded."""
import json
import logging
import signal
import time
from datetime import datetime, timezone

from croniter import croniter

from jobqueue import keys
from jobqueue.broker import Broker

log = logging.getLogger("scheduler")


def next_run_after(cron: str, ts: float) -> float:
    """Next UTC timestamp strictly after `ts` matching the cron expression."""
    start = datetime.fromtimestamp(ts, tz=timezone.utc)
    return croniter(cron, start).get_next(float)


def add_schedule(broker: Broker, name: str, cron: str, job_type: str,
                 payload: dict, priority: str = "default", now: float | None = None) -> dict:
    if not croniter.is_valid(cron):
        raise ValueError(f"invalid cron expression: {cron!r}")
    now = now if now is not None else time.time()
    sched = {"name": name, "cron": cron, "type": job_type, "payload": payload,
             "priority": priority, "next_run": next_run_after(cron, now), "last_run": None}
    broker.r.hset(keys.SCHEDULES, name, json.dumps(sched))
    return sched


def list_schedules(broker: Broker) -> list[dict]:
    return [json.loads(v) for v in broker.r.hvals(keys.SCHEDULES)]


def delete_schedule(broker: Broker, name: str) -> bool:
    return broker.r.hdel(keys.SCHEDULES, name) == 1


def fire_due_schedules(broker: Broker, now: float | None = None) -> int:
    """Enqueue a job for every schedule that is due. Returns how many fired.

    Exactly-once per tick: we SET NX a lock named after (schedule, due-time).
    If two schedulers race, only one wins the lock and enqueues.
    Missed ticks (scheduler was down) are skipped, not replayed."""
    now = now if now is not None else time.time()
    fired = 0
    for sched in list_schedules(broker):
        if sched["next_run"] > now:
            continue
        if not broker.r.set(keys.cron_lock(sched["name"], sched["next_run"]), "1", nx=True, ex=3600):
            continue
        broker.enqueue(sched["type"], sched["payload"], sched["priority"])
        sched["last_run"] = now
        sched["next_run"] = next_run_after(sched["cron"], now)
        broker.r.hset(keys.SCHEDULES, sched["name"], json.dumps(sched))
        fired += 1
    return fired


class Scheduler:
    def __init__(self, broker: Broker | None = None, interval: float = 1.0):
        self.broker = broker or Broker()
        self.interval = interval
        self.stopping = False

    def tick(self, now: float | None = None) -> dict:
        promoted = self.broker.promote_due()
        requeued, dead = self.broker.reap_expired()
        fired = fire_due_schedules(self.broker, now)
        if requeued or dead:
            log.warning("reaped expired leases: %d requeued, %d dead-lettered", requeued, dead)
        return {"promoted": promoted, "requeued": requeued, "dead": dead, "fired": fired}

    def run(self):
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "stopping", True))
        signal.signal(signal.SIGINT, lambda *_: setattr(self, "stopping", True))
        log.info("scheduler started")
        while not self.stopping:
            self.tick()
            time.sleep(self.interval)
        log.info("scheduler stopped")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    Scheduler().run()


if __name__ == "__main__":
    main()
