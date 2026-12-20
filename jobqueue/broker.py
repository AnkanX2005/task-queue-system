"""The Broker: every operation on queues and jobs goes through this class.

API, workers and the scheduler all use the same Broker, so the rules of the
queue (atomic hand-off, leases, retries, DLQ) are written exactly once."""
import json
import time
import uuid
from typing import Any, Optional

from jobqueue import config, keys, lua_scripts
from jobqueue.models import ALL_STATES, JobState
from jobqueue.redis_client import get_redis


class Broker:
    def __init__(self, r=None):
        self.r = r or get_redis()
        # register_script uploads each Lua script to Redis once and then
        # calls it by hash (EVALSHA), which is faster than resending the text.
        self._reserve = self.r.register_script(lua_scripts.RESERVE)
        self._complete = self.r.register_script(lua_scripts.COMPLETE)
        self._fail = self.r.register_script(lua_scripts.FAIL)
        self._defer = self.r.register_script(lua_scripts.DEFER)
        self._extend = self.r.register_script(lua_scripts.EXTEND)
        self._promote = self.r.register_script(lua_scripts.PROMOTE)
        self._reap = self.r.register_script(lua_scripts.REAP)

    # ------------------------------------------------------------ producing
    def enqueue(self, job_type: str, payload: Optional[dict] = None,
                priority: str = "default", delay_seconds: float = 0,
                max_attempts: Optional[int] = None) -> str:
        """Create a job and put it on the right queue. Returns the job id.

        The job record and its queue entry are written in ONE transaction
        (MULTI/EXEC), so a job can never be in a queue without its record."""
        job_id = uuid.uuid4().hex
        now = time.time()
        delayed = delay_seconds > 0
        state = JobState.SCHEDULED if delayed else JobState.PENDING
        record = {
            "id": job_id, "type": job_type, "priority": priority,
            "payload": json.dumps(payload or {}), "state": state.value,
            "attempts": 0,
            "max_attempts": max_attempts or config.MAX_ATTEMPTS_DEFAULT,
            "result": "", "error": "", "worker": "",
            "created_at": now, "updated_at": now, "run_at": now + delay_seconds,
        }
        pipe = self.r.pipeline(transaction=True)
        pipe.hset(keys.job(job_id), mapping=record)
        pipe.sadd(keys.state_set(state.value), job_id)
        pipe.zadd(keys.JOBS_INDEX, {job_id: now})
        if delayed:
            pipe.zadd(keys.DELAYED, {job_id: now + delay_seconds})
        else:
            pipe.lpush(keys.queue(priority), job_id)
        pipe.execute()
        return job_id

    def claim_idempotency_key(self, key: str, job_id: str) -> Optional[str]:
        """Try to bind `key` to `job_id`. Returns None if we won, otherwise
        the job id that already owns the key (a duplicate request)."""
        k = keys.idempotency(key)
        if self.r.set(k, job_id, nx=True, ex=config.IDEMPOTENCY_TTL):
            return None
        return self.r.get(k)

    # ------------------------------------------------------------ consuming
    def reserve(self, worker_id: str, visibility_timeout: Optional[float] = None) -> Optional[str]:
        """Atomically take the most urgent ready job and lease it to us."""
        vt = visibility_timeout or config.VISIBILITY_TIMEOUT
        now = time.time()
        queue_keys = [keys.queue(p) for p in config.PRIORITIES]
        return self._reserve(keys=[keys.PROCESSING, *queue_keys],
                             args=[config.KEY_PREFIX, now, now + vt, worker_id])

    def extend_lease(self, job_id: str, visibility_timeout: Optional[float] = None) -> bool:
        vt = visibility_timeout or config.VISIBILITY_TIMEOUT
        return bool(self._extend(keys=[keys.PROCESSING], args=[job_id, time.time() + vt]))

    def complete(self, job_id: str, result: Any) -> bool:
        """Mark success. False means our lease was lost (someone else owns it)."""
        res = json.dumps(result, default=str)
        return bool(self._complete(keys=[keys.PROCESSING],
                                   args=[config.KEY_PREFIX, time.time(), job_id, res]))

    def fail(self, job_id: str, error: str, retry_at: float) -> int:
        """Record a failure. 0 = lease lost, 1 = will retry, 2 = now dead."""
        return int(self._fail(keys=[keys.PROCESSING, keys.DELAYED, keys.DLQ],
                              args=[config.KEY_PREFIX, time.time(), job_id, error, retry_at]))

    def defer(self, job_id: str, delay: float) -> bool:
        """Hand a job back for `delay` seconds without using up an attempt."""
        return bool(self._defer(keys=[keys.PROCESSING, keys.DELAYED],
                                args=[config.KEY_PREFIX, time.time(), job_id, time.time() + delay]))

    # ------------------------------------------------------- housekeeping
    def promote_due(self, limit: int = 100) -> int:
        """Move delayed/retrying jobs whose time has come into the queues."""
        return int(self._promote(keys=[keys.DELAYED],
                                 args=[config.KEY_PREFIX, time.time(), limit]))

    def reap_expired(self, limit: int = 100) -> tuple[int, int]:
        """Recover jobs whose lease expired. Returns (requeued, dead)."""
        requeued, dead = self._reap(keys=[keys.PROCESSING, keys.DLQ],
                                    args=[config.KEY_PREFIX, time.time(), limit])
        return int(requeued), int(dead)

    # ---------------------------------------------------------- reading
    @staticmethod
    def _decode(h: dict) -> dict:
        if not h:
            return {}
        out = dict(h)
        for f in ("attempts", "max_attempts"):
            out[f] = int(float(out.get(f, 0)))
        for f in ("created_at", "updated_at", "run_at", "started_at", "finished_at"):
            if out.get(f):
                out[f] = float(out[f])
        out["payload"] = json.loads(out.get("payload") or "{}")
        out["result"] = json.loads(out["result"]) if out.get("result") else None
        return out

    def get_job(self, job_id: str) -> Optional[dict]:
        return self._decode(self.r.hgetall(keys.job(job_id))) or None

    def list_jobs(self, state: Optional[str] = None, limit: int = 20) -> list[dict]:
        """Newest jobs first, optionally only those in one state."""
        ids = self.r.zrevrange(keys.JOBS_INDEX, 0, 500)
        out = []
        for job_id in ids:
            job = self.get_job(job_id)
            if job and (state is None or job["state"] == state):
                out.append(job)
                if len(out) >= limit:
                    break
        return out

    # -------------------------------------------------- dead-letter queue
    def dlq_ids(self) -> list[str]:
        return self.r.lrange(keys.DLQ, 0, -1)

    def requeue_dead(self, job_id: str) -> bool:
        """Operator action: give a dead job a fresh start (attempts reset)."""
        if self.r.lrem(keys.DLQ, 1, job_id) == 0:
            return False
        job = self.get_job(job_id)
        pipe = self.r.pipeline(transaction=True)
        pipe.srem(keys.state_set(JobState.DEAD.value), job_id)
        pipe.sadd(keys.state_set(JobState.PENDING.value), job_id)
        pipe.hset(keys.job(job_id), mapping={
            "state": JobState.PENDING.value, "attempts": 0, "error": "",
            "updated_at": time.time()})
        pipe.lpush(keys.queue(job["priority"]), job_id)
        pipe.execute()
        return True

    # ------------------------------------------------------- monitoring
    def worker_heartbeat(self, worker_id: str, info: dict, ttl: int = 15) -> None:
        self.r.set(keys.worker(worker_id), json.dumps(info), ex=ttl)

    def stats(self) -> dict:
        r = self.r
        workers = []
        for k in r.scan_iter(match=f"{config.KEY_PREFIX}worker:*"):
            raw = r.get(k)
            if raw:
                workers.append(json.loads(raw))
        return {
            "queues": {p: r.llen(keys.queue(p)) for p in config.PRIORITIES},
            "delayed": r.zcard(keys.DELAYED),
            "processing": r.zcard(keys.PROCESSING),
            "dlq": r.llen(keys.DLQ),
            "states": {s: r.scard(keys.state_set(s)) for s in ALL_STATES},
            "workers": sorted(workers, key=lambda w: w["id"]),
            "time": time.time(),
        }
