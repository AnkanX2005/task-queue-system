"""Per-job-type rate limiting shared by all workers (fixed-window counter)."""
import time

from jobqueue import config, keys
from jobqueue.redis_client import get_redis


def allow(job_type: str, now: float | None = None, r=None) -> bool:
    """True if one more `job_type` job may start during the current second.

    How: one Redis counter per (type, second). INCR is atomic, so even with
    50 workers the count is exact. EXPIRE cleans old counters up by itself.
    Types without a configured limit are always allowed."""
    limit = config.RATE_LIMITS.get(job_type)
    if not limit:
        return True
    r = r or get_redis()
    second = int(now if now is not None else time.time())
    key = keys.rate(job_type, second)
    pipe = r.pipeline()
    pipe.incr(key)
    pipe.expire(key, 5)
    count, _ = pipe.execute()
    return count <= limit
