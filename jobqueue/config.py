"""Central configuration. Every tunable value lives here and can be
overridden with an environment variable, so the same code runs on a laptop,
in Docker, and in tests without editing any file."""
import os

# Where Redis lives. Format: redis://host:port/db_number
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# Every Redis key we create starts with this, so we never collide with
# other applications sharing the same Redis.
KEY_PREFIX = os.getenv("KEY_PREFIX", "tq:")

# Priority names in the order workers check them (first = most urgent).
PRIORITIES = ("high", "default", "low")

# How long (seconds) a worker may hold a job before we assume it crashed.
# Workers "renew the lease" while healthy, so this can be short.
VISIBILITY_TIMEOUT = float(os.getenv("VISIBILITY_TIMEOUT", "30"))

# Retry policy: delay = min(CAP, BASE * 2**(attempt-1)), then jitter.
MAX_ATTEMPTS_DEFAULT = int(os.getenv("MAX_ATTEMPTS", "4"))
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "2"))
BACKOFF_CAP = float(os.getenv("BACKOFF_CAP", "300"))

# How often an idle worker asks Redis "any work for me?"
WORKER_POLL_INTERVAL = float(os.getenv("WORKER_POLL_INTERVAL", "0.2"))

# Max executions per second, across ALL workers, per job type.
# Types not listed here are unlimited.
RATE_LIMITS = {
    "send_email": int(os.getenv("RATE_LIMIT_SEND_EMAIL", "5")),
}

# How long an idempotency key remembers its job (seconds).
IDEMPOTENCY_TTL = int(os.getenv("IDEMPOTENCY_TTL", str(24 * 3600)))

# Where demo tasks write their output files (emails, PDFs, images).
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "./output")
