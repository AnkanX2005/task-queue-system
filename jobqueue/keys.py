"""One place that defines the name of every Redis key.

Why: if key names were typed by hand all over the code, a single typo would
silently create a *different* key and jobs would vanish. Functions here
make that impossible."""
from jobqueue import config

P = config.KEY_PREFIX

PROCESSING = f"{P}processing"      # sorted set: job_id -> lease deadline
DELAYED = f"{P}delayed"            # sorted set: job_id -> time it becomes due
DLQ = f"{P}dlq"                    # list: dead-letter queue
JOBS_INDEX = f"{P}jobs:index"      # sorted set: job_id -> created time
SCHEDULES = f"{P}schedules"        # hash: schedule name -> JSON


def job(job_id: str) -> str:            # hash holding all fields of one job
    return f"{P}job:{job_id}"


def queue(priority: str) -> str:        # list of ready job ids
    return f"{P}queue:{priority}"


def state_set(state: str) -> str:       # set of job ids currently in `state`
    return f"{P}state:{state}"


def idempotency(key: str) -> str:       # client-supplied dedupe key -> job id
    return f"{P}idem:{key}"


def worker(worker_id: str) -> str:      # worker presence (expires by itself)
    return f"{P}worker:{worker_id}"


def cron_lock(name: str, fire_time: float) -> str:   # "this tick already fired"
    return f"{P}cronlock:{name}:{int(fire_time)}"


def rate(job_type: str, second: int) -> str:         # counter per type per second
    return f"{P}rate:{job_type}:{second}"
