# Code Walkthrough: every module, function, import and library

Read in this order; each file only depends on the ones above it.

```
config -> keys -> models -> redis_client -> lua_scripts -> broker
       -> retry, ratelimit, registry -> tasks -> worker, scheduler -> api
```

## Part 0: Libraries used (and why)

| Library | What it is | Why we need it | Its own dependencies |
|---|---|---|---|
| **redis** (redis-py) | Python client for Redis. | Sends commands (`LPUSH`, `ZADD`, scripts) to the Redis server and returns Python values. Provides connection pooling, pipelines/transactions and `register_script`. | none required |
| **FastAPI** | Web framework. | Turns Python functions into HTTP endpoints, validates input, auto-generates `/docs`, supports dependency injection (`Depends`). | **Starlette** (HTTP core, `TestClient`, `FileResponse`) and **Pydantic** (validation) |
| **Pydantic** | Data validation. | Declares request shapes (`EnqueueRequest`); bad input becomes a clean HTTP 422 error. | none |
| **Uvicorn** | ASGI server. | The program that actually listens on a port and hands HTTP requests to FastAPI. | h11 etc. |
| **croniter** | Cron-expression parser. | Answers "when does `*/5 * * * *` next fire after time T?" and validates expressions. | python-dateutil |
| **pytest** | Test runner. | Finds `test_*.py`, runs them, provides *fixtures* (setup/teardown). | none |
| **httpx** | HTTP client. | Required by FastAPI's `TestClient` to call the API in tests without a network. | - |
| **Redis server** | Not a Python package: the database process. | Stores everything. | - |

Standard-library modules used: `os` (env vars, paths, `getpid`, `_exit`), `json` (encode payloads/results to strings), `time` (timestamps, sleep), `uuid` (unique job ids), `threading` (lease-renewal thread, events), `signal` (graceful shutdown), `socket` (hostname for worker id), `logging`, `traceback` (error text), `random` (jitter), `dataclasses` (small record classes), `enum` (job states), `functools.lru_cache` (one shared Broker), `datetime` (cron time zones), `subprocess` (chaos test), `typing`.

---

## 1. `jobqueue/config.py`: settings

```python
import os
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
```
* `import os`: gives access to environment variables. `os.getenv("NAME", default)` returns the variable if set, else the default. Result: the same code works on a laptop, in Docker (`redis://redis:6379/0`), and in tests, without editing files.
* `KEY_PREFIX = "tq:"`: every Redis key starts with it, so this app never collides with other apps in the same Redis.
* `PRIORITIES = ("high","default","low")`: the order workers check queues. A tuple (immutable) because it must never change at runtime.
* `VISIBILITY_TIMEOUT` (30 s): lease length.
* `MAX_ATTEMPTS_DEFAULT`, `BACKOFF_BASE`, `BACKOFF_CAP`: retry policy numbers. `float(...)`/`int(...)` convert because environment variables are always strings.
* `WORKER_POLL_INTERVAL`: how long an idle worker sleeps.
* `RATE_LIMITS = {"send_email": 5}`: max starts per second across all workers.
* `IDEMPOTENCY_TTL`: how long a client's idempotency key is remembered (24 h).
* `OUTPUT_DIR`: where demo tasks write files.

**Important detail:** values are read *once, at import*. That is why `tests/conftest.py` sets environment variables before importing `jobqueue`.

## 2. `jobqueue/keys.py`: names of Redis keys

Imports `config` for the prefix. Defines constants (`PROCESSING`, `DELAYED`, `DLQ`, `JOBS_INDEX`, `SCHEDULES`) and small functions (`job(id)`, `queue(priority)`, `state_set(state)`, `idempotency(key)`, `worker(id)`, `cron_lock(name, time)`, `rate(type, second)`).
**Why:** a typo like `"tq:procesing"` would silently create a new empty key and jobs would "vanish". Centralising names makes such a bug impossible. (The Lua scripts rebuild the same names from the prefix, so the two places must agree. The tests prove they do.)

## 3. `jobqueue/models.py`: states and request schemas

* `from enum import Enum`, `class JobState(str, Enum)`: a fixed list of legal states: `pending, scheduled, running, retrying, succeeded, dead`. Inheriting from `str` means a state compares equal to its text (`JobState.PENDING == "pending"`), handy for JSON.
* `ALL_STATES`: list of the text values, used for validation and for counting sets in `stats()`.
* `Priority = Literal["high","default","low"]`: a type that only allows those three strings.
* `class EnqueueRequest(BaseModel)`: **Pydantic** model. `Field(..., description=...)` means required; `Field(0, ge=0)` means default 0 and must be >= 0; `Optional[int]` can be missing/None; `default_factory=dict` gives each request its own new `{}` (a shared default dict would be a classic bug).
* `class ScheduleRequest(BaseModel)`: same idea for cron schedules.

## 4. `jobqueue/redis_client.py`

```python
_client = None
def get_redis():
    global _client
    if _client is None:
        _client = redis.Redis.from_url(config.REDIS_URL, decode_responses=True)
    return _client
```
* **Lazy singleton**: one connection pool per process, created on first use.
* `from_url` parses `redis://host:port/db`.
* `decode_responses=True`: Redis natively returns bytes; this converts to `str`, so no `.decode()` everywhere.
* The client is thread-safe (the worker's lease thread and main thread share it).

## 5. `jobqueue/lua_scripts.py`: atomic operations inside Redis

**What Lua is here:** Redis embeds the Lua language. A script sent with `EVAL`/`EVALSHA` runs inside Redis and **nothing else runs until it finishes**, so a multi-step change is indivisible. All scripts receive `ARGV[1]=prefix`, `ARGV[2]=now`.

`_HEADER` (pasted at the top of most scripts) defines helpers:
* `jk(id)`: builds `tq:job:<id>`.
* `set_state(id, new_state)`: reads the old state, removes the id from the old state set (`SREM`), adds to the new (`SADD`), writes `state` and `updated_at` into the job hash (`HSET`). Keeps the hash and the dashboard sets in step.
* `queue_for(id)`: reads the job's `priority` and returns the matching queue key.

Scripts:

| Script | Inputs | Steps | Returns |
|---|---|---|---|
| **RESERVE** | `KEYS`: processing + queues in priority order | for each queue: `RPOP`; if an id: `ZADD processing deadline id` (lease), `HINCRBY attempts 1`, store worker/started_at, state `running` | job id or `false` (Python `None`) |
| **COMPLETE** | processing; id, result | `ZREM processing id`; if 0 (lease lost) return 0; else store result, clear error, state `succeeded` | 1 or 0 |
| **FAIL** | processing, delayed, dlq; id, error, retry_at | `ZREM` (0 = lease lost); read attempts/max; save error; if `attempts >= max`: `LPUSH dlq`, state `dead` (return 2); else `ZADD delayed retry_at`, state `retrying` (return 1) | 0/1/2 |
| **DEFER** | processing, delayed; id, run_at | `ZREM`; `HINCRBY attempts -1` (not a real attempt); `ZADD delayed`; state `scheduled` | 1 or 0 |
| **EXTEND** | processing; id, new_deadline | if the id has a score (is leased): `ZADD` new deadline | 1 or 0 |
| **PROMOTE** | delayed; limit | `ZRANGEBYSCORE delayed -inf now LIMIT 0 n`; for each: `ZREM` (only the winner of a race gets 1), `LPUSH` to its queue, state `pending` | count |
| **REAP** | processing, dlq; limit | expired leases: `ZREM`; set error "lease expired"; attempts >= max -> DLQ + `dead`, else re-queue + `pending` | `{requeued, dead}` |

Redis commands used: `RPOP` (take from right of list), `LPUSH` (add at left), `ZADD/ZREM/ZSCORE/ZRANGEBYSCORE` (sorted set: add, remove, read score, range by score), `HGET/HSET/HINCRBY` (hash fields), `SADD/SREM` (set).

## 6. `jobqueue/broker.py`: the heart

`class Broker` wraps every queue operation. **Constructor** takes a Redis client (default: the shared one: *dependency injection*, so tests can pass their own) and calls `register_script(...)` for each Lua script. redis-py uploads each script once and thereafter calls it by SHA hash (`EVALSHA`), cheaper than resending the text.

| Method | What it does | Why it exists |
|---|---|---|
| `enqueue(type, payload, priority, delay_seconds, max_attempts)` | Builds the job record (`uuid4().hex` id, `json.dumps(payload)`, timestamps), then in a **transaction pipeline** `HSET` the hash, `SADD` state set, `ZADD` index, and either `LPUSH` the queue or `ZADD delayed`. Returns the id. | Create a job so that record and queue entry appear together. |
| `claim_idempotency_key(key, job_id)` | `SET key job_id NX EX ttl`. `NX` = only if absent. Returns `None` if we won, else the existing job id. | Duplicate-request protection (client retries, double clicks). |
| `reserve(worker_id, vt)` | Calls RESERVE with queue keys in priority order and deadline `now+vt`. | A worker takes work. |
| `extend_lease(job_id, vt)` | Calls EXTEND. | Heartbeat for long jobs. |
| `complete(job_id, result)` | `json.dumps(result, default=str)` then COMPLETE. `default=str` stringifies things JSON can't encode (dates...). Returns bool (False = lease lost). | Record success. |
| `fail(job_id, error, retry_at)` | Calls FAIL. | Record failure + decide retry/DLQ atomically. |
| `defer(job_id, delay)` | Calls DEFER. | Rate limiting hand-back. |
| `promote_due(limit)` | Calls PROMOTE. | Wake scheduled/retrying jobs. |
| `reap_expired(limit)` | Calls REAP. | Crash recovery. |
| `_decode(hash)` (static) | Converts the all-strings Redis hash to proper types: ints, floats, `json.loads` for payload/result. | Redis stores only strings. |
| `get_job(id)` | `HGETALL` + decode, or `None`. | Status endpoint. |
| `list_jobs(state, limit)` | Newest ids from `jobs:index` (`ZREVRANGE`), filtered by state. | Dashboard, `GET /jobs`. |
| `dlq_ids()` | `LRANGE dlq 0 -1`. | Inspect DLQ. |
| `requeue_dead(id)` | `LREM dlq` (0 = not there -> False), then in a transaction reset attempts/error, move state dead->pending, `LPUSH` queue. | Human "retry it" button. |
| `worker_heartbeat(id, info, ttl)` | `SET key json EX 15`. | Presence: key expires if worker dies. |
| `stats()` | `LLEN` of queues, `ZCARD` of delayed/processing, `LLEN` dlq, `SCARD` of each state set, `scan_iter` over worker keys. | Dashboard numbers. |

Imports: `json`, `time`, `uuid` (stdlib); `Optional/Any` for type hints; `config, keys, lua_scripts` (our modules); `ALL_STATES, JobState`; `get_redis`.

## 7. `jobqueue/retry.py`

`compute_backoff(attempt)`: `raw = min(CAP, BASE * 2**(attempt-1))`; returns `raw/2 + random.uniform(0, raw/2)`.
Example (base 2): attempt 1 -> 1-2 s, 2 -> 2-4 s, 3 -> 4-8 s. **Exponential** protects a struggling service; **jitter** stops thousands of jobs retrying in the same instant.

## 8. `jobqueue/ratelimit.py`

`allow(job_type, now=None, r=None)`:
1. `limit = RATE_LIMITS.get(type)`; none -> always `True`.
2. key = `tq:rate:<type>:<current second>`.
3. In a pipeline: `INCR key` (atomic +1) and `EXPIRE key 5` (self-cleaning).
4. Allowed if the new count <= limit.
`now` is a parameter so tests can fix the clock. Because the counter lives in Redis, the limit is **shared by every worker**.

## 9. `jobqueue/registry.py`

* `JobContext` (dataclass, frozen): `job_id, job_type, attempt, max_attempts`, given to every task so it can be idempotent and know which attempt it is.
* `TaskDef`: `name, fn, timeout`.
* `_TASKS`: module-level dict, the phone book.
* `task(name, timeout)`: a **decorator factory**. `@task("send_email")` runs when Python loads `tasks.py` and stores the function in `_TASKS`. That is why `worker.py` and `api.py` both `import tasks`: importing = registering.
* `get_task(name)`, `task_names()`.

## 10. `jobqueue/tasks.py`: demo tasks

* `_atomic_write(path, bytes)`: write to `path.tmp.<pid>` then `os.replace` (atomic rename). A crash never leaves a half file; a repeat run overwrites safely. `os.makedirs(..., exist_ok=True)` creates folders.
* `send_email`: sleeps 0.2 s (fake network), writes `emails/<job_id>.txt`. **Idempotent because the filename comes from the job id.**
* `build_minimal_pdf(title, lines)`: hand-builds a valid PDF: five objects (catalog, pages, page, content stream, font), records each object's byte offset, writes the `xref` table with those offsets and a trailer. `esc()` escapes `\ ( )` which are special in PDF strings. No PDF library needed.
* `generate_pdf`: builds and saves `pdfs/<job_id>.pdf`.
* `process_image`: creates a gradient picture (PPM, a simple text-header image format) and a half-size thumbnail by taking every second pixel (nearest-neighbour). Sizes capped at 512.
* `add`, `sleep`: test helpers. `always_fail`: raises. `flaky`: fails while `ctx.attempt <= fail_times`.
* `record_effect`, `crash_once`, `poison`: chaos helpers. `record_effect` counts starts in a hash and records the effect in a set (idempotent). `crash_once` calls `os._exit(137)` (immediate death, no cleanup, like `kill -9`) on attempt 1. `poison` always does.

## 11. `jobqueue/worker.py`

* **`LeaseKeeper(threading.Thread)`**: daemon thread (dies with the process). `run()` loops: `self._halt.wait(interval)` (sleeps but wakes instantly if stopped; returns True when stopped). Each wake: if the job has run longer than its `timeout`, stop renewing (so a hung job is recovered); else `broker.extend_lease`. `interval = vt/3` gives three chances to renew before expiry. `stop()` sets the event.
  *(Named `_halt`, not `_stop`, because `threading.Thread` already has an internal `_stop` method; overriding it breaks the thread.)*
* **`Worker.__init__`**: id = hostname-pid-random (unique, readable), poll interval, visibility timeout, `stopping` flag, `current_job`, `processed` counter.
* **`run()`**: installs `SIGTERM`/`SIGINT` handlers that only set `stopping = True` (finish the current job, then exit: **graceful shutdown**, important for Docker/Kubernetes stops); starts the presence thread; loops `run_one()`, sleeping `poll` seconds when idle.
* **`_presence_loop()`**: every 3 s writes the worker's info with a 15 s TTL.
* **`run_one()`**: reserve -> `_execute` -> bookkeeping. Returns the id or `None`. Exists separately from `run()` so tests can step the worker one job at a time.
* **`_execute(job_id)`**: load job; unknown type -> failure; rate limited -> `defer(1 s)` and return; build `JobContext`; start `LeaseKeeper`; call the task; on exception stop keeper and `_record_failure(traceback.format_exc()[-2000:])`; on success stop keeper and `complete()`. If `complete()` returns False: log "lease lost".
  *We catch `Exception`, not `BaseException`, so Ctrl-C and `SystemExit` still propagate.*
* **`_record_failure`**: `retry_at = now + compute_backoff(attempt)`; `broker.fail(...)` decides retry vs DLQ; logs which.
* `main()` configures logging and starts a worker; `if __name__ == "__main__"` lets you run `python -m jobqueue.worker`.

## 12. `jobqueue/scheduler.py`

* `next_run_after(cron, ts)`: converts the timestamp to a UTC `datetime` and asks `croniter(cron, start).get_next(float)` for the next match (as a timestamp).
* `add_schedule`: validates with `croniter.is_valid`, stores JSON `{name, cron, type, payload, priority, next_run, last_run}` in the `schedules` hash.
* `list_schedules`, `delete_schedule`: `HVALS`, `HDEL`.
* `fire_due_schedules(broker, now)`: for each schedule with `next_run <= now`: try `SET cronlock:<name>:<next_run> NX EX 3600`. Winner enqueues the job, updates `last_run`, computes the next `next_run` **from now** (so missed ticks are skipped, not replayed). Loser skips. => exactly-once even with several schedulers.
* `Scheduler.tick()`: `promote_due()`, `reap_expired()`, `fire_due_schedules()`; returns a counts dict (used by tests). `run()`: tick, sleep 1 s, until signalled.

## 13. `jobqueue/api.py`

* `app = FastAPI(...)`: the application object Uvicorn serves.
* `@lru_cache def get_broker()`: builds one `Broker` and reuses it. Endpoints declare `broker: Broker = Depends(get_broker)`, so FastAPI supplies it; tests replace it with `app.dependency_overrides`.
* `_check_type`: rejects unknown task names with HTTP 400 (stops typos becoming jobs that can never run).
* Endpoints: `GET /health` (pings Redis); `POST /jobs` (202; idempotency handling: claim key with a placeholder, return the original job if it existed, else enqueue and overwrite the key with the real id); `GET /jobs/{id}` (404 if missing); `GET /jobs` (filter by state); `GET /dlq`, `POST /dlq/{id}/requeue`; `POST/GET/DELETE /schedules`; `GET /api/stats` (stats + recent + DLQ jobs); `GET /` and `/dashboard` (`FileResponse` of the HTML).
* Endpoints are plain `def` (not `async def`) because redis-py is blocking; FastAPI runs them in a thread pool so the server stays responsive.

## 14. `jobqueue/static/dashboard.html`

One file, no build step. JavaScript `fetch("/api/stats")` every 2 s and redraws: count cards (each queue, delayed, in-flight, DLQ, each state), worker table, DLQ table with a **Requeue** button (`POST /dlq/<id>/requeue`), recent jobs with coloured state pills. `esc()` escapes HTML so a malicious job payload or error text cannot inject script (XSS).

## 15. Tests (`tests/`)

* `conftest.py`: sets env vars (test DB 15, tiny backoff) **before** importing the package; fixtures: `clean_redis` (autouse: flush DB 15 before and after each test), `broker`, `worker`.
* `test_basic.py`: enqueue/run/result, idle worker, priority order, FIFO, state-set consistency, unknown type -> DLQ.
* `test_retry_dlq.py`: backoff bounds, retry scheduling, flaky succeeds on 3rd try, exhaustion -> DLQ, DLQ requeue.
* `test_reliability.py`: expired lease re-queued, poison pill dead-lettered, stale worker cannot overwrite, lease renewal prevents reaping, delayed promotion, rate-limit windows, defer keeps attempts, idempotent email.
* `test_scheduler_api.py`: cron next-run, invalid cron, exactly-once firing with lock, tick, API enqueue/poll, idempotency key, validation errors, DLQ + schedule endpoints, dashboard.

## 16. Full data flow, one concrete example

1. Client: `POST /jobs {"type":"generate_pdf","priority":"high","payload":{"title":"Report"}}`.
2. `api.enqueue_job` validates (Pydantic), checks the type in `registry`, calls `Broker.enqueue`.
3. Redis now holds `job:<id>` (state `pending`), `queue:high = [<id>]`, `state:pending = {<id>}`. API returns `{"job_id":"<id>","state":"pending"}`.
4. Worker loop: `reserve` -> RESERVE script pops `<id>`, `processing[<id>] = now+30`, `attempts=1`, state `running`.
5. `_execute`: `generate_pdf({"title":"Report"}, ctx)` writes `pdfs/<id>.pdf`; `LeaseKeeper` renews every 10 s meanwhile.
6. `complete` -> COMPLETE script removes the lease, stores `{"file":..., "bytes":...}`, state `succeeded`.
7. Client: `GET /jobs/<id>` -> `{"state":"succeeded","result":{...}}`.
Failure path: step 5 raises -> `fail` -> state `retrying`, id in `delayed` at `now+backoff` -> scheduler's `promote_due` returns it to `queue:high` -> step 4 again with `attempts=2` ... -> after `max_attempts` the id lands in `dlq` with state `dead`.
Crash path: worker dies at step 5 -> lease expires -> scheduler's `reap_expired` re-queues (or dead-letters) -> another worker runs it.
