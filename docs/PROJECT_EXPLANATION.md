# Project Explanation: Task / Job Queue System

## 1. The problem (why this project exists)

Imagine your website has a button "Email me my study report as a PDF". Doing that takes work:
build the PDF (2 s), send an email (1-3 s), maybe resize a picture (1 s).

**Naive approach:** do all of it inside the web request.
* The user stares at a spinner for 5+ seconds.
* Web servers have a limited number of request slots. Slow requests use them up, and the whole site gets slow.
* If the server crashes half-way, the work is **lost** and nobody knows.
* If the mail server is down for 10 seconds, the user just sees an error.

**Queue approach:** the web request only writes a small note, "please make PDF for user 42",
into a safe place, and instantly replies "OK, ticket number `abc123`". Separate programs
(**workers**) read notes and do the slow work in the background. The user can ask
"what's the status of ticket `abc123`?" any time.

This is exactly what Celery, Sidekiq, BullMQ and AWS SQS do. This project builds a small version
so you understand every moving part.

## 2. Vocabulary (read this first)

| Word | Plain meaning |
|---|---|
| **Job** | One unit of work: a *type* (`send_email`), a *payload* (the data), and bookkeeping (state, attempts...). |
| **Producer** | Whoever creates jobs. Here: the API. |
| **Broker** | The storage in the middle that holds jobs safely. Here: Redis. |
| **Worker** | A program that takes jobs from the broker and runs them. You can run many. |
| **Queue** | A waiting line of job ids. We have three: `high`, `default`, `low`. |
| **Lease / visibility timeout** | When a worker takes a job it gets a *time-limited loan* ("lease") on it. If the worker does not finish or renew in time, we assume it crashed and give the job to someone else. |
| **Retry / backoff** | Trying again after a failure, waiting longer each time (2 s, 4 s, 8 s...). |
| **Dead-letter queue (DLQ)** | The "failed for good" box. Jobs that used up all attempts wait there for a human. |
| **Idempotent** | Doing it twice has the same effect as once ("set the light ON" is idempotent; "toggle the light" is not). |
| **At-least-once delivery** | The queue promises a job runs *one or more* times, never zero. (Exactly-once is not achievable in general, so we make jobs idempotent instead.) |
| **Atomic** | Happens completely or not at all, with nobody able to see a half-finished state. |

## 3. Architecture

Four kinds of process share one Redis:

1. **API** (`jobqueue/api.py`, FastAPI): accepts jobs, reports status, serves the dashboard. Never runs slow work.
2. **Workers** (`jobqueue/worker.py`): any number of copies. Each loops: reserve a job, run it, record the outcome.
3. **Scheduler** (`jobqueue/scheduler.py`): once a second does housekeeping: wakes delayed/retrying jobs, rescues jobs of crashed workers, fires cron schedules.
4. **Redis**: the single source of truth. Every process is *stateless*; if any of them dies and restarts, nothing is lost because all state lives in Redis.

See `FLOWCHART.md` for diagrams.

### Why Redis (and not a SQL database or RabbitMQ)?
* Redis has the exact data structures a queue needs: **lists** (FIFO line), **sorted sets** (items ordered by a timestamp: perfect for "run at time T" and "lease expires at T"), **hashes** (a record per job), **sets** (membership).
* It is extremely fast (memory) and optionally durable (`appendonly yes` writes every change to disk).
* **Lua scripts** let us make multi-step operations atomic.
* RabbitMQ is excellent too (the brief allows either). It gives acknowledgements/dead-lettering built in, but hides the mechanics. With Redis we build those mechanics ourselves, which is the whole learning goal.

## 4. How the data is stored in Redis

| Key | Type | Meaning |
|---|---|---|
| `tq:job:<id>` | hash | The full job record: type, payload, state, attempts, max_attempts, result, error, timestamps, worker. |
| `tq:queue:high` / `default` / `low` | list | Ids of jobs ready to run. We `LPUSH` (add left) and `RPOP` (take right), giving FIFO order. |
| `tq:delayed` | sorted set | job id -> time it becomes due. Holds scheduled jobs **and** jobs waiting for a retry. |
| `tq:processing` | sorted set | job id -> lease deadline. Holds every job a worker currently has. |
| `tq:dlq` | list | Ids of dead jobs. |
| `tq:state:<state>` | set | Ids of jobs in each state (powers dashboard counts in O(1)). |
| `tq:jobs:index` | sorted set | job id -> creation time (powers "recent jobs"). |
| `tq:schedules` | hash | cron schedule name -> JSON. |
| `tq:idem:<key>` | string | idempotency key -> job id (24 h). |
| `tq:worker:<id>` | string (TTL 15 s) | worker presence; disappears by itself if the worker dies. |
| `tq:cronlock:<name>:<time>` | string | "this cron tick has already fired" lock. |
| `tq:rate:<type>:<second>` | counter (TTL 5 s) | how many jobs of that type started this second. |

Note the queue holds only the **id**. The data lives in the job hash. That keeps queue operations tiny and lets us change a job's data without touching queue positions.

## 5. The life of a job, step by step

### Step A: enqueue (API)
`POST /jobs {"type":"send_email","payload":{...}}`
1. Pydantic validates the body; the type must be a registered task (else HTTP 400).
2. If an `idempotency_key` is given and was seen before, return the original job id (no duplicate).
3. `Broker.enqueue` makes a UUID id and, in **one transaction** (MULTI/EXEC), writes the job hash, adds it to the `pending` state set and the index, and `LPUSH`es the id onto `queue:<priority>`. (With `delay_seconds > 0` it goes to the `delayed` sorted set with state `scheduled` instead.)
4. The API answers `202 Accepted` with the job id, in a few milliseconds.

*Why one transaction?* Otherwise a crash between "write record" and "push to queue" would leave an orphan or a ghost.

### Step B: reserve (Worker)
The worker calls the **RESERVE** Lua script which, atomically:
1. checks `queue:high`, then `default`, then `low` and `RPOP`s the first id found,
2. adds the id to `processing` with score = now + visibility timeout (the **lease**),
3. increments `attempts`, records worker id and start time, sets state `running`.

*Why atomic?* Two workers can never get the same job, and there is no instant at which a job is in neither queue nor processing (which would mean "lost if we crash right now").

### Step C: run
The worker looks up the task function in the registry, checks the rate limiter, starts a **LeaseKeeper** thread (renews the lease every `timeout/3`), and calls `fn(payload, ctx)`.

### Step D1: success
`complete()` (Lua): *only if the job is still in `processing`* it stores the JSON result, sets `succeeded`, and removes the lease. If the job is no longer in `processing` (our lease expired and someone else owns it) it returns 0 and the stale result is discarded.

### Step D2: failure
An exception becomes `fail()` (Lua): remove the lease; if `attempts < max_attempts` put the id into `delayed` with run time `now + backoff` and state `retrying`; else push it to `dlq` with state `dead`. The traceback is saved in `error`.

### Step E: the scheduler wakes retries
Every second `promote_due` (Lua) moves ids whose time has come from `delayed` into their priority queue (state `pending`). A retry is therefore just "a job that got scheduled for later".

### Step F: crash recovery
If a worker is killed, nobody renews its lease. When the lease deadline passes, `reap_expired` (Lua) finds the job in `processing` and either re-queues it or, if attempts are used up, dead-letters it. The second case matters: a **poison pill** (a job that always crashes its worker) must not kill workers forever.

## 6. The guarantees and how each is achieved

| Requirement | Mechanism |
|---|---|
| API never blocked by slow work | enqueue = one small Redis transaction; work happens in workers. |
| Jobs not lost on crash | job hash + lease in `processing` + reaper; atomic Lua hand-offs. |
| Same job not run by two workers at once | `RPOP` inside Lua is atomic; only one worker gets the id. |
| A job can run twice | Yes (crash after doing the work but before `complete`, or a slow worker losing its lease). **Handled by idempotent tasks** and by the lease check which stops stale writers. |
| Retry with exponential backoff | `retry.compute_backoff`: `min(cap, base * 2^(n-1))` with jitter. |
| Dead-letter queue after N attempts | `FAIL` and `REAP` scripts. Operator can requeue via `/dlq/{id}/requeue`. |
| Poll status | `GET /jobs/{id}` reads the job hash. |
| Delayed + cron jobs | `delayed` sorted set + `croniter` + per-tick lock. |
| Priorities | three lists, always checked in order high, default, low. |
| Per-type rate limit | Redis counter per (type, second), shared by all workers. |
| Horizontal scaling | run more worker processes; no coordination code needed because Redis arbitrates. |
| Visibility timeout | `processing` sorted set + `REAP`. |
| Monitoring | `/dashboard` polls `/api/stats`. |

## 7. Important design decisions and trade-offs (good interview answers)

1. **At-least-once + idempotent tasks, not exactly-once.** A worker can finish the work and die one millisecond before `complete()`. The queue cannot know. Re-running is the only safe choice; therefore tasks must tolerate repeats (our email task names its output file after the job id, so a repeat overwrites the same file).
2. **Ack order: store result, then release lease.** The opposite order could lose a job. This order can duplicate one, which idempotency tolerates.
3. **Lease renewal (heartbeat) instead of one big timeout.** A short visibility timeout means fast crash detection; renewal means long jobs are not stolen while healthy. `task timeout` stops renewal so a *hung* job is eventually recovered.
4. **Attempts counted at reserve time, inside Lua.** A job that crashes the worker before it can record anything still consumed an attempt, so poison pills terminate.
5. **Polling (sleep 0.2 s) rather than blocking pop.** `BRPOP` would remove the job from the queue before we could also record the lease atomically. Polling with Lua keeps correctness; the cost is up to 200 ms pickup latency and a little idle load.
6. **Strict priority.** Simple and predictable, but low can starve. Production systems use weighted fairness.
7. **Rate limit applied by workers via `defer`.** A rate-limited job is handed back for 1 s *without* using an attempt. Fixed windows allow a burst at a window boundary (up to 2x for an instant); a token bucket would be smoother.
8. **Cron exactly-once-per-tick via `SET NX` lock.** You can run several schedulers for availability; only one enqueues each tick. Missed ticks while the scheduler was down are skipped, not replayed (documented choice).
9. **Single Redis.** Persistence (AOF) limits loss on Redis restart to about one second of writes. A real deployment adds replication/Sentinel.

## 8. Testing strategy (the "dev cycle" of the brief)

| Cycle | What was built | Proof |
|---|---|---|
| 1 | enqueue + worker | `test_basic.py` |
| 2 | job states + persistence | state-set consistency tests |
| 3 | retries + DLQ | `test_retry_dlq.py` |
| 4 | scheduling + priorities | priority, delayed, cron tests |
| 5 | monitoring + chaos | `/dashboard`; `scripts/chaos_test.py` |

**Unit/integration tests (29):** run against a real Redis because the atomic Lua behaviour *is* the product; a fake Redis would not prove it.

**Chaos test:** starts 4 real worker processes and a scheduler, enqueues 157 jobs (150 normal, 5 that crash their own worker on the first attempt, one poison pill, one always-failing job), then `kill -9`s a random worker every 1.5 s. Verified result: no job lost, normal and crash-once jobs all succeeded, poison and always-fail ended in the DLQ, nothing left in flight, every side effect applied exactly once, and jobs that were killed mid-run were executed again (the script prints how many; it varies per run, which is at-least-once delivery in action).

## 9. How to extend it
* Add a task: write a function with `@task("name")` in `tasks.py`.
* Job cleanup: add a periodic job deleting finished jobs older than N days (and removing them from state sets).
* Weighted priorities, token-bucket limiting, per-queue worker pools, result TTLs, authentication on the API, Prometheus metrics.
* Replace Redis by RabbitMQ: only `broker.py` and `lua_scripts.py` change; API, worker and tasks keep their shape.
