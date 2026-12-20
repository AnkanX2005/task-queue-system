# Task / Job Queue System

A small but production-shaped background-job system: the web API hands slow work
(emails, PDFs, image processing) to a **Redis**-backed queue and answers instantly;
**workers** run the jobs; failures **retry with exponential backoff** and end in a
**dead-letter queue**; crashed workers' jobs are **recovered automatically**.

```
Client ──HTTP──▶ API ──enqueue──▶ Redis ◀──reserve/ack── Workers (many)
                  ▲                 ▲
                  └── poll status   └── Scheduler (delayed jobs, cron, crash recovery)
```

## Folder structure

```
task-queue-system/
├── jobqueue/                 # the application package
│   ├── config.py             # all settings (env-overridable)
│   ├── keys.py               # names of every Redis key
│   ├── models.py             # job states + API request schemas (Pydantic)
│   ├── redis_client.py       # shared Redis connection
│   ├── lua_scripts.py        # atomic operations that run inside Redis
│   ├── broker.py             # Broker class: enqueue / reserve / complete / fail / reap ...
│   ├── retry.py              # exponential backoff + jitter
│   ├── ratelimit.py          # per-job-type rate limiter
│   ├── registry.py           # @task decorator, task lookup, JobContext
│   ├── tasks.py              # demo tasks (email, PDF, image, flaky, crash...)
│   ├── worker.py             # worker process + lease-renewal thread
│   ├── scheduler.py          # promote delayed, reap crashed, fire cron
│   ├── api.py                # FastAPI HTTP API
│   └── static/dashboard.html # monitoring page
├── tests/                    # 29 pytest tests (need a local Redis)
├── scripts/
│   ├── chaos_test.py         # kill -9 workers randomly; verify nothing is lost
│   └── demo.py               # example HTTP client
├── docs/                     # PROJECT_EXPLANATION, FLOWCHART, CODE_WALKTHROUGH
├── Dockerfile, docker-compose.yml, requirements.txt
```

## Run it (Docker, easiest)

```bash
docker compose up --build --scale worker=3
# API docs:   http://localhost:8000/docs
# Monitor:    http://localhost:8000/dashboard
python scripts/demo.py
```

## Run it (without Docker)

```bash
pip install -r requirements.txt
redis-server &                                   # or: docker run -p 6379:6379 redis:7
uvicorn jobqueue.api:app --port 8000 &           # the API
python -m jobqueue.scheduler &                   # housekeeping + cron
python -m jobqueue.worker &                      # start as many workers as you like
python -m jobqueue.worker &
python scripts/demo.py
```

## Try the API

```bash
# enqueue (returns instantly with a job id)
curl -X POST localhost:8000/jobs -H 'content-type: application/json' \
  -d '{"type":"send_email","priority":"high","payload":{"to":"a@b.com","subject":"Hi"}}'
# poll
curl localhost:8000/jobs/<job_id>
# run 1 minute from now
curl -X POST localhost:8000/jobs -H 'content-type: application/json' \
  -d '{"type":"generate_pdf","delay_seconds":60,"payload":{"title":"Report","lines":["a","b"]}}'
# cron job: every 5 minutes (UTC)
curl -X POST localhost:8000/schedules -H 'content-type: application/json' \
  -d '{"name":"pdf-5min","cron":"*/5 * * * *","type":"generate_pdf","payload":{"title":"Cron"}}'
```

| Endpoint | Purpose |
|---|---|
| `POST /jobs` | enqueue (`type`, `payload`, `priority`, `delay_seconds`, `max_attempts`, `idempotency_key`) |
| `GET /jobs/{id}` | status, attempts, result, last error |
| `GET /jobs?state=dead` | list recent jobs (optionally by state) |
| `GET /dlq`, `POST /dlq/{id}/requeue` | inspect / retry dead jobs |
| `POST/GET/DELETE /schedules` | cron schedules |
| `GET /api/stats`, `GET /dashboard` | monitoring |

## Test it

```bash
redis-server --daemonize yes
pytest -q                       # 29 tests, ~3 s (uses Redis DB 15)
python scripts/chaos_test.py    # real processes + random SIGKILL (uses Redis DB 14)
```

## Add your own task

```python
# jobqueue/tasks.py
@task("resize_avatar", timeout=120)
def resize_avatar(payload, ctx):      # ctx.job_id, ctx.attempt
    ...                               # MUST be safe to run twice
    return {"ok": True}               # any JSON-serialisable value
```

## Settings (environment variables)

`REDIS_URL`, `VISIBILITY_TIMEOUT` (30), `MAX_ATTEMPTS` (4), `BACKOFF_BASE` (2), `BACKOFF_CAP` (300),
`RATE_LIMIT_SEND_EMAIL` (5/sec), `WORKER_POLL_INTERVAL` (0.2), `OUTPUT_DIR` (./output).

## Known limits (honest list)

* Strict priorities: a constant flood of `high` jobs starves `low`.
* Job records are never deleted (add a TTL/cleanup job for long-running production).
* Tasks that hang are not killed, only "orphaned" (their lease stops being renewed).
* Single Redis (no cluster); Redis persistence (AOF) bounds how much a *Redis* crash can lose.
