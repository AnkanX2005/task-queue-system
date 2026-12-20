# Flow charts (Mermaid; GitHub, VS Code and mermaid.live render these)

## 1. Big picture

```mermaid
flowchart LR
    C[Client] -->|POST /jobs| API[FastAPI API]
    API -->|202 + job_id, instantly| C
    API -->|enqueue: one transaction| R[(Redis)]
    C -->|GET /jobs/id  poll| API
    W1[Worker 1] <-->|reserve / complete / fail| R
    W2[Worker 2] <-->|reserve / complete / fail| R
    WN[Worker N] <-->|reserve / complete / fail| R
    S[Scheduler] -->|promote due, reap expired, fire cron| R
    D[Dashboard /dashboard] -->|GET /api/stats every 2s| API
```

## 2. Life of a job (state machine)

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue (no delay)
    [*] --> scheduled: enqueue (delay_seconds>0)
    scheduled --> pending: scheduler promotes when due
    pending --> running: worker reserves (attempts+1, lease set)
    running --> succeeded: complete() while lease valid
    running --> retrying: fail() and attempts < max
    retrying --> pending: scheduler promotes after backoff
    running --> dead: fail() and attempts >= max
    running --> pending: lease expired (worker crashed), attempts < max
    running --> dead: lease expired, attempts >= max
    running --> scheduled: rate limited (defer, attempt not counted)
    dead --> pending: operator requeue from DLQ
    succeeded --> [*]
```

## 3. Worker loop (what happens for each job)

```mermaid
flowchart TD
    A[Loop start] --> B{stop requested?}
    B -- yes --> Z[Exit gracefully]
    B -- no --> C[broker.reserve: atomic pop + lease + attempts+1]
    C --> D{got a job?}
    D -- no --> E[sleep poll interval] --> A
    D -- yes --> F[load job record]
    F --> G{task type registered?}
    G -- no --> X[fail: unknown type]
    G -- yes --> H{rate limit allows?}
    H -- no --> Y[defer 1s, attempt not counted] --> A
    H -- yes --> I[start LeaseKeeper thread: renews lease]
    I --> J[run task function]
    J --> K{raised exception?}
    K -- no --> L[stop keeper; complete result]
    K -- yes --> M[stop keeper; fail with traceback]
    L --> N{lease still ours?}
    N -- yes --> O[state = succeeded] --> A
    N -- no --> P[discard result, log] --> A
    M --> Q{attempts < max?}
    X --> Q
    Q -- yes --> R[state = retrying; delayed set at now+backoff] --> A
    Q -- no --> S[state = dead; push to DLQ] --> A
```

## 4. Scheduler tick (every second)

```mermaid
flowchart TD
    T[tick] --> P[promote_due: delayed jobs whose time has come to priority queues]
    P --> R[reap_expired: expired leases become pending, or dead if attempts exhausted]
    R --> C[fire_due_schedules]
    C --> L{for each cron schedule: next_run <= now?}
    L -- no --> N[next schedule]
    L -- yes --> K{SET NX lock for schedule+time}
    K -- lost --> N
    K -- won --> E[enqueue job; compute next_run] --> N
    N --> W[sleep 1s] --> T
```

## 5. Crash recovery timeline

```mermaid
sequenceDiagram
    participant W1 as Worker 1
    participant R as Redis
    participant S as Scheduler
    participant W2 as Worker 2
    W1->>R: reserve (lease until t+30s)
    W1->>R: renew lease (every 10s)
    Note over W1: kill -9 / power loss
    Note over R: lease no longer renewed
    S->>R: reap_expired (after t+30s)
    R-->>R: job back in queue (or DLQ if attempts used up)
    W2->>R: reserve
    W2->>R: complete
    Note over W2: job ran twice in total, so tasks must be idempotent
```
