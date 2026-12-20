"""HTTP API (FastAPI). Producers enqueue jobs and poll status here; it never
runs slow work itself, which is the whole point of the system."""
import os
import uuid
from functools import lru_cache
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse

from jobqueue import config, keys, registry, scheduler, tasks  # noqa: F401  (tasks import registers task names)
from jobqueue.broker import Broker
from jobqueue.models import ALL_STATES, EnqueueRequest, ScheduleRequest

app = FastAPI(title="Job Queue System", version="1.0")
STATIC = os.path.join(os.path.dirname(__file__), "static")


@lru_cache
def get_broker() -> Broker:
    """One shared Broker per process; injected into endpoints with Depends."""
    return Broker()


def _check_type(job_type: str):
    if registry.get_task(job_type) is None:
        raise HTTPException(400, f"unknown task type '{job_type}'. Known: {registry.task_names()}")


@app.get("/health")
def health(broker: Broker = Depends(get_broker)):
    return {"status": "ok", "redis": broker.r.ping()}


@app.post("/jobs", status_code=202)
def enqueue_job(req: EnqueueRequest, broker: Broker = Depends(get_broker)):
    """Enqueue and return immediately with a job id (HTTP 202 Accepted)."""
    _check_type(req.type)
    if req.idempotency_key:
        candidate = uuid.uuid4().hex
        existing = broker.claim_idempotency_key(req.idempotency_key, candidate)
        if existing:   # same request seen before: return the original job
            return JSONResponse({"job_id": existing, "duplicate": True}, status_code=200)
    job_id = broker.enqueue(req.type, req.payload, req.priority, req.delay_seconds, req.max_attempts)
    if req.idempotency_key:   # replace the placeholder id with the real one
        broker.r.set(keys.idempotency(req.idempotency_key), job_id, ex=config.IDEMPOTENCY_TTL)
    return {"job_id": job_id, "state": broker.get_job(job_id)["state"]}


@app.get("/jobs/{job_id}")
def job_status(job_id: str, broker: Broker = Depends(get_broker)):
    job = broker.get_job(job_id)
    if not job:
        raise HTTPException(404, "job not found")
    return job


@app.get("/jobs")
def list_jobs(state: Optional[str] = None, limit: int = 20, broker: Broker = Depends(get_broker)):
    if state and state not in ALL_STATES:
        raise HTTPException(400, f"state must be one of {ALL_STATES}")
    return broker.list_jobs(state, min(limit, 100))


@app.get("/dlq")
def dead_letters(broker: Broker = Depends(get_broker)):
    return [broker.get_job(i) for i in broker.dlq_ids()]


@app.post("/dlq/{job_id}/requeue")
def requeue_dead(job_id: str, broker: Broker = Depends(get_broker)):
    if not broker.requeue_dead(job_id):
        raise HTTPException(404, "job is not in the dead-letter queue")
    return {"job_id": job_id, "state": "pending"}


@app.post("/schedules", status_code=201)
def create_schedule(req: ScheduleRequest, broker: Broker = Depends(get_broker)):
    _check_type(req.type)
    try:
        return scheduler.add_schedule(broker, req.name, req.cron, req.type, req.payload, req.priority)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/schedules")
def get_schedules(broker: Broker = Depends(get_broker)):
    return scheduler.list_schedules(broker)


@app.delete("/schedules/{name}")
def remove_schedule(name: str, broker: Broker = Depends(get_broker)):
    if not scheduler.delete_schedule(broker, name):
        raise HTTPException(404, "schedule not found")
    return {"deleted": name}


@app.get("/api/stats")
def stats(broker: Broker = Depends(get_broker)):
    data = broker.stats()
    data["recent"] = broker.list_jobs(limit=15)
    data["dlq_jobs"] = [broker.get_job(i) for i in broker.dlq_ids()[:20]]
    return data


@app.get("/", include_in_schema=False)
@app.get("/dashboard", include_in_schema=False)
def dashboard():
    return FileResponse(os.path.join(STATIC, "dashboard.html"))
