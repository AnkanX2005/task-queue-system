"""Cycle 4-5: cron schedules, scheduler tick, HTTP API."""
import json
import time

import pytest
from fastapi.testclient import TestClient

from jobqueue import keys, scheduler
from jobqueue.api import app, get_broker
from jobqueue.scheduler import Scheduler


def test_next_run_is_in_the_future_and_aligned():
    nxt = scheduler.next_run_after("*/5 * * * *", 1_700_000_000)
    assert nxt > 1_700_000_000 and nxt % 300 == 0


def test_invalid_cron_rejected(broker):
    with pytest.raises(ValueError):
        scheduler.add_schedule(broker, "bad", "not a cron", "add", {})


def test_due_schedule_fires_exactly_once_per_tick(broker):
    scheduler.add_schedule(broker, "nightly", "* * * * *", "add", {"a": 1, "b": 1})
    # pretend its due time passed
    s = scheduler.list_schedules(broker)[0]
    s["next_run"] = time.time() - 1
    broker.r.hset(keys.SCHEDULES, "nightly", json.dumps(s))
    assert scheduler.fire_due_schedules(broker) == 1
    assert broker.stats()["queues"]["default"] == 1
    assert scheduler.fire_due_schedules(broker) == 0          # next_run moved forward
    # two schedulers racing on the SAME tick: the lock lets only one enqueue
    s["next_run"] = 5000.0
    broker.r.hset(keys.SCHEDULES, "nightly", json.dumps(s))
    assert scheduler.fire_due_schedules(broker, now=5001) == 1
    broker.r.hset(keys.SCHEDULES, "nightly", json.dumps(s))   # stale copy of the old state
    assert scheduler.fire_due_schedules(broker, now=5001) == 0


def test_scheduler_tick_promotes_and_reaps(broker):
    broker.enqueue("add", {"a": 1, "b": 1}, delay_seconds=0.1)
    j = broker.enqueue("add", {"a": 1, "b": 1}, max_attempts=3)
    broker.reserve("w", visibility_timeout=0.05)
    time.sleep(0.15)
    result = Scheduler(broker).tick()
    assert result["promoted"] == 1 and result["requeued"] == 1


@pytest.fixture
def client(broker):
    app.dependency_overrides[get_broker] = lambda: broker
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_api_enqueue_and_poll(client, worker):
    r = client.post("/jobs", json={"type": "add", "payload": {"a": 4, "b": 5}})
    assert r.status_code == 202
    job_id = r.json()["job_id"]
    assert client.get(f"/jobs/{job_id}").json()["state"] == "pending"
    worker.run_one()
    body = client.get(f"/jobs/{job_id}").json()
    assert body["state"] == "succeeded" and body["result"] == 9


def test_api_idempotency_key_dedupes(client, broker):
    body = {"type": "add", "payload": {"a": 1, "b": 1}, "idempotency_key": "order-42"}
    first = client.post("/jobs", json=body).json()
    second = client.post("/jobs", json=body).json()
    assert second["job_id"] == first["job_id"] and second["duplicate"] is True
    assert broker.stats()["queues"]["default"] == 1


def test_api_validation_and_404(client):
    assert client.post("/jobs", json={"type": "nope"}).status_code == 400
    assert client.post("/jobs", json={"type": "add", "priority": "urgent"}).status_code == 422
    assert client.get("/jobs/missing").status_code == 404
    assert client.get("/jobs?state=weird").status_code == 400


def test_api_dlq_and_schedule_endpoints(client, broker, worker):
    jid = client.post("/jobs", json={"type": "always_fail", "max_attempts": 1}).json()["job_id"]
    worker.run_one()
    assert [j["id"] for j in client.get("/dlq").json()] == [jid]
    assert client.post(f"/dlq/{jid}/requeue").status_code == 200
    assert client.post(f"/dlq/{jid}/requeue").status_code == 404
    r = client.post("/schedules", json={"name": "n", "cron": "0 3 * * *", "type": "add", "payload": {"a": 1, "b": 1}})
    assert r.status_code == 201
    assert client.post("/schedules", json={"name": "x", "cron": "bad", "type": "add"}).status_code == 400
    assert len(client.get("/schedules").json()) == 1
    assert client.delete("/schedules/n").status_code == 200


def test_dashboard_and_stats(client):
    assert "Job Queue Monitor" in client.get("/dashboard").text
    s = client.get("/api/stats").json()
    assert set(s) >= {"queues", "states", "workers", "recent", "dlq_jobs"}
