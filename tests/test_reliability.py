"""Visibility timeouts, lost leases, poison pills, idempotency, rate limits."""
import time

from jobqueue import ratelimit
from jobqueue.models import JobState


def test_expired_lease_is_requeued(broker):
    job_id = broker.enqueue("add", {"a": 1, "b": 1}, max_attempts=3)
    assert broker.reserve("crashy", visibility_timeout=0.1) == job_id   # then "crashes"
    assert broker.reap_expired() == (0, 0)                              # lease still valid
    time.sleep(0.2)
    assert broker.reap_expired() == (1, 0)
    job = broker.get_job(job_id)
    assert job["state"] == JobState.PENDING and job["attempts"] == 1
    assert "lease expired" in job["error"]


def test_poison_job_is_dead_lettered_not_looped_forever(broker):
    job_id = broker.enqueue("poison", max_attempts=2)
    for _ in range(2):
        assert broker.reserve("w", visibility_timeout=0.05) == job_id
        time.sleep(0.1)
        broker.reap_expired()
    assert broker.get_job(job_id)["state"] == JobState.DEAD
    assert broker.dlq_ids() == [job_id]


def test_stale_worker_cannot_overwrite_after_lease_loss(broker):
    job_id = broker.enqueue("add", {"a": 1, "b": 1}, max_attempts=3)
    broker.reserve("A", visibility_timeout=0.05)
    time.sleep(0.1)
    broker.reap_expired()                                # A presumed dead
    assert broker.reserve("B", visibility_timeout=5) == job_id
    assert broker.complete(job_id, "from B") is True
    assert broker.complete(job_id, "from A (stale)") is False   # A wakes up late
    assert broker.get_job(job_id)["result"] == "from B"


def test_extend_lease_keeps_job_from_being_reaped(broker):
    job_id = broker.enqueue("add", {"a": 1, "b": 1})
    broker.reserve("A", visibility_timeout=0.1)
    time.sleep(0.06)
    assert broker.extend_lease(job_id, 1.0) is True
    time.sleep(0.1)
    assert broker.reap_expired() == (0, 0)


def test_delayed_job_waits_then_is_promoted(broker, worker):
    job_id = broker.enqueue("add", {"a": 1, "b": 2}, delay_seconds=0.3)
    assert broker.get_job(job_id)["state"] == JobState.SCHEDULED
    assert worker.run_one() is None and broker.promote_due() == 0
    time.sleep(0.35)
    assert broker.promote_due() == 1
    assert worker.run_one() == job_id


def test_rate_limit_window(monkeypatch):
    from jobqueue import config
    monkeypatch.setitem(config.RATE_LIMITS, "send_email", 2)
    assert [ratelimit.allow("send_email", now=1000.1) for _ in range(4)] == [True, True, False, False]
    assert ratelimit.allow("send_email", now=1001.2) is True      # new second
    assert ratelimit.allow("add", now=1000.1) is True            # unlimited type


def test_defer_does_not_consume_an_attempt(broker):
    job_id = broker.enqueue("add", {"a": 1, "b": 1})
    broker.reserve("w")
    assert broker.get_job(job_id)["attempts"] == 1
    assert broker.defer(job_id, 0.1) is True
    job = broker.get_job(job_id)
    assert job["attempts"] == 0 and job["state"] == JobState.SCHEDULED


def test_email_task_is_idempotent(broker, worker, tmp_path, monkeypatch):
    from jobqueue import config
    monkeypatch.setattr(config, "OUTPUT_DIR", str(tmp_path))
    job_id = broker.enqueue("send_email", {"to": "a@b.c", "subject": "hi"})
    worker.run_one()
    f = tmp_path / "emails" / f"{job_id}.txt"
    first = f.read_text()
    # simulate a duplicate delivery of the same job
    from jobqueue.registry import JobContext, get_task
    get_task("send_email").fn({"to": "a@b.c", "subject": "hi"}, JobContext(job_id, "send_email", 2, 4))
    assert f.read_text() == first and len(list((tmp_path / "emails").iterdir())) == 1
