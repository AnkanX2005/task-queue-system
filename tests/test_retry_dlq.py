"""Cycle 3: retries with backoff and the dead-letter queue."""
import time

from jobqueue.models import JobState
from jobqueue.retry import compute_backoff


def drain(broker, worker, max_loops=200):
    """Run jobs, promoting delayed retries, until nothing is left in flight."""
    for _ in range(max_loops):
        broker.promote_due()
        if worker.run_one() is None:
            s = broker.stats()
            if s["delayed"] == 0:
                return
            time.sleep(0.02)


def test_backoff_grows_exponentially_and_is_capped(monkeypatch):
    from jobqueue import config
    monkeypatch.setattr(config, "BACKOFF_BASE", 2)
    monkeypatch.setattr(config, "BACKOFF_CAP", 10)
    # equal jitter => value is in [raw/2, raw]
    for attempt, raw in [(1, 2), (2, 4), (3, 8), (4, 10), (9, 10)]:
        for _ in range(20):
            assert raw / 2 <= compute_backoff(attempt) <= raw


def test_failure_schedules_retry(broker, worker):
    job_id = broker.enqueue("always_fail", max_attempts=3)
    worker.run_one()
    job = broker.get_job(job_id)
    assert job["state"] == JobState.RETRYING and job["attempts"] == 1
    assert "always fails" in job["error"]
    assert broker.stats()["delayed"] == 1


def test_flaky_job_eventually_succeeds(broker, worker):
    job_id = broker.enqueue("flaky", {"fail_times": 2}, max_attempts=5)
    drain(broker, worker)
    job = broker.get_job(job_id)
    assert job["state"] == JobState.SUCCEEDED
    assert job["result"] == {"succeeded_on_attempt": 3}


def test_exhausted_retries_go_to_dead_letter_queue(broker, worker):
    job_id = broker.enqueue("always_fail", max_attempts=3)
    drain(broker, worker)
    job = broker.get_job(job_id)
    assert job["state"] == JobState.DEAD and job["attempts"] == 3
    assert broker.dlq_ids() == [job_id]


def test_requeue_from_dlq_resets_attempts(broker, worker):
    job_id = broker.enqueue("always_fail", max_attempts=2)
    drain(broker, worker)
    assert broker.requeue_dead(job_id) is True
    job = broker.get_job(job_id)
    assert job["state"] == JobState.PENDING and job["attempts"] == 0
    assert broker.dlq_ids() == []
    assert broker.requeue_dead(job_id) is False   # no longer in the DLQ
