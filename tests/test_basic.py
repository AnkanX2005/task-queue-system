"""Cycle 1-2: enqueue, run, states, persistence, priorities."""
from jobqueue.models import JobState


def test_enqueue_returns_id_and_pending_state(broker):
    job_id = broker.enqueue("add", {"a": 2, "b": 3})
    job = broker.get_job(job_id)
    assert job["state"] == JobState.PENDING
    assert job["attempts"] == 0 and job["payload"] == {"a": 2, "b": 3}


def test_worker_runs_job_and_stores_result(broker, worker):
    job_id = broker.enqueue("add", {"a": 2, "b": 3})
    assert worker.run_one() == job_id
    job = broker.get_job(job_id)
    assert job["state"] == JobState.SUCCEEDED
    assert job["result"] == 5 and job["attempts"] == 1


def test_idle_worker_returns_none(worker):
    assert worker.run_one() is None


def test_priority_order_high_before_default_before_low(broker, worker):
    low = broker.enqueue("add", {"a": 1, "b": 1}, priority="low")
    normal = broker.enqueue("add", {"a": 1, "b": 1})
    high = broker.enqueue("add", {"a": 1, "b": 1}, priority="high")
    assert [worker.run_one() for _ in range(3)] == [high, normal, low]


def test_fifo_within_same_priority(broker, worker):
    ids = [broker.enqueue("add", {"a": i, "b": 0}) for i in range(4)]
    assert [worker.run_one() for _ in range(4)] == ids


def test_state_sets_stay_consistent(broker, worker):
    broker.enqueue("add", {"a": 1, "b": 1})
    assert broker.stats()["states"]["pending"] == 1
    worker.run_one()
    s = broker.stats()["states"]
    assert s["pending"] == 0 and s["succeeded"] == 1


def test_unknown_task_type_ends_in_dlq(broker, worker):
    job_id = broker.enqueue("does_not_exist", max_attempts=1)
    worker.run_one()
    job = broker.get_job(job_id)
    assert job["state"] == JobState.DEAD and "unknown task type" in job["error"]
