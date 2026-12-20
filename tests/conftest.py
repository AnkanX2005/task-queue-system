import os
import sys

# Must be set BEFORE jobqueue is imported (config reads env at import time).
os.environ["REDIS_URL"] = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15")
os.environ["BACKOFF_BASE"] = "0.05"
os.environ["BACKOFF_CAP"] = "0.2"
os.environ["OUTPUT_DIR"] = "/tmp/jobqueue-test-output"
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import pytest

from jobqueue.broker import Broker
from jobqueue.redis_client import get_redis
from jobqueue.worker import Worker


@pytest.fixture(autouse=True)
def clean_redis():
    get_redis().flushdb()          # test DB 15 only
    yield
    get_redis().flushdb()


@pytest.fixture
def broker():
    return Broker()


@pytest.fixture
def worker(broker):
    return Worker(broker, worker_id="test-worker", visibility_timeout=5)
