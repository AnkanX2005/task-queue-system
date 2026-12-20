"""Data shapes: the job lifecycle states and the API request bodies.

Pydantic validates incoming JSON automatically: wrong types or missing
fields become a clean HTTP 422 error instead of a crash deep in our code."""
from enum import Enum
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field


class JobState(str, Enum):
    PENDING = "pending"       # waiting in a priority queue
    SCHEDULED = "scheduled"   # waiting for a future start time
    RUNNING = "running"       # a worker holds it right now
    RETRYING = "retrying"     # failed, waiting out its backoff delay
    SUCCEEDED = "succeeded"   # finished OK, result stored (terminal)
    DEAD = "dead"             # gave up, in the dead-letter queue (terminal)


ALL_STATES = [s.value for s in JobState]

Priority = Literal["high", "default", "low"]


class EnqueueRequest(BaseModel):
    type: str = Field(..., description="Registered task name, e.g. send_email")
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: Priority = "default"
    delay_seconds: float = Field(0, ge=0, description="Start no earlier than now+delay")
    max_attempts: Optional[int] = Field(None, ge=1, le=50)
    idempotency_key: Optional[str] = Field(None, max_length=200)


class ScheduleRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=100)
    cron: str = Field(..., description="5-field cron, e.g. '*/5 * * * *' (UTC)")
    type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: Priority = "default"
