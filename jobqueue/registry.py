"""Task registry: maps a job's `type` string to the Python function that runs it."""
from dataclasses import dataclass
from typing import Any, Callable, Optional


@dataclass(frozen=True)
class JobContext:
    """Extra information handed to every task function."""
    job_id: str
    job_type: str
    attempt: int         # 1 on the first run, 2 on the first retry, ...
    max_attempts: int


@dataclass(frozen=True)
class TaskDef:
    name: str
    fn: Callable[[dict, JobContext], Any]
    timeout: float       # max seconds the worker keeps renewing the lease


_TASKS: dict[str, TaskDef] = {}


def task(name: str, timeout: float = 60.0):
    """Decorator: `@task("send_email")` registers the function under that name."""
    def decorator(fn):
        _TASKS[name] = TaskDef(name=name, fn=fn, timeout=timeout)
        return fn
    return decorator


def get_task(name: str) -> Optional[TaskDef]:
    return _TASKS.get(name)


def task_names() -> list[str]:
    return sorted(_TASKS)
