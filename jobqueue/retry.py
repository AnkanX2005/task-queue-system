"""Exponential backoff with jitter."""
import random

from jobqueue import config


def compute_backoff(attempt: int) -> float:
    """Seconds to wait before retry number `attempt` (1 = first failure).

    Exponential: 2, 4, 8, 16... (capped), so a broken downstream service
    gets breathing room instead of being hammered.
    Jitter ("equal jitter"): we keep half the delay and randomise the other
    half, so 1,000 jobs that failed together don't all retry at the same
    instant (the "thundering herd" problem)."""
    raw = min(config.BACKOFF_CAP, config.BACKOFF_BASE * (2 ** (attempt - 1)))
    return raw / 2 + random.uniform(0, raw / 2)
