"""Creates (once) the shared connection to Redis."""
import redis

from jobqueue import config

_client = None


def get_redis() -> redis.Redis:
    """Return the process-wide Redis client, creating it on first use.

    decode_responses=True makes Redis return str instead of bytes, so we
    never have to call .decode() everywhere. The client keeps a connection
    pool internally and is safe to share between threads."""
    global _client
    if _client is None:
        _client = redis.Redis.from_url(config.REDIS_URL, decode_responses=True)
    return _client
