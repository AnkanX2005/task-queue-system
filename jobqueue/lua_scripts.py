"""Lua scripts executed *inside* Redis.

Why Lua? Redis runs one script at a time, start to finish, with nothing
interleaved. So "pop a job AND record the lease AND mark it running" is a
single indivisible step: no other worker can sneak in between and no crash
can leave things half-done. That atomicity is what makes the queue reliable.

Every script receives ARGV[1]=key prefix and ARGV[2]=now. Per-job keys are
built inside the script from the prefix (fine on a single Redis; a Redis
Cluster would need them declared in KEYS)."""

# Shared helper pasted at the top of each script.
_HEADER = """
local PREFIX = ARGV[1]
local NOW = ARGV[2]
local function jk(id) return PREFIX .. "job:" .. id end
local function set_state(id, new_state)
  local old = redis.call("HGET", jk(id), "state")
  if old then redis.call("SREM", PREFIX .. "state:" .. old, id) end
  redis.call("SADD", PREFIX .. "state:" .. new_state, id)
  redis.call("HSET", jk(id), "state", new_state, "updated_at", NOW)
end
local function queue_for(id)
  local p = redis.call("HGET", jk(id), "priority") or "default"
  return PREFIX .. "queue:" .. p
end
"""

# KEYS: processing, queue1, queue2, ...   ARGV: prefix, now, deadline, worker_id
RESERVE = _HEADER + """
for i = 2, #KEYS do
  local id = redis.call("RPOP", KEYS[i])
  if id then
    redis.call("ZADD", KEYS[1], ARGV[3], id)
    redis.call("HINCRBY", jk(id), "attempts", 1)
    redis.call("HSET", jk(id), "worker", ARGV[4], "started_at", NOW)
    set_state(id, "running")
    return id
  end
end
return false
"""

# KEYS: processing   ARGV: prefix, now, id, result_json
COMPLETE = _HEADER + """
local id = ARGV[3]
if redis.call("ZREM", KEYS[1], id) == 0 then return 0 end  -- lease was lost
redis.call("HSET", jk(id), "result", ARGV[4], "error", "", "finished_at", NOW)
set_state(id, "succeeded")
return 1
"""

# KEYS: processing, delayed, dlq   ARGV: prefix, now, id, error, retry_at
# returns 0 = lease lost, 1 = scheduled for retry, 2 = moved to dead-letter queue
FAIL = _HEADER + """
local id = ARGV[3]
if redis.call("ZREM", KEYS[1], id) == 0 then return 0 end
local attempts = tonumber(redis.call("HGET", jk(id), "attempts"))
local max = tonumber(redis.call("HGET", jk(id), "max_attempts"))
redis.call("HSET", jk(id), "error", ARGV[4])
if attempts >= max then
  redis.call("LPUSH", KEYS[3], id)
  redis.call("HSET", jk(id), "finished_at", NOW)
  set_state(id, "dead")
  return 2
end
redis.call("ZADD", KEYS[2], ARGV[5], id)
set_state(id, "retrying")
return 1
"""

# Give a job back WITHOUT counting the attempt (used by rate limiting).
# KEYS: processing, delayed   ARGV: prefix, now, id, run_at
DEFER = _HEADER + """
local id = ARGV[3]
if redis.call("ZREM", KEYS[1], id) == 0 then return 0 end
redis.call("HINCRBY", jk(id), "attempts", -1)
redis.call("ZADD", KEYS[2], ARGV[4], id)
set_state(id, "scheduled")
return 1
"""

# Renew a lease. KEYS: processing   ARGV: id, new_deadline
EXTEND = """
if redis.call("ZSCORE", KEYS[1], ARGV[1]) then
  redis.call("ZADD", KEYS[1], ARGV[2], ARGV[1])
  return 1
end
return 0
"""

# Move due delayed jobs into their priority queues.
# KEYS: delayed   ARGV: prefix, now, limit
PROMOTE = _HEADER + """
local ids = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", NOW, "LIMIT", 0, ARGV[3])
local n = 0
for _, id in ipairs(ids) do
  if redis.call("ZREM", KEYS[1], id) == 1 then   -- only one promoter wins
    redis.call("LPUSH", queue_for(id), id)
    set_state(id, "pending")
    n = n + 1
  end
end
return n
"""

# Visibility timeout: recover jobs whose lease expired (worker crashed/hung).
# KEYS: processing, dlq   ARGV: prefix, now, limit
# returns {requeued_count, dead_count}
REAP = _HEADER + """
local ids = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", NOW, "LIMIT", 0, ARGV[3])
local requeued, dead = 0, 0
for _, id in ipairs(ids) do
  if redis.call("ZREM", KEYS[1], id) == 1 then
    local attempts = tonumber(redis.call("HGET", jk(id), "attempts"))
    local max = tonumber(redis.call("HGET", jk(id), "max_attempts"))
    redis.call("HSET", jk(id), "error", "lease expired: worker crashed or hung")
    if attempts >= max then
      redis.call("LPUSH", KEYS[2], id)
      redis.call("HSET", jk(id), "finished_at", NOW)
      set_state(id, "dead")
      dead = dead + 1
    else
      redis.call("LPUSH", queue_for(id), id)
      set_state(id, "pending")
      requeued = requeued + 1
    end
  end
end
return {requeued, dead}
"""
