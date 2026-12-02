--[[

checkStalled:
 - runs at most once per stall interval across all workers (guarded by a NX key)
 - any job still in the stalling set was in running at the previous check and
   no worker has claimed it since (heartbeat / completeJob remove claimed ids),
   so its worker is gone: take it out of running and treat it as a failed
   attempt, retried with the same exponential backoff as completeJob, or
   moved to failed once retries are used up; the failed list is then
   trimmed to the newest `keep failed` ids, and the jobs trimmed off lose
   their data and attempt count. a job moved to failed gets an error saying
   it stalled
 - then puts every job currently in running on notice for the next check

keys:
 1. running: list of jobs being worked on
 2. waiting: list of jobs waiting to run
 3. failed: list of failed jobs
 4. stalling: set of job ids on notice since the last check
 5. attempts: hashset of job id -> failed attempt count
 6. stallCheck: lock key so only one worker runs the check per interval
 7. delayed: sorted set of job id -> time (ms) it may run
 8. jobs: hashset of job id -> job data
 9. errors: hashset of job id -> error of a failed job

arguments:
 1. stall interval in ms
 2. max retries
 3. backoff base in ms
 4. keep failed: how many ids to keep in the failed list (with their data)

returns:
 number of recovered jobs, or -1 if another worker ran the check this interval
]]

if not redis.call("set", KEYS[6], "1", "NX", "PX", ARGV[1]) then return -1 end

local t = redis.call("time")
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local recovered = 0
local failed = 0
local stalled = redis.call("smembers", KEYS[4])
for _, id in ipairs(stalled) do
  -- 0 means the job finished between the check and now, nothing to recover
  if redis.call("lrem", KEYS[1], 1, id) > 0 then
    recovered = recovered + 1
    local attempts = redis.call("hincrby", KEYS[5], id, 1)
    local backoff = tonumber(ARGV[3]) * 2 ^ (attempts - 1)
    if attempts > tonumber(ARGV[2]) then
      redis.call("lpush", KEYS[3], id)
      redis.call("hset", KEYS[9], id, "myq: job stalled (its worker stopped responding) and has no retries left")
      failed = failed + 1
    elseif backoff > 0 then
      redis.call("zadd", KEYS[7], now + backoff, id)
    else
      redis.call("lpush", KEYS[2], id)
    end
  end
end

-- keep the newest `keep failed` ids; the jobs trimmed off lose their data
if failed > 0 then
  local keep = tonumber(ARGV[4])
  for _, old in ipairs(redis.call("lrange", KEYS[3], keep, -1)) do
    redis.call("hdel", KEYS[8], old)
    redis.call("hdel", KEYS[5], old)
    redis.call("hdel", KEYS[9], old)
  end
  -- ltrim 0 -1 would keep everything, so keep = 0 needs a del
  if keep > 0 then redis.call("ltrim", KEYS[3], 0, keep - 1) else redis.call("del", KEYS[3]) end
end

redis.call("del", KEYS[4])
local running = redis.call("lrange", KEYS[1], 0, -1)
-- unpack in chunks, lua can only pass a limited number of arguments at once
for i = 1, #running, 5000 do
  redis.call("sadd", KEYS[4], unpack(running, i, math.min(i + 4999, #running)))
end

return recovered
