--[[

checkStalled:
 - runs at most once per stall interval across all workers (guarded by a NX key)
 - any job still in the stalling set was in running at the previous check and
   no worker has claimed it since (heartbeat / completeJob remove claimed ids),
   so its worker is gone: take it out of running and treat it as a failed
   attempt, re-queue to waiting or move to failed once retries are used up
 - then puts every job currently in running on notice for the next check

keys:
 1. running: list of jobs being worked on
 2. waiting: list of jobs waiting to run
 3. failed: list of failed jobs
 4. stalling: set of job ids on notice since the last check
 5. attempts: hashset of job id -> failed attempt count
 6. stallCheck: lock key so only one worker runs the check per interval

arguments:
 1. stall interval in ms
 2. max retries

returns:
 number of recovered jobs, or -1 if another worker ran the check this interval
]]

if not redis.call("set", KEYS[6], "1", "NX", "PX", ARGV[1]) then return -1 end

local recovered = 0
local stalled = redis.call("smembers", KEYS[4])
for _, id in ipairs(stalled) do
  -- 0 means the job finished between the check and now, nothing to recover
  if redis.call("lrem", KEYS[1], 1, id) > 0 then
    recovered = recovered + 1
    local attempts = redis.call("hincrby", KEYS[5], id, 1)
    if attempts <= tonumber(ARGV[2]) then
      redis.call("lpush", KEYS[2], id)
    else
      redis.call("lpush", KEYS[3], id)
    end
  end
end

redis.call("del", KEYS[4])
local running = redis.call("lrange", KEYS[1], 0, -1)
-- unpack in chunks, lua can only pass a limited number of arguments at once
for i = 1, #running, 5000 do
  redis.call("sadd", KEYS[4], unpack(running, i, math.min(i + 4999, #running)))
end

return recovered
