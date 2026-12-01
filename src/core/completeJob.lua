--[[

completeJob:
 - removes the finished job from the running list
 - success: moves it to the success list and deletes its data
 - failure: bumps its attempt count, then re-queues it to waiting, or moves
   it to failed once retries are used up
 - if the job is no longer in running, the stalled check already took it back
   from this worker (it was too slow to heartbeat), so it is left alone
 - then takes the next waiting job (non-blocking), so a busy worker needs one
   round trip per job instead of blmove + hget + multi

keys:
 1. running: list of jobs being worked on
 2. waiting: list of jobs waiting to run
 3. success: list of succeeded jobs
 4. failed: list of failed jobs
 5. jobs: hashset of job id -> job data
 6. attempts: hashset of job id -> failed attempt count
 7. stalling: set of job ids on notice for the stalled job check

arguments:
 1. job id
 2. "1" if the job succeeded, "0" if it failed
 3. max retries

returns:
 { nextId, nextData, nextAttempts } or nil when the waiting list is empty
 (nextData is "" if the job data is missing)
]]

local id = ARGV[1]
local removed = redis.call("lrem", KEYS[1], 1, id)
redis.call("srem", KEYS[7], id)

if removed == 0 then
  -- recovered as stalled, someone else owns it now
elseif ARGV[2] == "1" then
  redis.call("lpush", KEYS[3], id)
  redis.call("hdel", KEYS[5], id)
  redis.call("hdel", KEYS[6], id)
else
  local attempts = redis.call("hincrby", KEYS[6], id, 1)
  if attempts <= tonumber(ARGV[3]) then
    redis.call("lpush", KEYS[2], id)
  else
    redis.call("lpush", KEYS[4], id)
  end
end

local nextId = redis.call("lmove", KEYS[2], KEYS[1], "RIGHT", "LEFT")
if not nextId then return nil end

-- hget gives false for a missing field, and false would cut the reply array short
local data = redis.call("hget", KEYS[5], nextId) or ""
local attempts = redis.call("hget", KEYS[6], nextId) or "0"
return { nextId, data, attempts }
