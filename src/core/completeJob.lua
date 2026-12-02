--[[

completeJob:
 - removes the finished job from the running list
 - success: moves it to the success list and deletes its data, then trims
   the success list to the newest `keep completed` ids
 - failure: bumps its attempt count, then schedules a retry in the delayed set
   after an exponential backoff (backoff * 2^(attempts-1) ms; straight to
   waiting if backoff is 0), or moves it to failed once retries are used up;
   the failed list is trimmed to the newest `keep failed` ids, and the jobs
   trimmed off lose their data and attempt count
 - the error is only saved when the job moves to failed (not on retries), and
   removed with the rest of the job when it is trimmed off
 - if the job is no longer in running, the stalled check already took it back
   from this worker (it was too slow to heartbeat), so it is left alone
 - then takes the next waiting job (non-blocking), so a busy worker needs one
   round trip per job instead of blmove + hget + multi; skipped when the
   worker is shutting down

keys:
 1. prefix: the queue's key prefix (`myq:<name>:`); the keys used are built
    from it instead of being passed one by one, since this runs for every
    job and each extra arg costs encoding time. (redis wants every key in KEYS
    mainly for redis cluster, which myq doesn't support anyway)
    - running: list of jobs being worked on
    - waiting: list of jobs waiting to run
    - success: list of succeeded jobs
    - failed: list of failed jobs
    - jobs: hashset of job id -> job data
    - attempts: hashset of job id -> failed attempt count
    - stalling: set of job ids on notice for the stalled job check
    - delayed: sorted set of job id -> time (ms) it may run
    - errors: hashset of job id -> error of a failed job

arguments:
 1. job id
 2. "1" if the job succeeded, "0" if it failed
 3. max retries
 4. backoff base in ms
 5. "1" to take the next waiting job, "0" to not (worker is shutting down)
 6. keep completed: how many ids to keep in the success list
 7. keep failed: how many ids to keep in the failed list (with their data)
 8. error message + stack if the job failed

returns:
 { nextId, nextData, nextAttempts } or nil when the waiting list is empty
 (nextData is "" if the job data is missing)
]]

local prefix = KEYS[1]
local running = prefix .. "running"
local waiting = prefix .. "waiting"
local success = prefix .. "success"
local failed = prefix .. "failed"
local jobs = prefix .. "jobs"
local attempts = prefix .. "attempts"
local stalling = prefix .. "stalling"
local delayed = prefix .. "delayed"
local errors = prefix .. "errors"

-- keep the newest `keep` ids of a finished list; with deleteData the trimmed
-- jobs' data and attempt count are deleted too (completed jobs have none left)
local function trim(list, keep, deleteData)
  if deleteData then
    for _, old in ipairs(redis.call("lrange", list, keep, -1)) do
      redis.call("hdel", jobs, old)
      redis.call("hdel", attempts, old)
      redis.call("hdel", errors, old)
    end
  end
  -- ltrim 0 -1 would keep everything, so keep = 0 needs a del
  if keep > 0 then redis.call("ltrim", list, 0, keep - 1) else redis.call("del", list) end
end

local id = ARGV[1]
local removed = redis.call("lrem", running, 1, id)
redis.call("srem", stalling, id)

if removed == 0 then
  -- recovered as stalled, someone else owns it now
elseif ARGV[2] == "1" then
  redis.call("lpush", success, id)
  redis.call("hdel", jobs, id)
  redis.call("hdel", attempts, id)
  trim(success, tonumber(ARGV[6]), false)
else
  local count = redis.call("hincrby", attempts, id, 1)
  local backoff = tonumber(ARGV[4]) * 2 ^ (count - 1)
  if count > tonumber(ARGV[3]) then
    redis.call("lpush", failed, id)
    redis.call("hset", errors, id, ARGV[8])
    trim(failed, tonumber(ARGV[7]), true)
  elseif backoff > 0 then
    local t = redis.call("time")
    local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
    redis.call("zadd", delayed, now + backoff, id)
  else
    redis.call("lpush", waiting, id)
  end
end

if ARGV[5] ~= "1" then return nil end

local nextId = redis.call("lmove", waiting, running, "RIGHT", "LEFT")
if not nextId then return nil end

-- hget gives false for a missing field, and false would cut the reply array short
local data = redis.call("hget", jobs, nextId) or ""
local nextAttempts = redis.call("hget", attempts, nextId) or "0"
return { nextId, data, nextAttempts }
