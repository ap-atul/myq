--[[

addJob:
 - creates job id, uses simple increment command
 - stores the job data against the job id
 - pushes the job id into the waiting list, or into the delayed set when it
   should run later (score = time it may run, from redis' clock so all
   servers agree)

keys:
 1. jobId: key to generate for next job id
 2. jobs: key for hashset used to store jobs, its key = job.id and value = job.data
 3. waiting: key for waiting list which holds new jobs
 4. delayed: sorted set of job id -> time (ms) it may run

arguments:
 1. job data: json data for the job
 2. delay in ms, 0 to run right away
]]

local jobId = "" .. redis.call("incr", KEYS[1])
-- if hashset already has job with same id; verify unlikely
if redis.call("hsetnx", KEYS[2], jobId, ARGV[1]) == 0 then return nil end

local delay = tonumber(ARGV[2])
if delay > 0 then
  local t = redis.call("time")
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  redis.call("zadd", KEYS[4], now + delay, jobId)
else
  redis.call("lpush", KEYS[3], jobId)
end
return jobId
