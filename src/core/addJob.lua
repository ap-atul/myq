--[[

addJob:
 - creates job id, uses simple increment command
 - stores the job data against the job id
 - pushes the job id into the waiting list, or into the delayed set when it
   should run later (score = time it may run, from redis' clock so all
   servers agree)

keys:
 1. prefix: the queue's key prefix (`myq:<name>:`); the keys used are built
    from it instead of being passed one by one, since this runs for every
    job and each extra arg costs encoding time. (redis wants every key in KEYS
    mainly for redis cluster, which myq doesn't support anyway)
    - jobid: key to generate for next job id
    - jobs: key for hashset used to store jobs, its key = job.id and value = job.data
    - waiting: key for waiting list which holds new jobs
    - delayed: sorted set of job id -> time (ms) it may run

arguments:
 1. job data: json data for the job
 2. delay in ms, 0 to run right away
]]

local prefix = KEYS[1]
local jobidKey, jobs, waiting, delayed =
  prefix .. "jobid", prefix .. "jobs", prefix .. "waiting", prefix .. "delayed"

local jobId = "" .. redis.call("incr", jobidKey)
-- if hashset already has job with same id; verify unlikely
if redis.call("hsetnx", jobs, jobId, ARGV[1]) == 0 then return nil end

local delay = tonumber(ARGV[2])
if delay > 0 then
  local t = redis.call("time")
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  redis.call("zadd", delayed, now + delay, jobId)
else
  redis.call("lpush", waiting, jobId)
end
return jobId
