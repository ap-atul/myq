--[[

addJob:
 - creates job id, uses simple increment command
 - stores the job data against the job id
 - pushes the job  into the running queue

keys:
 1. jobId: key to generate for next job id
 2. jobs: key for hashset used to store jobs, its key = job.id and value = job.data
 3. waiting: key for waiting list which holds new jobs

arguments:
 1. job data: json data for the job
]]

local jobId = "" .. redis.call("incr", KEYS[1])
-- if hashset already has job with same id; verify unlikely
if redis.call("hsetnx", KEYS[2], jobId, ARGV[1]) == 0 then return nil end
redis.call("lpush", KEYS[3], jobId)
return jobId
