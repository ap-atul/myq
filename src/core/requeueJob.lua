--[[

requeueJob:
 - gives back a job this worker took from waiting but never started (it is
   shutting down), without counting it as an attempt
 - pushes it to the right end of waiting, which is the end jobs are taken
   from, so it is the next job to run
 - if the job is no longer in running, the stalled check already took it
   back, so it is left alone

keys:
 1. running: list of jobs being worked on
 2. waiting: list of jobs waiting to run
 3. stalling: set of job ids on notice for the stalled job check

arguments:
 1. job id

returns:
 1 if the job was put back, 0 if it was no longer in running
]]

local id = ARGV[1]
redis.call("srem", KEYS[3], id)
if redis.call("lrem", KEYS[1], 1, id) == 0 then return 0 end
redis.call("rpush", KEYS[2], id)
return 1
