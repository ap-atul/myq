--[[

promoteDelayed:
 - moves delayed jobs whose time has come into the waiting list, earliest
   first, so a worker blocked on blmove picks them up right away
 - safe to run from many workers at once: the script is atomic, so each job
   is moved exactly once

keys:
 1. delayed: sorted set of job id -> time (ms) it may run
 2. waiting: list of jobs waiting to run

arguments:
 1. max jobs to move in one call (keeps unpack under lua's argument limit)

returns:
 number of jobs moved; if it equals the limit there may be more due
]]

local t = redis.call("time")
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call("zrangebyscore", KEYS[1], "-inf", now, "LIMIT", 0, tonumber(ARGV[1]))
if #due == 0 then return 0 end

redis.call("zrem", KEYS[1], unpack(due))
redis.call("lpush", KEYS[2], unpack(due))
return #due
