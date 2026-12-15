-- admit.lua: gate.lua, then reserve.lua, as one atomic script (one Redis round trip).
--
-- Not loaded on its own: app/call_scripts.py puts gate.lua and reserve.lua, unchanged,
-- in front of this file as local functions gate(KEYS, ARGV) and reserve(KEYS, ARGV).
--
-- KEYS     gate.lua's keys, then reserve.lua's keys, then the recent-runs indexes
--          (am:runs, and am:runs:agent:{agent} when the call names an agent)
-- ARGV[1]  number of gate.lua keys
-- ARGV[2]  number of gate.lua args
-- ARGV[3]  number of recent-runs index keys (the last KEYS)
-- ARGV[4]  run id
-- ARGV[5]  most runs an index keeps
-- ARGV[6]  how long a run stays listed after its last call, ms (the run's TTL)
-- ARGV[7 .. 6+ARGV[2]]  gate.lua's args; the rest are reserve.lua's args
--
-- Every call, refused or not, first records its run in the recent-runs indexes (ZSETs:
-- run id -> its last call, ms, Redis clock), so the admin console can list runs, the
-- stopped ones included. Each index drops runs past their TTL and keeps the newest
-- ARGV[5].
--
-- Returns
--   {gate reply}                  the gate refused: nothing is reserved
--   {gate reply, reserve reply}   the gate allowed the call and the reserve ran
--
-- The effects are exactly those of running the two scripts one after the other: a call
-- that passes the gate counts as a step even when the reserve then refuses it. One
-- addition: a breaker probe (gate.lua's 4th reply) that the reserve refuses is never
-- forwarded, so its probe mark is removed and the next call may probe at once.

local function slice(t, from, to)
  local out = {}
  for i = from, to do
    out[#out + 1] = t[i]
  end
  return out
end

local nkeys, nargs, nindex = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local run_id, keep, max_age = ARGV[4], tonumber(ARGV[5]), tonumber(ARGV[6])

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
for i = #KEYS - nindex + 1, #KEYS do
  redis.call('ZADD', KEYS[i], string.format('%.0f', now), run_id)
  redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', string.format('(%.0f', now - max_age))
  redis.call('ZREMRANGEBYRANK', KEYS[i], 0, -keep - 1)
  redis.call('PEXPIRE', KEYS[i], string.format('%.0f', max_age))
end

local gated = gate(slice(KEYS, 1, nkeys), slice(ARGV, 7, 6 + nargs))
if gated[1] ~= 1 then
  return {gated}
end
local reserved = reserve(
  slice(KEYS, nkeys + 1, #KEYS - nindex), slice(ARGV, 7 + nargs, #ARGV))
if gated[4] ~= '' and reserved[1] ~= 1
    and redis.call('HGET', KEYS[1], 'probe_id') == gated[4] then
  redis.call('HDEL', KEYS[1], 'probe_ms', 'probe_id')  -- KEYS[1]: gate.lua's breaker key
end
return {gated, reserved}
