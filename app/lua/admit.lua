-- admit.lua: gate.lua, then reserve.lua, as one atomic script (one Redis round trip).
--
-- Not loaded on its own: app/call_scripts.py puts gate.lua and reserve.lua, unchanged,
-- in front of this file as local functions gate(KEYS, ARGV) and reserve(KEYS, ARGV).
--
-- KEYS     gate.lua's keys, then reserve.lua's keys
-- ARGV[1]  number of gate.lua keys
-- ARGV[2]  number of gate.lua args
-- ARGV[3 .. 2+ARGV[2]]  gate.lua's args; the rest are reserve.lua's args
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

local nkeys, nargs = tonumber(ARGV[1]), tonumber(ARGV[2])
local gated = gate(slice(KEYS, 1, nkeys), slice(ARGV, 3, 2 + nargs))
if gated[1] ~= 1 then
  return {gated}
end
local reserved = reserve(slice(KEYS, nkeys + 1, #KEYS), slice(ARGV, 3 + nargs, #ARGV))
if gated[4] ~= '' and reserved[1] ~= 1
    and redis.call('HGET', KEYS[1], 'probe_id') == gated[4] then
  redis.call('HDEL', KEYS[1], 'probe_ms', 'probe_id')  -- KEYS[1]: gate.lua's breaker key
end
return {gated, reserved}
