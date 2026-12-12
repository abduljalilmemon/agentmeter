-- finish.lua: settle.lua, then (optionally) toolcall.lua, then (optionally) probe.lua, as
-- one atomic script.
--
-- Not loaded on its own: app/call_scripts.py puts settle.lua, toolcall.lua and probe.lua,
-- unchanged, in front of this file as local functions settle(KEYS, ARGV), toolcall(KEYS,
-- ARGV) and probe(KEYS, ARGV).
--
-- KEYS     settle.lua's keys, then toolcall.lua's keys, then probe.lua's keys
-- ARGV[1]  number of settle.lua keys
-- ARGV[2]  number of settle.lua args
-- ARGV[3]  number of toolcall.lua keys (0: no tool-call check)
-- ARGV[4]  number of toolcall.lua args
-- ARGV[5 ..]  settle.lua's args, then toolcall.lua's args; the rest are probe.lua's
--             (none: this call isn't a breaker probe)
--
-- Returns {settle code, count, opened, cycle, probe, agent_opened}: count, opened and
-- cycle are toolcall.lua's reply (0, 0, 0 without the check), probe is probe.lua's code
-- (-1 without), agent_opened = 1 if either opened the agent's breaker.
--
-- The effects are exactly those of running the scripts one after the other. The
-- tool-call check runs whatever settle returns (also for a duplicate settle), and its
-- breaker_open event reads the run's spent after this call's cost was added. probe.lua
-- is told toolcall.lua's count, so a probe that repeats the loop reopens the breaker.

local function slice(t, from, to)
  local out = {}
  for i = from, to do
    out[#out + 1] = t[i]
  end
  return out
end

local skeys, sargs = tonumber(ARGV[1]), tonumber(ARGV[2])
local tkeys, targs = tonumber(ARGV[3]), tonumber(ARGV[4])
local a = 5  -- next ARGV
local code = settle(slice(KEYS, 1, skeys), slice(ARGV, a, a + sargs - 1))
a = a + sargs

local streak, k = {0, 0, 0, 0}, 0
if tkeys > 0 then
  local args = slice(ARGV, a, a + targs - 1)
  k = tonumber(args[2])
  streak = toolcall(slice(KEYS, skeys + 1, skeys + tkeys), args)
  a = a + targs
end

local probed = {-1, 0}
if #KEYS > skeys + tkeys then
  local args = slice(ARGV, a, #ARGV)
  args[#args + 1] = streak[1]
  args[#args + 1] = k
  probed = probe(slice(KEYS, skeys + tkeys + 1, #KEYS), args)
end
return {code, streak[1], streak[2], streak[3], probed[1],
  math.max(streak[4], probed[2])}
