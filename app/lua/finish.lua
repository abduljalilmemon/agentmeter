-- finish.lua: settle.lua, then (optionally) toolcall.lua, as one atomic script.
--
-- Not loaded on its own: app/call_scripts.py puts settle.lua and toolcall.lua, unchanged,
-- in front of this file as local functions settle(KEYS, ARGV) and toolcall(KEYS, ARGV).
--
-- KEYS     settle.lua's keys, then toolcall.lua's keys (none: no tool-call check)
-- ARGV[1]  number of settle.lua keys
-- ARGV[2]  number of settle.lua args
-- ARGV[3 .. 2+ARGV[2]]  settle.lua's args; the rest are toolcall.lua's args
--
-- Returns
--   {settle code}                  no tool-call check was asked for
--   {settle code, count, opened, cycle}   with toolcall.lua's reply
--
-- The effects are exactly those of running the two scripts one after the other. The
-- tool-call check runs whatever settle returns (also for a duplicate settle), and its
-- breaker_open event reads the run's spent after this call's cost was added.

local function slice(t, from, to)
  local out = {}
  for i = from, to do
    out[#out + 1] = t[i]
  end
  return out
end

local nkeys, nargs = tonumber(ARGV[1]), tonumber(ARGV[2])
local code = settle(slice(KEYS, 1, nkeys), slice(ARGV, 3, 2 + nargs))
if #KEYS == nkeys then
  return {code}
end
local streak = toolcall(slice(KEYS, nkeys + 1, #KEYS), slice(ARGV, 3 + nargs, #ARGV))
return {code, streak[1], streak[2], streak[3]}
