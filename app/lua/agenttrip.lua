-- agenttrip.lua: counts a run's breaker opening towards its agent's breaker.
--
-- Not loaded on its own: app/call_scripts.py and app/breaker.py put it, unchanged, in
-- front of gate.lua, toolcall.lua and probe.lua as local function agenttrip(KEYS, ARGV),
-- and they call it each time they open a run's breaker.
--
-- KEYS[1]  agent breaker  am:agbrk:{agent}   hash; present = OPEN (reason, runs,
--                                            opened_ms); expires when it closes
-- KEYS[2]  agent trips    am:agtrips:{agent} ZSET: run id -> when its breaker last
--                                            opened, ms
-- KEYS[3]  event stream   am:events          breaker_open (level agent) is XADDed
-- ARGV[1]  agent ("" = no agent: nothing to count)
-- ARGV[2]  team, ARGV[3] run id (for the event)
-- ARGV[4]  runs: this many distinct runs stopped within the window open it (0 = off)
-- ARGV[5]  window, ms
-- ARGV[6]  how long it stays open, ms
-- ARGV[7]  now, ms (the caller's Redis TIME)
-- ARGV[8]  stream MAXLEN (approximate)
--
-- Returns 1 if this opening opened the agent breaker, else 0. A run counts once however
-- often its breaker reopens (a half-open probe that loops again), so one stubborn run
-- can't stop its whole agent.

local brk, trips = KEYS[1], KEYS[2]
local agent, team, run_id = ARGV[1], ARGV[2], ARGV[3]
local threshold = tonumber(ARGV[4])
local window_ms, open_ms, now = tonumber(ARGV[5]), tonumber(ARGV[6]), tonumber(ARGV[7])

if agent == '' or threshold <= 0 then
  return 0
end

redis.call('ZADD', trips, string.format('%.0f', now), run_id)
redis.call('ZREMRANGEBYSCORE', trips, '-inf', string.format('(%.0f', now - window_ms))
redis.call('PEXPIRE', trips, string.format('%.0f', window_ms))
local runs = redis.call('ZCARD', trips)
if runs < threshold or redis.call('EXISTS', brk) == 1 then
  return 0
end

redis.call('HSET', brk, 'reason', 'runs_stopped', 'runs', runs,
  'opened_ms', string.format('%.0f', now), 'last_run', run_id)
redis.call('PEXPIRE', brk, string.format('%.0f', open_ms))
redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[8], '*',
  'type', 'breaker_open', 'level', 'agent', 'agent', agent, 'team', team, 'run', run_id,
  'reason', 'runs_stopped', 'runs', runs, 'open_ms', string.format('%.0f', open_ms))
return 1
