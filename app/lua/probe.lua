-- probe.lua: ends a HALF-OPEN breaker's probe call (gate.lua let it through after the
-- cool-down). Runs in finish.lua, after settle.lua and toolcall.lua.
--
-- KEYS[1]  breaker    am:brk:{run}
-- KEYS[2]  stream     am:events       breaker_open / breaker_closed are XADDed
-- KEYS[3]  run budget am:b:run:{run}  read only (spent, for the event)
-- KEYS[4]  events     am:run:{run}:breaker  list of breaker events (last 20)
-- KEYS[5], KEYS[6]  agent breaker and agent trips (agenttrip.lua)
-- ARGV[1]  the probe's marker (the probe_id gate.lua returned: its reservation id)
-- ARGV[2]  "1" = the call completed (a whole response), "0" = it failed or was cut
-- ARGV[3]  absolute expiry, unix seconds (the run key's)
-- ARGV[4]  stream MAXLEN (approximate)
-- ARGV[5..7]  run id, agent, team (for the event)
-- ARGV[8..10]  agent breaker: runs, window ms, open ms (agenttrip.lua; runs 0 = off)
-- ARGV[11] appended by finish.lua: toolcall.lua's repetition count for this response,
--          or 0 when no tool-call check ran
-- ARGV[12] appended by finish.lua: the count that is a loop (K), or 0
--
-- Returns {code, agent_opened}, code:
--   0  not this probe's breaker any more (reset, reopened, or a newer probe took over):
--      nothing changed
--   1  closed: the probe completed and didn't repeat the loop
--   2  reopened: the probe's tool call repeated the loop (a fresh cool-down)
--   3  released: the probe failed or was cut, so it shows nothing; the breaker stays
--      open and the next call may probe at once

local brk_key, stream, history = KEYS[1], KEYS[2], KEYS[4]
local marker, completed = ARGV[1], ARGV[2] == '1'
local expire_at, maxlen = ARGV[3], ARGV[4]
local run_id, agent, team = ARGV[5], ARGV[6], ARGV[7]
local count, k = tonumber(ARGV[11]), tonumber(ARGV[12])

if redis.call('HGET', brk_key, 'probe_id') ~= marker then
  return {0, 0}
end

local function spent()
  return redis.call('HGET', KEYS[3], 'spent') or '0'
end

local function record(entry)
  redis.call('RPUSH', history, cjson.encode(entry))
  redis.call('LTRIM', history, -20, -1)
  redis.call('EXPIREAT', history, expire_at)
end

local t = redis.call('TIME')
local now = string.format('%.0f', tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000))

if k > 0 and count >= k then
  local steps = redis.call('HGET', brk_key, 'steps')
  redis.call('DEL', brk_key)
  redis.call('HSET', brk_key, 'reason', 'loop', 'source', 'response_tool_calls',
    'opened_ms', now)
  if steps then
    redis.call('HSET', brk_key, 'steps', steps)
  end
  redis.call('EXPIREAT', brk_key, expire_at)
  redis.call('XADD', stream, 'MAXLEN', '~', maxlen, '*',
    'type', 'breaker_open', 'run', run_id, 'agent', agent, 'team', team,
    'reason', 'loop', 'source', 'response_tool_calls', 'count', count, 'probe', 1,
    'spent', spent())
  record({event = 'open', reason = 'loop', source = 'response_tool_calls', count = count,
    probe = true, at_ms = now})
  -- The run counts once towards its agent's breaker, so a reopen rarely opens it.
  return {2, agenttrip({KEYS[5], KEYS[6], stream}, {agent, team, run_id, ARGV[8], ARGV[9],
    ARGV[10], now, maxlen})}
end

if completed then
  redis.call('DEL', brk_key)
  redis.call('XADD', stream, 'MAXLEN', '~', maxlen, '*',
    'type', 'breaker_closed', 'run', run_id, 'agent', agent, 'team', team,
    'how', 'probe', 'spent', spent())
  record({event = 'close', how = 'probe', at_ms = now})
  return {1, 0}
end

redis.call('HDEL', brk_key, 'probe_ms', 'probe_id')
record({event = 'probe_failed', at_ms = now})
return {3, 0}
