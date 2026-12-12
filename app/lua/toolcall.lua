-- toolcall.lua: response-side loop check (PLAN §3.2). Runs after a successful response.
--
-- KEYS[1]  history  am:tch:{run}  list: the run's last response tool-call fingerprints,
--                                 newest first (at most K x max_cycle)
-- KEYS[2]  breaker  am:brk:{run}
-- KEYS[3]  stream   am:events       breaker_open is XADDed when it opens
-- KEYS[4]  run budget am:b:run:{run} read only (spent, for the event)
-- KEYS[5]  events   am:run:{run}:breaker  list of breaker events (last 20)
-- KEYS[6], KEYS[7]  agent breaker and agent trips (agenttrip.lua)
-- ARGV[1]  fingerprint of the response's first tool call, or "" (no tool call)
-- ARGV[2]  K, repetitions of the same tool call, or cycle of tool calls, that are a loop
-- ARGV[3]  absolute expiry, unix seconds (the run key's)
-- ARGV[4]  stream MAXLEN (approximate)
-- ARGV[5..7]  run id, agent, team (for the event)
-- ARGV[8]  max_cycle, the longest cycle looked for (1 = identical calls in a row only)
-- ARGV[9..11]  agent breaker: runs, window ms, open ms (agenttrip.lua; runs 0 = off)
--
-- Returns {count, opened, cycle, agent_opened}: the latest tool calls are `count` repetitions in a row
-- of a cycle of `cycle` calls (cycle 1: the same call `count` times in a row; cycle 2:
-- A, B, A, B...). The longest repetition wins; on a tie, the shortest cycle. At
-- count >= K the breaker opens with reason "loop", so the run's next call is refused
-- (this response has already been delivered).

local history, brk_key = KEYS[1], KEYS[2]
local fingerprint = ARGV[1]
local k = tonumber(ARGV[2])
local expire_at = ARGV[3]
local max_cycle = tonumber(ARGV[8])

if fingerprint == '' then
  redis.call('DEL', history)  -- a response without a tool call breaks every cycle
  return {0, 0, 0, 0}
end

redis.call('LPUSH', history, fingerprint)
redis.call('LTRIM', history, 0, k * max_cycle - 1)
redis.call('EXPIREAT', history, expire_at)
local h = redis.call('LRANGE', history, 0, -1)

-- For each cycle length p: how far back the history keeps repeating with period p
-- (h[i] == h[i - p]), in whole repetitions of the newest p calls.
local count, cycle = 1, 1
for p = 1, math.min(max_cycle, #h) do
  local n = p
  while n < #h and h[n + 1] == h[n + 1 - p] do
    n = n + 1
  end
  local reps = math.floor(n / p)
  if reps > count then
    count, cycle = reps, p
  end
end

if count >= k and redis.call('EXISTS', brk_key) == 0 then
  local t = redis.call('TIME')
  local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  redis.call('HSET', brk_key, 'reason', 'loop', 'source', 'response_tool_calls',
    'opened_ms', string.format('%.0f', now_ms))
  redis.call('EXPIREAT', brk_key, expire_at)
  redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[4], '*',
    'type', 'breaker_open', 'run', ARGV[5], 'agent', ARGV[6], 'team', ARGV[7],
    'reason', 'loop', 'source', 'response_tool_calls', 'count', count, 'cycle', cycle,
    'spent', redis.call('HGET', KEYS[4], 'spent') or '0')
  redis.call('RPUSH', KEYS[5], cjson.encode({event = 'open', reason = 'loop',
    source = 'response_tool_calls', count = count, cycle = cycle,
    at_ms = string.format('%.0f', now_ms)}))
  redis.call('LTRIM', KEYS[5], -20, -1)
  redis.call('EXPIREAT', KEYS[5], expire_at)
  local agent_opened = agenttrip({KEYS[6], KEYS[7], KEYS[3]}, {ARGV[6], ARGV[7], ARGV[5],
    ARGV[9], ARGV[10], ARGV[11], string.format('%.0f', now_ms), ARGV[4]})
  return {count, 1, cycle, agent_opened}
end
return {count, 0, cycle, 0}
