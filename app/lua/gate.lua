-- gate.lua: the per-run circuit breaker, step cap and request-loop check (PLAN §3.2, §3.3).
-- Runs once per request, before reserve.lua. A refused call reserves nothing.
--
-- KEYS[1]  breaker      am:brk:{run}    hash; present = OPEN (reason, source, steps,
--                                       opened_ms; probe_ms and probe_id while HALF-OPEN)
-- KEYS[2]  step count   am:steps:{run}  integer
-- KEYS[3]  fingerprints am:fp:{run}     hash: fingerprint -> times seen
-- KEYS[4]  run budget   am:b:run:{run}  read only (spent, for the 429 body)
-- KEYS[5]  event stream am:events       breaker_open is XADDed when it opens
-- KEYS[6]  history      am:run:{run}:breaker  list of breaker events (last 20)
-- KEYS[7]  agent breaker am:agbrk:{agent}  present = the whole agent is stopped
-- KEYS[8]  agent trips   am:agtrips:{agent}  (agenttrip.lua)
-- ARGV[1]  step cap
-- ARGV[2]  repeat threshold
-- ARGV[3]  request fingerprint, or "" (fewer than 2 messages, or loop-exempt)
-- ARGV[4]  absolute expiry, unix seconds (the run key's: these keys share its TTL)
-- ARGV[5]  stream MAXLEN (approximate)
-- ARGV[6..8]  run id, agent, team (for the event; "" when absent)
-- ARGV[9]  cool-down, ms: a breaker opened for a loop lets one probe call through this
--          long after it opened (0 = it stays open until an admin reset)
-- ARGV[10] probe lease, ms: while a probe is out, other calls are refused for at most
--          this long (then a new probe may go; the old one can't finish the job)
-- ARGV[11..13]  agent breaker: runs, window ms, open ms (agenttrip.lua; runs 0 = off)
-- ARGV[14] this call's id (its reservation id): the probe's marker if it becomes one.
--          Unique per call, unlike a timestamp: two probes in the same millisecond
--          must not be taken for each other.
--
-- Returns
--   {1, steps, repeats, probe}                         allowed; probe = the probe's
--                                                      marker (ARGV[14]), or ""
--   {0, reason, spent, steps, repeats, new, retry_ms, agent_opened}
--        refused; new = 1 if this call opened the run's breaker; retry_ms = when a call
--        may go again, or -1 (admin reset only); agent_opened = 1 if that opening also
--        opened the agent's breaker. reason "agent": the agent's breaker is open.
--
-- The call that opens the breaker is refused too. A probe goes through every check
-- below like any call, so if it repeats a looping request it opens the breaker again
-- (a fresh cool-down). Otherwise finish.lua (probe.lua) closes or reopens the breaker
-- once its response is in.

local brk_key, steps_key, fp_key, run_key = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local stream, history = KEYS[5], KEYS[6]
local step_cap = tonumber(ARGV[1])
local threshold = tonumber(ARGV[2])
local fingerprint = ARGV[3]
local expire_at = ARGV[4]
local maxlen = ARGV[5]
local run_id, agent, team = ARGV[6], ARGV[7], ARGV[8]
local cooldown_ms = tonumber(ARGV[9])
local lease_ms = tonumber(ARGV[10])
local agent_runs, agent_window_ms, agent_open_ms = ARGV[11], ARGV[12], ARGV[13]
local agent_opened = 0

local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function spent()
  return redis.call('HGET', run_key, 'spent') or '0'
end

local function open(reason, source, steps)
  local now = now_ms()
  redis.call('DEL', brk_key)  -- a probe that reopens it: no probe fields left behind
  redis.call('HSET', brk_key, 'reason', reason, 'source', source, 'steps', steps,
    'opened_ms', string.format('%.0f', now))
  redis.call('EXPIREAT', brk_key, expire_at)
  redis.call('XADD', stream, 'MAXLEN', '~', maxlen, '*',
    'type', 'breaker_open', 'run', run_id, 'agent', agent, 'team', team,
    'reason', reason, 'source', source, 'steps', steps, 'spent', spent())
  redis.call('RPUSH', history, cjson.encode({event = 'open', reason = reason,
    source = source, steps = steps, at_ms = string.format('%.0f', now)}))
  redis.call('LTRIM', history, -20, -1)
  redis.call('EXPIREAT', history, expire_at)
  agent_opened = agenttrip({KEYS[7], KEYS[8], stream}, {agent, team, run_id, agent_runs,
    agent_window_ms, agent_open_ms, string.format('%.0f', now), maxlen})
end

-- When a call refused for `reason` may try again: -1 = only after an admin reset.
local function first_retry(reason)
  if reason == 'loop' and cooldown_ms > 0 then
    return cooldown_ms
  end
  return -1
end

-- The agent's breaker first: while it's open, none of the agent's runs gets a step.
if agent ~= '' then
  local agent_left = redis.call('PTTL', KEYS[7])
  if agent_left > 0 then
    local steps = tonumber(redis.call('GET', steps_key) or '0')
    return {0, 'agent', spent(), steps, 0, 0, agent_left, 0}
  end
end

local probe = ''
local brk = redis.call('HMGET', brk_key, 'reason', 'opened_ms', 'probe_ms')
local reason = brk[1]
if reason then
  local steps = tonumber(redis.call('GET', steps_key) or '0')
  if reason ~= 'loop' or cooldown_ms <= 0 then
    return {0, reason, spent(), steps, 0, 0, -1, 0}
  end
  local now = now_ms()
  local wait = tonumber(brk[2] or '0') + cooldown_ms - now
  if brk[3] then  -- HALF-OPEN: a probe is out
    wait = math.max(wait, tonumber(brk[3]) + lease_ms - now)
  end
  if wait > 0 then
    if brk[3] then
      wait = math.min(wait, cooldown_ms)  -- a hint: the probe usually ends much sooner
    end
    return {0, reason, spent(), steps, 0, 0, wait, 0}
  end
  -- Cooled down (or the last probe's lease ran out): this call is the probe.
  probe = ARGV[14]
  redis.call('HSET', brk_key, 'probe_ms', string.format('%.0f', now), 'probe_id', probe)
  redis.call('RPUSH', history, cjson.encode({event = 'half_open',
    at_ms = string.format('%.0f', now)}))
  redis.call('LTRIM', history, -20, -1)
  redis.call('EXPIREAT', history, expire_at)
end

local steps = redis.call('INCR', steps_key)
redis.call('EXPIREAT', steps_key, expire_at)
if steps > step_cap then
  open('step_cap', 'step_cap', steps)
  return {0, 'step_cap', spent(), steps, 0, 1, -1, agent_opened}
end

local repeats = 0
if fingerprint ~= '' then
  repeats = redis.call('HINCRBY', fp_key, fingerprint, 1)
  redis.call('EXPIREAT', fp_key, expire_at)
  if repeats >= threshold then
    open('loop', 'request_repeats', steps)
    return {0, 'loop', spent(), steps, repeats, 1, first_retry('loop'), agent_opened}
  end
end

return {1, steps, repeats, probe}
