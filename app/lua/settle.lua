-- settle.lua: turn a reservation into actual spend, exactly once, and emit its events.
--
-- KEYS[1]                 reservation index  am:resv (ZSET)
-- KEYS[2]                 reservation hash   am:r:{id}
-- KEYS[3]                 event stream       am:events
-- KEYS[3+i]   i = 1..n    the level hashes the reservation was made on
-- KEYS[3+n+(i-1)*m+j]     threshold flag for level i, threshold j  (am:alert:...:{bp})
-- KEYS[#KEYS]             run report stats  am:run:{id}:stats (hash; expires with run)
--
-- ARGV[1]  reservation id         ARGV[2]  actual cost, integer micro-USD
-- ARGV[3]  tombstone TTL, ms      ARGV[4]  stream MAXLEN (approximate)
-- ARGV[5]  n (levels)             ARGV[6]  m (thresholds)
-- ARGV[6+j]                 threshold j in basis points, increasing
-- ARGV[7+m+2(i-1)]          level i name (run | agent | team)
-- ARGV[8+m+2(i-1)]          level i absolute expiry, unix seconds
-- ARGV[7+m+2n ..]           run, agent, team, then call_settled field/value pairs
--                           (prompt_tokens, completion_tokens and estimate_micro
--                           are also summed into the run's stats)
--
-- Returns
--   1  reservation found: reserved -= amount and spent += actual at each level
--   0  reservation gone (no trace of it): spent += actual only
--   2  already settled: nothing changes, no events
--   3  swept: a sweep found it expired and charged its estimate (sweep.lua left a
--      `swept` tombstone); spent += actual - estimate, so the call ends up costing its
--      actual cost once. Not counted as a second call in the run report.
--
-- Not loaded on its own: app/lua_source.py puts thresholds.lua in front of it, which
-- checks each level's alert thresholds after its spent went up.

local index_key, resv_key, stream = KEYS[1], KEYS[2], KEYS[3]
local resv_id = ARGV[1]
local actual_s = ARGV[2]
local tombstone_ms = ARGV[3]
local maxlen = ARGV[4]
local n = tonumber(ARGV[5])
local m = tonumber(ARGV[6])
local base = 7 + m + 2 * n
local run_id, agent, team = ARGV[base], ARGV[base + 1], ARGV[base + 2]

local stored = redis.call('HMGET', resv_key, 'amount', 'settled', 'swept', 'charged')
local amount, settled, swept = stored[1], stored[2], stored[3]
local charged = {}  -- the level keys the sweep charged (a level key that had expired
for key in string.gmatch(stored[4] or '', '[^\n]+') do  -- by then wasn't)
  charged[key] = true
end
if settled then
  return 2
end

local function int_s(x)
  return string.format('%.0f', x)
end

-- What this settle adds to spent: the actual cost, less what a sweep already charged.
local delta_s = actual_s
if swept then
  delta_s = int_s(tonumber(actual_s) - tonumber(swept))
end
local bps = {}
for j = 1, m do
  bps[j] = ARGV[6 + j]
end

for i = 1, n do
  local key = KEYS[3 + i]
  local name = ARGV[7 + m + 2 * (i - 1)]
  local expire_at = ARGV[8 + m + 2 * (i - 1)]
  if amount and amount ~= '0' then
    -- Negate as a string: Lua 5.1 would format a large number as 1e+14.
    local reserved = redis.call('HINCRBY', key, 'reserved', '-' .. amount)
    if reserved < 0 then
      -- Only possible if the level key expired and was re-created mid-call.
      redis.call('HSET', key, 'reserved', 0)
    end
  end
  local spent = redis.call('HINCRBY', key, 'spent', charged[key] and delta_s or actual_s)
  if redis.call('TTL', key) == -1 then
    redis.call('EXPIREAT', key, expire_at)
  end
  local tkeys = {key, stream}
  for j = 1, m do
    tkeys[2 + j] = KEYS[3 + n + (i - 1) * m + j]
  end
  thresholds(tkeys, {'threshold_crossed', name, int_s(spent), expire_at, maxlen, run_id,
    agent, team, unpack(bps)})
end

redis.call('ZREM', index_key, resv_id)
redis.call('DEL', resv_key)
redis.call('HSET', resv_key, 'settled', '1')
redis.call('PEXPIRE', resv_key, tombstone_ms)

-- Run report (GET /runs/{id}): running totals, kept here rather than by scanning the
-- stream. Level 1 is always the run, so its expiry is the run key's.
local stats_key = KEYS[#KEYS]
if not swept then
  redis.call('HINCRBY', stats_key, 'calls', 1)  -- a swept call was counted by the sweep
end
redis.call('HINCRBY', stats_key, 'cost_micro', delta_s)
for k = base + 3, #ARGV - 1, 2 do
  local field = ARGV[k]
  if field == 'prompt_tokens' or field == 'completion_tokens' or field == 'cached_tokens'
      or (field == 'estimate_micro' and not swept) then
    redis.call('HINCRBY', stats_key, field, ARGV[k + 1])
  end
end
if agent ~= '' then redis.call('HSET', stats_key, 'agent', agent) end
if team ~= '' then redis.call('HSET', stats_key, 'team', team) end
if n >= 1 then redis.call('EXPIREAT', stats_key, ARGV[8 + m]) end

-- cost_micro is what this event added to spent, so summing call_settled gives spent.
local state = amount and 'released' or 'gone'
if swept then
  state = 'swept'
end
local event = {'type', 'call_settled', 'run', run_id, 'agent', agent, 'team', team,
  'cost_micro', delta_s, 'reservation', resv_id, 'reservation_state', state}
if swept then
  event[#event + 1] = 'actual_micro'
  event[#event + 1] = actual_s
  event[#event + 1] = 'swept_micro'
  event[#event + 1] = swept
end
for k = base + 3, #ARGV do
  event[#event + 1] = ARGV[k]
end
redis.call('XADD', stream, 'MAXLEN', '~', maxlen, '*', unpack(event))

if amount then
  return 1
elseif swept then
  return 3
end
return 0
