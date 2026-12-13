-- thresholds.lua: one budget level's alert thresholds, after its `spent` went up.
--
-- Not loaded on its own: app/lua_source.py puts it, unchanged, in front of settle.lua
-- and sweep.lua as local function thresholds(KEYS, ARGV).
--
-- KEYS[1]      the level hash  am:b:run:..., am:b:agent:..., am:b:team:...
-- KEYS[2]      event stream    am:events
-- KEYS[2+j]    threshold j's flag  am:alert:{level key without am:b:}:{bp}
-- ARGV[1]      level name (run | agent | team)
-- ARGV[2]      the level's spent after the change, integer micro-USD
-- ARGV[3]      absolute expiry for a new flag, unix seconds (the level key's)
-- ARGV[4]      stream MAXLEN (approximate)
-- ARGV[5..7]   run, agent, team (for the event)
-- ARGV[7+j]    threshold j in basis points, increasing
--
-- Thresholds are measured on `spent` (not spent + reserved): the level crosses threshold
-- bp when spent * 10000 >= limit * bp. It is evaluated exactly with integers only: with
-- limit = q * 10000 + r, that is spent >= q * bp + ceil(r * bp / 10000), and no
-- intermediate value exceeds the limit (so stays below 2^53). A crossing is emitted
-- only if SET NX of its flag succeeds, so each (level key, threshold) fires once,
-- however many replicas settle at the same time. Returns how many crossed now.

local key, stream = KEYS[1], KEYS[2]
local name, spent, expire_at, maxlen = ARGV[1], tonumber(ARGV[2]), ARGV[3], ARGV[4]
local run_id, agent, team = ARGV[5], ARGV[6], ARGV[7]
local m = #ARGV - 7

-- Smallest integer spent with spent * 10000 >= limit * bp.
local function needed(limit, bp)
  local q = math.floor(limit / 10000)
  local r = limit - q * 10000
  if r < 0 then q = q - 1; r = r + 10000 elseif r >= 10000 then q = q + 1; r = r - 10000 end
  return q * bp + math.floor((r * bp + 9999) / 10000)
end

local limit = tonumber(redis.call('HGET', key, 'limit') or '0')
local crossed = 0
if limit > 0 then
  for j = 1, m do
    local bp = tonumber(ARGV[7 + j])
    if spent < needed(limit, bp) then
      break  -- thresholds are increasing
    end
    local flag = KEYS[2 + j]
    if redis.call('SET', flag, '1', 'NX', 'EXAT', expire_at) then
      redis.call('XADD', stream, 'MAXLEN', '~', maxlen, '*',
        'type', 'threshold_crossed', 'level', name, 'key', key,
        'threshold_bp', ARGV[7 + j], 'spent', string.format('%.0f', spent),
        'limit', string.format('%.0f', limit), 'run', run_id, 'agent', agent, 'team', team)
      crossed = crossed + 1
    else
      -- Already fired: keep the flag alive as long as its (sliding) budget key.
      redis.call('EXPIREAT', flag, expire_at, 'GT')
    end
  end
end
return crossed
