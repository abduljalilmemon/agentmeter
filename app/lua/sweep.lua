-- sweep.lua: reclaim reservations whose expiry passed without a settle.
--
-- KEYS[1]  reservation index  am:resv (ZSET: id -> expiry, unix ms)
-- KEYS[2]  event stream       am:events
-- ARGV[1]  batch size (max ids taken per call)
-- ARGV[2]  reservation hash key prefix, "am:r:"
-- ARGV[3]  "1" = charge the estimate (sweep_charges_estimate), "0" = release only
-- ARGV[4]  swept tombstone TTL, ms (run_ttl_seconds: a swept call can still settle long
--          after, e.g. a stream whose heartbeats failed while Redis was unreachable)
-- ARGV[5]  stream MAXLEN (approximate)
-- ARGV[6..]  alert thresholds in basis points, increasing (thresholds.lua)
--
-- An expired reservation is a call that never settled: the process was killed mid-call,
-- or it couldn't reach Redis for longer than reservation_ttl_seconds. The upstream may
-- well have billed it, so by default its estimate (the worst case) is charged, as the
-- rest of AgentMeter errs on the side of counting too much:
--
--   at every level key that still exists: reserved -= amount, spent += amount, and its
--   alert thresholds are checked; the run report counts the call; a call_settled event
--   (reservation_state "swept", how "estimate:swept") records it. The reservation hash
--   is replaced by a tombstone {swept = amount, charged = the level keys charged} that
--   lives as long as a run key, so a settle that arrives late corrects spent to the
--   actual cost (settle.lua) instead of adding it on top.
--
-- With ARGV[3] = "0", the estimate is only released (reserved -= amount) and the hash
-- deleted: a late settle then adds its cost, and a call that never settles costs 0.
--
-- Returns {released, examined, agent1, team1, amount1, agent2, ...}: one triple per
-- charged reservation, for the spend metric.
--
-- Runs atomically, so any number of replicas can sweep at once and race with settle.
-- Whichever runs first owns the reservation: settle removes the id from the index, and
-- a sweep replaces the hash. The reservation, level, stats and flag keys are derived
-- from the index, not passed in KEYS: fine on a single Redis node (the deployment this
-- project supports), not on Redis Cluster.

local index_key, stream = KEYS[1], KEYS[2]
local limit = tonumber(ARGV[1])
local prefix = ARGV[2]
local charge = ARGV[3] == '1'
local tombstone_ms, maxlen = ARGV[4], ARGV[5]
local bps = {}
for j = 6, #ARGV do
  bps[#bps + 1] = ARGV[j]
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local ids = redis.call('ZRANGEBYSCORE', index_key, '-inf', string.format('%.0f', now_ms),
  'LIMIT', 0, limit)

-- Who a level key belongs to: am:b:run:{run}, am:b:agent:{agent}:{day},
-- am:b:team:{team}:{month}, am:b:global:{day} (nobody's: its name only). Ids may contain ':', so the period is cut from the end.
-- Only for reservations made before reserve.lua kept run, agent and team in the hash
-- (an agent without a configured budget has no level key to read it from).
local function owner(key)
  local run = key:match('^am:b:run:(.+)$')
  if run then return 'run', run end
  local agent = key:match('^am:b:agent:(.+):%d+$')
  if agent then return 'agent', agent end
  local team = key:match('^am:b:team:(.+):%d+$')
  if team then return 'team', team end
  if key:match('^am:b:global:%d+$') then return 'global', '' end
  return nil, nil
end

local released = 0
local out = {}
for _, id in ipairs(ids) do
  local resv_key = prefix .. id
  local stored = redis.call('HMGET', resv_key, 'amount', 'keys', 'run', 'agent', 'team')
  local amount, keys = stored[1], stored[2]
  if amount then
    local levels = {}
    for key in string.gmatch(keys or '', '[^\n]+') do
      levels[#levels + 1] = key
    end
    local who = {run = stored[3], agent = stored[4], team = stored[5]}
    if not who.run then  -- reserved by an older version: read it from the level keys
      who = {run = '', agent = '', team = ''}
      for _, key in ipairs(levels) do
        local name, value = owner(key)
        if name then who[name] = value end
      end
    end
    local charging = charge and amount ~= '0'
    local charged = {}
    for _, key in ipairs(levels) do
      -- A level key that already expired has nothing to release or charge.
      if amount ~= '0' and redis.call('EXISTS', key) == 1 then
        local reserved = redis.call('HINCRBY', key, 'reserved', '-' .. amount)
        if reserved < 0 then
          redis.call('HSET', key, 'reserved', 0)
        end
        if charging then
          local spent = redis.call('HINCRBY', key, 'spent', amount)
          charged[#charged + 1] = key
          local tkeys = {key, stream}
          local stem = key:sub(6)  -- the level key without "am:b:"
          for j = 1, #bps do
            tkeys[2 + j] = 'am:alert:' .. stem .. ':' .. bps[j]
          end
          local name = owner(key) or '?'
          local expire_at = redis.call('EXPIRETIME', key)
          if expire_at <= 0 then  -- level keys always carry a TTL; just in case
            expire_at = math.floor(now_ms / 1000) + 86400
          end
          thresholds(tkeys, {'threshold_crossed', name, string.format('%.0f', spent),
            expire_at, maxlen, who.run, who.agent, who.team, unpack(bps)})
        end
      end
    end
    redis.call('DEL', resv_key)
    if charging then
      redis.call('HSET', resv_key, 'swept', amount, 'charged', table.concat(charged, '\n'))
      redis.call('PEXPIRE', resv_key, tombstone_ms)
      if who.run ~= '' then
        local run_key = 'am:b:run:' .. who.run
        local stats_key = 'am:run:' .. who.run .. ':stats'
        redis.call('HINCRBY', stats_key, 'calls', 1)
        redis.call('HINCRBY', stats_key, 'cost_micro', amount)
        redis.call('HINCRBY', stats_key, 'estimate_micro', amount)
        local expire_at = redis.call('EXPIRETIME', run_key)
        if expire_at > 0 then
          redis.call('EXPIREAT', stats_key, expire_at)
        end
      end
      redis.call('XADD', stream, 'MAXLEN', '~', maxlen, '*',
        'type', 'call_settled', 'run', who.run, 'agent', who.agent, 'team', who.team,
        'cost_micro', amount, 'reservation', id, 'reservation_state', 'swept',
        'how', 'estimate:swept', 'estimate_micro', amount)
      out[#out + 1] = who.agent
      out[#out + 1] = who.team
      out[#out + 1] = amount
    end
    released = released + 1
  end
  redis.call('ZREM', index_key, id)
end
return {released, #ids, unpack(out)}
