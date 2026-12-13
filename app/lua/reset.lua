-- reset.lua: an admin reset of a run's loop breaker (POST /admin/runs/{id}/reset).
-- Closes the breaker and forgets the step count, fingerprints and tool-call history.
-- The run's money (spent, reserved, limit) is never touched.
--
-- KEYS[1]  breaker               am:brk:{run}
-- KEYS[2]  step count            am:steps:{run}
-- KEYS[3]  request fingerprints  am:fp:{run}
-- KEYS[4]  tool-call history     am:tch:{run}
-- KEYS[5]  legacy streak         am:tc:{run}
-- KEYS[6]  report history        am:run:{run}:breaker
-- KEYS[7]  audit stream          am:audit
-- ARGV[1]  history entry (JSON), ARGV[2] history length, ARGV[3] its expiry (unix s)
-- ARGV[4]  audit stream MAXLEN (approximate; 0: never trimmed)
-- ARGV[5]  run id
-- ARGV[6..] audit field, value pairs for the event (via, operator, token, client)
--
-- Writes an admin_action event (action run_reset) with what the run looked like before,
-- in the same atomic step as the reset. Returns {breaker fields (flat), steps}.

local breaker = redis.call('HGETALL', KEYS[1])
local reason = redis.call('HGET', KEYS[1], 'reason') or ''
local steps = redis.call('GET', KEYS[2]) or '0'
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5])
redis.call('RPUSH', KEYS[6], ARGV[1])
redis.call('LTRIM', KEYS[6], -tonumber(ARGV[2]), -1)
redis.call('EXPIREAT', KEYS[6], ARGV[3])
local event = {'type', 'admin_action', 'action', 'run_reset', 'run', ARGV[5],
  'breaker_was', reason, 'steps_was', steps}
for i = 6, #ARGV do event[#event + 1] = ARGV[i] end
if ARGV[4] == '0' then
  redis.call('XADD', KEYS[7], '*', unpack(event))
else
  redis.call('XADD', KEYS[7], 'MAXLEN', '~', ARGV[4], '*', unpack(event))
end
return {breaker, steps}
