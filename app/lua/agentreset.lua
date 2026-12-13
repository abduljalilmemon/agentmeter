-- agentreset.lua: an admin reset of an agent's breaker (POST /admin/agents/{agent}/reset).
-- Closes it and forgets the stopped runs counted towards it. Each run's own breaker is
-- left as it is.
--
-- KEYS[1]  agent breaker  am:agbrk:{agent}
-- KEYS[2]  agent trips    am:agtrips:{agent}
-- KEYS[3]  audit stream   am:audit
-- ARGV[1]  audit stream MAXLEN (approximate; 0: never trimmed)
-- ARGV[2]  agent
-- ARGV[3..] audit field, value pairs for the event (via, operator, token, client)
--
-- Writes an admin_action event (action agent_reset) with the state before, in the same
-- atomic step. Returns {breaker fields (flat), stopped runs counted}.

local breaker = redis.call('HGETALL', KEYS[1])
local was = #breaker > 0 and 'open' or 'closed'
local runs = redis.call('ZCARD', KEYS[2])
redis.call('DEL', KEYS[1], KEYS[2])
local event = {'type', 'admin_action', 'action', 'agent_reset', 'agent', ARGV[2],
  'breaker_was', was, 'runs_was', tostring(runs)}
for i = 3, #ARGV do event[#event + 1] = ARGV[i] end
if ARGV[1] == '0' then
  redis.call('XADD', KEYS[3], '*', unpack(event))
else
  redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[1], '*', unpack(event))
end
return {breaker, runs}
