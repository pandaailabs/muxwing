local t = redis.call('TIME')
local now = t[1]*1000 + math.floor(t[2]/1000)
if redis.call('EXISTS',KEYS[1]) == 0 then
    redis.call('HSET',KEYS[1],'phase','closed','epoch',ARGV[1],'failures',0)
end
local phase = redis.call('HGET',KEYS[1],'phase')
local epoch = redis.call('HGET',KEYS[1],'epoch')
if phase == 'open' then
    if tonumber(redis.call('HGET',KEYS[1],'until')) > now then return {0,epoch,0} end
    phase = 'half'
    epoch = ARGV[1]
    redis.call('HSET',KEYS[1],'phase',phase,'epoch',epoch,'successes',0,'required',ARGV[2])
    redis.call('DEL',KEYS[2])
end
local state_ttl = redis.call('PTTL',KEYS[1])
redis.call('PEXPIRE',KEYS[1],math.max(state_ttl,tonumber(ARGV[4])))
if phase == 'half' then
    redis.call('ZREMRANGEBYSCORE',KEYS[2],'-inf',now)
    local successes = tonumber(redis.call('HGET',KEYS[1],'successes') or '0')
    local required = tonumber(redis.call('HGET',KEYS[1],'required'))
    if redis.call('ZCARD',KEYS[2]) + successes >= required then return {0,epoch,0} end
    redis.call('ZADD',KEYS[2],now+tonumber(ARGV[3]),ARGV[1])
    local probes_ttl = redis.call('PTTL',KEYS[2])
    redis.call('PEXPIRE',KEYS[2],math.max(probes_ttl,tonumber(ARGV[4])))
    return {1,epoch,1}
end
return {1,epoch,0}
