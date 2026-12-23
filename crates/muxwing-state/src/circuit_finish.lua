if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
local phase = redis.call('HGET',KEYS[1],'phase')
local result = ARGV[4]
if phase == 'half' then
    if ARGV[3] ~= '1' or redis.call('ZREM',KEYS[2],ARGV[2]) == 0 then return 0 end
elseif phase ~= 'closed' then return 0 end
if result == 'ignored' then return 0 end
local open = false
if result == 'failure' then
    open = phase == 'half' or redis.call('HINCRBY',KEYS[1],'failures',1) >= tonumber(ARGV[5])
elseif phase == 'closed' then
    redis.call('HSET',KEYS[1],'failures',0)
else
    local successes = redis.call('HINCRBY',KEYS[1],'successes',1)
    if successes >= tonumber(redis.call('HGET',KEYS[1],'required')) then
        redis.call('HSET',KEYS[1],'phase','closed','epoch',ARGV[7],'failures',0)
        redis.call('DEL',KEYS[2])
        redis.call('PEXPIRE',KEYS[1],ARGV[8])
        return 2
    end
end
if open then
    local t = redis.call('TIME')
    local now = t[1]*1000 + math.floor(t[2]/1000)
    redis.call('HSET',KEYS[1],'phase','open','epoch',ARGV[7],'until',now+tonumber(ARGV[6]))
    redis.call('DEL',KEYS[2])
    redis.call('PEXPIRE',KEYS[1],ARGV[8])
    return 1
end
return 0
