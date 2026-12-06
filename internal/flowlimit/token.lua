-- Compute both quotas before one MSET. Lua errors do not roll back prior writes.
local clock=redis.call('TIME')
local now=tonumber(clock[1])*1000000+tonumber(clock[2])
local weight=tonumber(ARGV[1])
local signature=ARGV[6]
local existing=redis.call('GET',KEYS[3])
if existing and existing~=signature then return {-2,0} end
local tokens={}
local timestamps={}
local retry=0
local maxTTL=0
for i=1,2 do
 local rate=tonumber(ARGV[i*2])
 local burst=tonumber(ARGV[i*2+1])
 if weight>burst then return {-1,0} end
 local state=redis.call('GET',KEYS[i])
 local t,at=burst,now
 if state then
  local x,y=string.match(state,'^([^|]+)|([^|]+)$')
  t,at=tonumber(x),tonumber(y)
  if not t or not at or t<0 or t>burst then return {-3,0} end
 end
 t=math.min(burst,t+math.max(0,now-at)*rate/1000000)
 tokens[i]=t
 timestamps[i]=math.max(now,at)
 retry=math.max(retry,(weight-t)*1000000/rate)
 maxTTL=math.max(maxTTL,math.ceil(burst/rate*1000)+1000)
end
if retry>0 then return {0,math.ceil(retry)} end
redis.call('MSET',KEYS[1],string.format('%.9f|%.0f',tokens[1]-weight,timestamps[1]),KEYS[2],string.format('%.9f|%.0f',tokens[2]-weight,timestamps[2]),KEYS[3],signature)
for i=1,2 do
 local rate=tonumber(ARGV[i*2])
 local burst=tonumber(ARGV[i*2+1])
 redis.call('PEXPIRE',KEYS[i],math.ceil(burst/rate*1000)+1000)
end
redis.call('PEXPIRE',KEYS[3],maxTTL)
return {1,0}
