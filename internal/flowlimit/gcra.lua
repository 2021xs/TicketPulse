-- Weighted GCRA: prospective TAT <= now + burst*interval.
local clock=redis.call('TIME')
local now=tonumber(clock[1])*1000000+tonumber(clock[2])
local weight=tonumber(ARGV[1])
local signature=ARGV[6]
local existing=redis.call('GET',KEYS[3])
if existing and existing~=signature then return {-2,0} end
local values={}
local retry=0
local maxTTL=0
for i=1,2 do
 local rate=tonumber(ARGV[i*2])
 local burst=tonumber(ARGV[i*2+1])
 if weight>burst then return {-1,0} end
 local interval=1000000/rate
 local state=redis.call('GET',KEYS[i])
 local tat=now
 if state then tat=tonumber(state);if not tat then return {-3,0} end end
 values[i]=math.max(now,tat)+weight*interval
 retry=math.max(retry,values[i]-(now+burst*interval))
 maxTTL=math.max(maxTTL,math.ceil(burst/rate*1000)+1000)
end
if retry>0 then return {0,math.ceil(retry)} end
redis.call('MSET',KEYS[1],string.format('%.0f',values[1]),KEYS[2],string.format('%.0f',values[2]),KEYS[3],signature)
for i=1,2 do
 redis.call('PEXPIRE',KEYS[i],math.ceil(math.max(0,values[i]-now)/1000)+1000)
end
redis.call('PEXPIRE',KEYS[3],maxTTL)
return {1,0}
