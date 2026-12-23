-- KEYS[1] is a standalone Redis log. All derived keys live in the same DB.
-- Scores are Redis deadlines: 0 = runnable; a lease remains in the queue so a
-- crash cannot strand a partition. A group has one stable PEL reader per stream.
local root, op = KEYS[1], ARGV[1]
local function check(key, expected)
    local actual = redis.call('TYPE', key).ok
    if actual ~= 'none' and actual ~= expected then error('partition log: expected '..expected..' at '..key) end
    return actual ~= 'none'
end
local function integer(text, low, high)
    local n = tonumber(text)
    if not n or n < low or n > high or n ~= math.floor(n) then error('invalid partition log integer') end
    return n
end
local function get(field, default)
    return redis.call('HGET', root, field) or default
end
local config = redis.call('HMGET',root,'groups','version','partitions','previous','prefix')
local layout = config[1]
if op == 'init' then
    if not ARGV[2] or not string.match(ARGV[2], '^[a-z,]+$') then error('invalid groups') end
    if layout and layout ~= ARGV[2] then error('partition log group migration required') end
    if not ARGV[3] or #ARGV[3] == 0 or get('prefix',ARGV[3]) ~= ARGV[3] then error('invalid channel scope') end
    for i=2,#KEYS do
        if redis.call('XLEN',KEYS[i]) ~= 0 then error('drain legacy stream before upgrade: '..KEYS[i]) end
    end
    if not layout then
        redis.call('HSET', root, 'groups', ARGV[2], 'prefix', ARGV[3], 'version', 1, 'partitions', 32, 'entries', 0, 'bytes', 0)
    else
        -- Worker shutdown can cancel Redis before leave. Reap abandoned
        -- waiters even across idle restarts, without expiring live readers.
        -- A disconnected reader claims again after subscription confirmation.
        local stale = {}
        for group in string.gmatch(layout,'[a-z]+') do
            local idle = root..':idle:'..group
            for _,worker in ipairs(redis.call('ZRANGE',idle,0,-1)) do
                local channel = ARGV[3]..group..':'..worker
                if redis.call('PUBSUB','NUMSUB',channel)[2] == 0 then
                    stale[#stale+1] = {idle,worker}
                end
            end
        end
        for _,entry in ipairs(stale) do redis.call('ZREM',entry[1],entry[2]) end
    end
    return 1
end
if not layout then error('partition log not initialized') end
local groups = {}
for name in string.gmatch(layout,'[a-z]+') do groups[#groups+1] = name end
local version = integer(config[2], 1, 2147483647)
local width = integer(config[3], 1, 256)
local previous = tonumber(config[4])
local function queue(g, v) return root..':ready:'..g..':'..v end
local function stream(v, p) return root..':p:'..v..':'..p end
local function waiters(g) return root..':idle:'..g end
local clock = redis.call('TIME')
local now = tonumber(clock[1])*1000 + math.floor(tonumber(clock[2])/1000)
local lease = 30000
local prefix = config[5]
-- Only wake a waiting reader. A coalesced watchdog deadline covers the race
-- where the chosen subscriber dies after PUBLISH but before the claim.
local function wake(g)
    local idle = waiters(g)
    for i=1,16 do
        local target = redis.call('ZPOPMIN', idle, 1)[1]
        if not target then break end
        if redis.call('PUBLISH', prefix..g..':'..target, 'work') > 0 then break end
    end
    local guard = 'guard:'..g
    if tonumber(get(guard, '0')) <= now then
        redis.call('HSET', root, guard, now+lease)
        redis.call('PUBLISH', prefix..g, tostring(lease))
    end
end
local function validateQueues(v)
    for _,g in ipairs(groups) do
        check(queue(g,v),'zset')
        check(waiters(g),'zset')
    end
end
if op == 'resize' then
    if previous or integer(ARGV[2],1,2147483646) ~= version then error('partition version conflict or draining') end
    local target = integer(ARGV[3],1,256)
    if target == width then return version end
    validateQueues(version)
    validateQueues(version+1)
    redis.call('HSET',root,'previous',version,'old_width',width,'version',version+1,'partitions',target)
    for _,g in ipairs(groups) do wake(g) end
    return version+1
end
if op == 'append' then
    -- Optional derived state and receipt share the exact commit point with
    -- the samples. Producers submit slots, never a cached physical partition.
    if KEYS[2] ~= prefix then error('wrong partition log database') end
    if #KEYS == 4 then
        if KEYS[4] ~= '' and redis.call('GET',KEYS[4]) then return 2 end
        if (redis.call('GET',KEYS[3]) or '') ~= ARGV[2] then return 0 end
    elseif #KEYS ~= 2 then error('invalid state keys') end
    if #ARGV < 3 or (#ARGV-3)%4 ~= 0 or #ARGV > 3+256*4 then error('invalid append batch') end
    validateQueues(version)
    local entries, bytes, partitions, seen = {}, 0, {}, {}
    for j=4,#ARGV,4 do
        local slot = integer(ARGV[j],0,4095)
        local receipt, mode, data = ARGV[j+1], ARGV[j+2], ARGV[j+3]
        if #data == 0 or (mode ~= 'normal' and mode ~= 'raw') then error('invalid log record') end
        local duplicate = receipt ~= '' and (seen[receipt] or redis.call('GET',receipt))
        if not duplicate or mode == 'raw' then
            local p = math.floor(slot*width/4096)
            local key = stream(version,p)
            if not partitions[p] then
                local exists = check(key,'stream')
                if check(key..':meta','hash') ~= exists then error('incomplete partition metadata') end
                local sizes = redis.call('HMGET',key..':meta','bytes','largest')
                partitions[p] = {key=key, new=not exists, bytes=tonumber(sizes[1] or '0'), largest=tonumber(sizes[2] or '0')}
            end
            bytes = bytes+#data
            entries[#entries+1] = {partition=partitions[p], data=data, receipt=receipt, replay=duplicate and '1' or '0'}
        end
        seen[receipt] = true
    end
    if tonumber(get('entries'))+#entries > 262144 or tonumber(get('bytes'))+bytes > 536870912 then error('partition log full') end
    for _,part in pairs(partitions) do
        if part.new then
            for _,g in ipairs(groups) do redis.call('XGROUP','CREATE',part.key,g,'0','MKSTREAM') end
        end
    end
    for _,entry in ipairs(entries) do
        local part = entry.partition
        part.bytes = part.bytes+#entry.data
        part.largest = math.max(part.largest,#entry.data)
        part.tail = redis.call('XADD',part.key,'*','d',entry.data,'b',part.bytes,'r',entry.replay)
        if entry.receipt ~= '' and entry.replay == '0' then redis.call('SET',entry.receipt,'1','EX',604800) end
    end
    if #KEYS == 4 then
        redis.call('SET',KEYS[3],ARGV[3],'EX',172800)
        if KEYS[4] ~= '' then redis.call('SET',KEYS[4],'1','EX',604800) end
    end
    if #entries > 0 then
        redis.call('HINCRBY',root,'entries',#entries)
        redis.call('HINCRBY',root,'bytes',bytes)
        local members = {}
        for p,part in pairs(partitions) do
            redis.call('HSET',part.key..':meta','tail',part.tail,'bytes',part.bytes,'largest',part.largest)
            members[#members+1] = now
            members[#members+1] = p
        end
        for _,g in ipairs(groups) do
            if redis.call('ZADD',queue(g,version),'NX',unpack(members)) > 0 and (not previous or get('passed:'..g)) then wake(g) end
        end
    end
    return 1
end
local g, channel = ARGV[2], ARGV[3]
if not string.find(','..layout..',', ','..g..',',1,true) or string.find(g,',',1,true) then error('unknown group') end
local v = previous and not get('passed:'..g) and previous or version
local q = queue(g,v)
check(q,'zset')
check(waiters(g),'zset')
if op == 'leave' then return redis.call('ZREM',waiters(g),channel) end
if op == 'claim' then
    local limit, parallel = integer(ARGV[4],1,256), integer(ARGV[5],1,16)
    -- Once an epoch closes, no writer can add to it. The previous ready set
    -- includes *all* unacked leases. Groups cross this barrier independently.
    if v ~= version and redis.call('ZCARD',q) == 0 then
        redis.call('HSET',root,'passed:'..g,1)
        local done = true
        for _,name in ipairs(groups) do if not get('passed:'..name) then done = false end end
        if done then
            for p=0,tonumber(get('old_width'))-1 do
                local key = stream(v,p)
                redis.call('UNLINK',key,key..':meta')
            end
            for _,name in ipairs(groups) do redis.call('HDEL',root,'passed:'..name) end
            redis.call('HDEL',root,'previous','old_width')
        end
        v, q = version, queue(g,version)
    end
    local due = redis.call('ZRANGEBYSCORE',q,'-inf',now,'LIMIT',0,parallel+1)
    if #due == 0 then
        redis.call('ZADD',waiters(g),now,channel)
        local first = redis.call('ZRANGE',q,0,0,'WITHSCORES')
        return #first == 0 and -1 or math.max(1,tonumber(first[2])-now)
    end
    redis.call('ZREM',waiters(g),channel)
    local token = redis.call('HINCRBY',root,'generation',1)
    local result = {tostring(token),tostring(v)}
    local budget, claimed, replay = 4194304, 0, false
    for i=1,math.min(#due,parallel) do
        local p = due[i]
        local key = stream(v,p)
        local meta = key..':meta'
        if limit == 0 then break end
        local state = redis.call('HMGET',meta,'largest','lease:'..g,'size:'..g)
        local largest, pending = tonumber(state[1]), state[2]
        if largest > budget and #result > 2 then break end
        local count = math.min(limit,math.max(1,math.floor(budget/largest)))
        if pending then
            -- Replay one partition alone: a failing device cannot repeatedly
            -- roll back unrelated partitions that shared its original claim.
            if #result > 2 then break end
            count = tonumber(state[3])
            replay = true
        end
        local reply = redis.call('XREADGROUP','GROUP',g,'lane','COUNT',count,'STREAMS',key,pending and '0' or '>')
        if not reply or #reply[1][2] == 0 then error('partition ready index mismatch') end
        local rows = reply[1][2]
        local last = rows[#rows]
        redis.call('HSET',meta,'lease:'..g,token,'end:'..g,last[1],'size:'..g,#rows,'offset:'..g,last[2][4])
        redis.call('ZADD',q,now+lease,p)
        claimed = claimed + #rows
        result[#result+1] = {p,rows}
        budget = budget-largest*#rows
        limit = math.max(0,limit-#rows)
        if pending then break end
    end
    redis.call('HINCRBY',root,replay and 'replays' or 'pending',claimed)
    if #due > #result-2 then wake(g) end
    return result
end
if op ~= 'ack' and op ~= 'retry' then error('unknown operation') end
local token = ARGV[4]
local batches, seen = {}, {}
local fields = {'lease:'..g,'size:'..g,'end:'..g,'offset:'..g,'tail','released','bytes'}
for _,name in ipairs(groups) do fields[#fields+1] = 'bytes:'..name end
for i=5,#ARGV do
    local p = integer(ARGV[i],0,255)
    if seen[p] then error('duplicate partition') end
    seen[p] = true
    local key = stream(v,p)
    local meta = key..':meta'
    local state = redis.call('HMGET',meta,unpack(fields))
    if state[1] ~= token or tonumber(redis.call('ZSCORE',q,p) or '0') <= now then return 0 end
    local count, last = tonumber(state[2]),state[3]
    local batch = {p=p,key=key,meta=meta,last=last,state=state}
    if op == 'ack' then
        local pending = redis.call('XPENDING',key,g,'-',last,count)
        if #pending ~= count or pending[count][1] ~= last then error('partition PEL mismatch') end
        batch.ids = {}
        for j,row in ipairs(pending) do batch.ids[j] = row[1] end
    end
    batches[#batches+1] = batch
end
local acknowledged, trimmed, freed = 0, 0, 0
for _,batch in ipairs(batches) do
    local key, meta, p = batch.key,batch.meta,batch.p
    if op == 'retry' then
        redis.call('ZADD',q,now+250,p)
        redis.call('HSET',meta,'lease:'..g,'retry')
    else
        redis.call('XACK',key,g,unpack(batch.ids))
        acknowledged = acknowledged + #batch.ids
        local state = batch.state
        local offset = state[4]
        redis.call('HSET',meta,'ack:'..g,batch.last,'bytes:'..g,offset)
        redis.call('HDEL',meta,'lease:'..g,'end:'..g,'size:'..g,'offset:'..g)
        if state[5] == batch.last then redis.call('ZREM',q,p)
        else redis.call('ZADD',q,now,p) end
        -- Byte offsets strictly increase in stream order. Never trim past the
        -- slowest required group, including groups which have not read yet.
        local low, cut = tonumber(offset),batch.last
        local slowest
        for i,name in ipairs(groups) do
            local n = tonumber(state[7+i] or '0')
            if name ~= g and n < low then low,slowest = n,name end
        end
        local released = tonumber(state[6] or '0')
        if low > released then
            if slowest then cut = redis.call('HGET',meta,'ack:'..slowest) end
            trimmed = trimmed + redis.call('XTRIM',key,'MINID',cut) + redis.call('XDEL',key,cut)
            freed = freed + low - released
            redis.call('HSET',meta,'released',low)
            if low == tonumber(state[7]) then redis.call('HSET',meta,'largest',0) end
        end
    end
end
if acknowledged > 0 then redis.call('HINCRBY',root,'pending',-acknowledged) end
if trimmed > 0 then
    redis.call('HINCRBY',root,'entries',-trimmed)
    redis.call('HINCRBY',root,'bytes',-freed)
end
return 1
