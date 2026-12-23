-- One standalone Redis database, one ingest group. A partition stays in the
-- ready index while leased: its score then becomes the takeover deadline.
local root, op = KEYS[1], ARGV[1]
local group, idle = 'ingest', root..':idle'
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
local config = redis.call('HMGET',root,'version','partitions','previous','prefix')
local prefix = config[4]
if op == 'init' then
    if #KEYS ~= 1 or ARGV[2] ~= group then error('invalid ingest log') end
    if not ARGV[3] or #ARGV[3] == 0 or (prefix and prefix ~= ARGV[3]) then error('invalid channel scope') end
    if not config[1] then
        redis.call('HSET',root,'prefix',ARGV[3],'version',1,'partitions',32,'entries',0,'bytes',0,'pending',0,'replays',0)
    else
        -- Shutdown may cancel Redis before leave. Reconnecting subscribers
        -- claim again on confirmation, so only disconnected waiters go away.
        for _,worker in ipairs(redis.call('ZRANGE',idle,0,-1)) do
            if redis.call('PUBSUB','NUMSUB',prefix..group..':'..worker)[2] == 0 then
                redis.call('ZREM',idle,worker)
            end
        end
        redis.call('HDEL',root,'guard')
    end
    return 1
end
if not config[1] then error('partition log not initialized') end
local version = integer(config[1],1,2147483647)
local width = integer(config[2],1,256)
local previous = tonumber(config[3])
local function queue(v) return root..':ready:'..v end
local function stream(v,p) return root..':p:'..v..':'..p end
local clock = redis.call('TIME')
local now = tonumber(clock[1])*1000 + tonumber(clock[2])/1000
local lease, affinity, retry = 30000, 25, 250
local guard = prefix..group
local function schedule(delay)
    local deadline = math.floor(now)+delay
    local current = tonumber(redis.call('HGET',root,'guard') or '0')
    if current <= now or current > deadline then
        redis.call('HSET',root,'guard',deadline)
        redis.call('PUBLISH',guard,tostring(delay))
    end
end
-- Prefer sleeping owners. One additional waiter can take unassigned work and
-- wake another on overflow. A single watchdog covers a lost targeted wakeup.
local function wake(owners, count)
    if owners then
        for owner in pairs(owners) do
            if redis.call('ZREM',idle,owner) == 1 and redis.call('PUBLISH',guard..':'..owner,'work') > 0 then
                count = count-1
            end
        end
    end
    if count > 0 then
        for i=1,16 do
            local target = redis.call('ZPOPMIN',idle,1)[1]
            if not target or redis.call('PUBLISH',guard..':'..target,'work') > 0 then break end
        end
    end
    schedule(lease)
end
if op == 'resize' then
    if previous or integer(ARGV[2],1,2147483646) ~= version then error('partition version conflict or draining') end
    local target = integer(ARGV[3],1,256)
    if target == width then return version end
    check(queue(version),'zset')
    check(queue(version+1),'zset')
    check(idle,'zset')
    redis.call('HSET',root,'previous',version,'old_width',width,'version',version+1,'partitions',target)
    wake(nil,1)
    return version+1
end
if op == 'append' then
    -- Validate the whole batch before writing any stream or receipt. Producers
    -- submit slots, not physical partitions cached across a resize.
    if #KEYS ~= 2 or KEYS[2] ~= prefix then error('wrong partition log database') end
    if #ARGV < 5 or (#ARGV-1)%4 ~= 0 or #ARGV > 1+256*4 then error('invalid append batch') end
    local q = queue(version)
    check(q,'zset')
    check(idle,'zset')
    local entries, bytes, partitions, seen = {}, 0, {}, {}
    for j=2,#ARGV,4 do
        local slot = integer(ARGV[j],0,4095)
        local id, mode, data = ARGV[j+1], ARGV[j+2], ARGV[j+3]
        if #data == 0 or (mode ~= 'normal' and mode ~= 'raw') then error('invalid log record') end
        local receipt = id ~= '' and root..':receipt:'..id
        local duplicate = receipt and (seen[id] or redis.call('GET',receipt))
        if not duplicate or mode == 'raw' then
            local p = math.floor(slot*width/4096)
            if not partitions[p] then
                local key = stream(version,p)
                local exists = check(key,'stream')
                local meta = redis.call('HMGET',key..':meta','largest','owner')
                if exists ~= (meta[1] ~= false) then error('incomplete partition metadata') end
                partitions[p] = {key=key,new=not exists,largest=tonumber(meta[1] or '0'),owner=meta[2]}
            end
            local part = partitions[p]
            part.largest = math.max(part.largest,#data)
            bytes = bytes+#data
            entries[#entries+1] = {partition=part,data=data,receipt=receipt,replay=duplicate and '1' or '0'}
        end
        if receipt then seen[id] = true end
    end
    if #entries == 0 then return 1 end
    local used = redis.call('HMGET',root,'entries','bytes')
    if tonumber(used[1])+#entries > 262144 or tonumber(used[2])+bytes > 536870912 then error('partition log full') end
    for _,part in pairs(partitions) do
        if part.new then redis.call('XGROUP','CREATE',part.key,group,'0','MKSTREAM') end
    end
    for _,entry in ipairs(entries) do
        local part = entry.partition
        part.tail = redis.call('XADD',part.key,'*','d',entry.data,'r',entry.replay)
        if entry.receipt and entry.replay == '0' then redis.call('SET',entry.receipt,'1','EX',604800) end
    end
    redis.call('HINCRBY',root,'entries',#entries)
    redis.call('HINCRBY',root,'bytes',bytes)
    local members, owners = {}, {}
    for p,part in pairs(partitions) do
        redis.call('HSET',part.key..':meta','tail',part.tail,'largest',part.largest)
        members[#members+1] = now
        members[#members+1] = p
        if part.owner then owners[part.owner] = true end
    end
    local added = redis.call('ZADD',q,'NX',unpack(members))
    if added > 0 and not previous then wake(owners,added) end
    return 1
end
local worker = ARGV[3]
if ARGV[2] ~= group or not worker or #worker == 0 then error('invalid ingest reader') end
if op == 'leave' then return redis.call('ZREM',idle,worker) end
local v = previous or version
local q = queue(v)
if op == 'claim' then
    local limit, parallel = integer(ARGV[4],1,256), integer(ARGV[5],1,16)
    if #KEYS ~= 1 and #KEYS ~= 4 then error('invalid revision keys') end
    -- An empty closed queue also proves that no lease on the old layout lives.
    if previous and redis.call('ZCARD',q) == 0 then
        for p=0,tonumber(redis.call('HGET',root,'old_width'))-1 do
            local key = stream(v,p)
            redis.call('UNLINK',key,key..':meta')
        end
        redis.call('HDEL',root,'previous','old_width')
        v, q = version, queue(version)
    end
    -- There is at most one member per partition (256 total). A short prefix
    -- of other readers' young partitions can hide the entire local window.
    local due = redis.call('ZRANGE',q,0,-1,'WITHSCORES')
    local budget, claimed, replay = 4194304, 0, false
    local result, token, deadline, overflow
    -- Only look ahead when about to steal. Keep working locally if the
    -- foreign work arrived during our last turn. Once it survives that
    -- turn it wins in FIFO order, even against a continuously hot owner.
    -- Never look past a due PEL or wait for a local partition to appear.
    local turn
    local function localTurn(first)
        for j=first,#due,2 do
            if tonumber(due[j+1]) > now then break end
            local state = redis.call('HMGET',stream(v,due[j])..':meta','lease','owner','turn')
            if state[1] then break end
            if state[2] == worker then return tonumber(state[3]) or now end
        end
        return now
    end
    for i=1,#due,2 do
        local p, score = due[i], tonumber(due[i+1])
        if score > now then
            deadline = math.min(deadline or score,score)
            break
        end
        if limit == 0 or replay or (result and #result == 3+parallel) then
            overflow = true
            break
        end
        local key = stream(v,p)
        local meta = key..':meta'
        local state = redis.call('HMGET',meta,'largest','lease','owner','turn')
        local largest, pending, owner = tonumber(state[1]), state[2], state[3]
        local foreign = not pending and owner and owner ~= worker
        if not pending and owner == worker then
            turn = turn or tonumber(state[4])
        elseif foreign and score+affinity <= now then
            turn = turn or localTurn(i+2)
        end
        if foreign and score+affinity > now then
            deadline = math.min(deadline or (score+affinity),score+affinity)
        elseif foreign and score > turn and redis.call('PUBSUB','NUMSUB',guard..':'..owner)[2] > 0 then
            overflow = true
        else
            -- A retry owns its original PEL alone, even if this reader has a
            -- smaller window. A poison partition cannot pin healthy siblings.
            if result and (pending or largest > budget) then
                overflow = true
                break
            end
            if not result then
                redis.call('ZREM',idle,worker)
                token = tostring(redis.call('HINCRBY',root,'generation',1))
                local revisions = #KEYS == 4 and redis.call('MGET',KEYS[2],KEYS[3],KEYS[4]) or {}
                result = {token,tostring(v),{revisions[1] or '',revisions[2] or '',revisions[3] or ''}}
            end
            local count = pending and 256 or math.min(limit,math.max(1,math.floor(budget/largest)))
            local reply = redis.call('XREADGROUP','GROUP',group,'lane','COUNT',count,'STREAMS',key,pending and '0' or '>')
            if not reply or #reply[1][2] == 0 then error('partition ready index mismatch') end
            local rows, ids, bytes = reply[1][2], {}, 0
            for j,row in ipairs(rows) do
                ids[j] = row[1]
                row[2], row[3] = row[2][2], row[2][4]
                bytes = bytes+#row[2]
            end
            -- Retain exactly the IDs delivered by XREADGROUP. ACK needs neither
            -- another scan of the PEL nor a round trip carrying the IDs back.
            redis.call('HSET',meta,'lease',token..':'..worker,'turn',math.ceil(now),'batch',cmsgpack.pack({ids,bytes}))
            redis.call('ZADD',q,now+lease,p)
            replay = pending ~= false
            result[#result+1] = {p,(replay or owner ~= worker) and 1 or 0,rows}
            claimed = claimed+#rows
            budget = budget-bytes
            limit = math.max(0,limit-#rows)
        end
    end
    if not result then
        -- A watchdog or a lease timeout is not a new place in the wake queue.
        redis.call('ZADD',idle,'NX',now,worker)
        return deadline and math.max(1,math.ceil(deadline-now)) or -1
    end
    redis.call('HINCRBY',root,replay and 'replays' or 'pending',claimed)
    if overflow then wake(nil,1) end
    return result
end
if op ~= 'ack' and op ~= 'retry' then error('unknown operation') end
local notify = op == 'ack' and #KEYS == 2
local first = notify and 6 or 5
if (#KEYS ~= 1 and not notify) or #ARGV < first or #ARGV >= first+16 then error('invalid partition batch') end
local leaseId = ARGV[4]..':'..worker
local batches, seen = {}, {}
-- Fence the whole commit before releasing any partition, including when a
-- failed multi-partition claim has since been taken over by several workers.
for i=first,#ARGV do
    local p = integer(ARGV[i],0,255)
    if seen[p] then error('duplicate partition') end
    seen[p] = true
    local key = stream(v,p)
    local meta = key..':meta'
    local state = redis.call('HMGET',meta,'lease','batch','tail')
    if state[1] ~= leaseId or tonumber(redis.call('ZSCORE',q,p) or '0') <= now then return 0 end
    local batch = {p=p,key=key,meta=meta}
    if op == 'ack' then
        local payload = cmsgpack.unpack(state[2])
        batch.ids, batch.bytes, batch.tail = payload[1], payload[2], state[3]
    end
    batches[#batches+1] = batch
end
local acknowledged, freed = 0, 0
for _,batch in ipairs(batches) do
    if op == 'retry' then
        redis.call('ZADD',q,now+retry,batch.p)
        redis.call('HSET',batch.meta,'lease','retry')
    else
        redis.call('XACK',batch.key,group,unpack(batch.ids))
        redis.call('XDEL',batch.key,unpack(batch.ids))
        acknowledged = acknowledged+#batch.ids
        freed = freed+batch.bytes
        redis.call('HDEL',batch.meta,'lease','batch')
        redis.call('HSET',batch.meta,'owner',worker)
        if batch.tail == batch.ids[#batch.ids] then
            redis.call('ZREM',q,batch.p)
            redis.call('HSET',batch.meta,'largest',0)
        else
            redis.call('ZADD',q,now,batch.p)
        end
    end
end
if op == 'retry' then
    -- The returning reader can die after RETRY. Bring peer timers forward
    -- instead of leaving the failed batch asleep until the original lease.
    schedule(retry)
else
    redis.call('HINCRBY',root,'pending',-acknowledged)
    redis.call('HINCRBY',root,'entries',-acknowledged)
    redis.call('HINCRBY',root,'bytes',-freed)
    if notify and ARGV[5] ~= '' then
        -- Readers subscribe to both the shared channel and their process
        -- marker. A local delivery failure leaves origin empty on purpose.
        local origin = string.match(ARGV[5],'^([^:]+):')
        local publish
        if origin then
            local n = redis.call('PUBSUB','NUMSUB',KEYS[2],KEYS[2]..':'..origin)
            publish = n[2] > n[4]
        else
            publish = redis.call('PUBSUB','NUMSUB',KEYS[2])[2] > 0
        end
        if publish then redis.call('PUBLISH',KEYS[2],ARGV[5]) end
    end
end
return 1
