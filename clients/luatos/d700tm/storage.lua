-- 一个平台、一个 IMEI 对应一个目录前缀。所有文件先关闭并读回，再原子改名。
local wire = require("wire")
local M = {}
M.__index = M

local function read(path)
    local f = io.open(path, "rb")
    if not f then
        return
    end
    local data = f:read("*a")
    f:close()
    assert(data and #data >= 32 and wire.sha(data:sub(33)) == data:sub(1, 32), "bad file " .. path)
    return data:sub(33)
end

function M:save(key, bytes)
    local path = self.prefix .. key
    local tmp = self.prefix .. "tmp"
    local file = assert(io.open(tmp, "wb"))
    local ok = file:write(wire.sha(bytes) .. bytes)
    local closed = file:close()
    assert(ok and closed and read(tmp) == bytes, "storage write failed")
    -- 某些文件系统不支持 rename 覆盖。切换窗口断电时优先使用已完成的主文件。
    local old = path .. ".prev"
    if read(path) then
        if read(old) then
            assert(os.remove(old))
        end
        assert(os.rename(path, old))
    end
    assert(os.rename(tmp, path))
    os.remove(old)
end

function M:load(key)
    local path = self.prefix .. key
    return read(path) or read(path .. ".prev")
end

function M.open(root, platform)
    local prefix = root
        .. "en_"
        .. (platform:sub(1, 8):gsub(".", function(c)
            return ("%02x"):format(c:byte())
        end))
        .. "_"
    local self =
        setmetatable({ prefix = prefix, records = {}, commands = {}, size = 0, count = 0, serial = 0 }, M)
    -- 不信任单独保存的头尾指针，断电后按文件内序号重建。
    for i = 1, 64 do
        local key = "r" .. i
        local data = self:load(key)
        if data then
            local order, id = string.unpack(">I8c16", data)
            self.records[i] = { order = order, id = id, key = key, bytes = #data }
            self.serial = math.max(self.serial, order)
            self.size, self.count = self.size + #data, self.count + 1
        end
    end
    for i = 1, 16 do
        local data = self:load("c" .. i)
        if data then
            local result = wire.decode("CommandResult", data:sub(2))
            self.commands[i] = { id = result.command_id, result = result, ack = data:byte(1) == 1 }
        end
    end
    return self
end

function M:push(record)
    local data = string.pack(">I8c16", self.serial + 1, record.record_id)
        .. wire.encode("TelemetryRecord", record)
    if #data > 14024 or self.size + #data > 131072 then
        return false
    end
    for i = 1, 64 do
        if not self.records[i] then
            local key = "r" .. i
            self:save(key, data)
            self.serial = self.serial + 1
            self.records[i] = { order = self.serial, id = record.record_id, key = key, bytes = #data }
            self.size, self.count = self.size + #data, self.count + 1
            return true
        end
    end
    return false
end

function M:head()
    local oldest
    for _, r in pairs(self.records) do
        if not oldest or r.order < oldest.order then
            oldest = r
        end
    end
    if oldest then
        return wire.decode("TelemetryRecord", self:load(oldest.key):sub(25))
    end
end

function M:ack(id)
    for i, r in pairs(self.records) do
        if r.id == id then
            assert(os.remove(self.prefix .. r.key))
            self.records[i] = nil
            self.size, self.count = self.size - r.bytes, self.count - 1
            return
        end
    end
end

function M:command(id)
    local free, oldest
    for i = 1, 16 do
        local c = self.commands[i]
        if not c then
            free = free or i
        elseif c.id == id then
            return i, c
        elseif
            c.ack and (not oldest or c.result.completed_at_ms < self.commands[oldest].result.completed_at_ms)
        then
            oldest = i
        end
    end
    return free or oldest
end

function M:record(slot, result, ack)
    self:save("c" .. slot, (ack and "\1" or "\0") .. wire.encode("CommandResult", result))
    self.commands[slot] = { id = result.command_id, result = result, ack = ack }
end

return M
