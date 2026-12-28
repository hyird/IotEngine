-- 仅实现 edge.proto 使用的 wire type。所有长度都以实际收到的二进制消息为界。
local definitions = require("edge_fields")
local ms = require("milliseconds")
-- 按使用的消息展开字段表。弱缓存可回收长时间不用的配置和调试描述。
local schema = setmetatable({}, {
    __mode = "v",
    __index = function(self, name)
        local fields = {}
        for num, key, k, mode, size, count in
            definitions[name]:gmatch("(%d+):([%w_]+):(%w+):(%w*):(%d+):(%d+);")
        do
            fields[tonumber(num)] = { key, k, mode, tonumber(size), tonumber(count) }
        end
        self[name] = fields
        return fields
    end,
})
local M = {}
local char, pack, unpack = string.char, string.pack, string.unpack

function M.unhex(s)
    assert(#s % 2 == 0 and not s:find("[^%x]"), "invalid hex")
    return (s:gsub("..", function(pair)
        return char(tonumber(pair, 16))
    end))
end

function M.sha(s)
    return M.unhex(crypto.sha256(s))
end

function M.id()
    local s = crypto.trng(16)
    assert(s and #s == 16, "TRNG unavailable")
    return s:sub(1, 6) .. char(s:byte(7) & 15 | 64) .. s:sub(8, 8) .. char(s:byte(9) & 63 | 128) .. s:sub(10)
end

local function var(n)
    local out = ""
    repeat
        local b = n & 127
        n = n >> 7
        out = out .. char(n == 0 and b or b | 128)
    until n == 0
    return out
end

local function integer(s, pos, last, k, opaque)
    local n, first = 0, pos
    for shift = 0, 63, 7 do
        assert(pos <= last, "short varint")
        local b = s:byte(pos)
        assert(shift < 63 or b < 2, "varint overflow")
        pos = pos + 1
        n = n | ((b & 127) << shift)
        if b < 128 then
            if opaque then
                -- 会话代次和平台探测 nonce 只需逐字节核对、回显。完整保留 uint64。
                assert(pos - first == 1 or b ~= 0, "noncanonical varint")
                return s:sub(first, pos - 1), pos
            end
            if k == "l" then
                return ms.decode(s, first, pos - 1), pos
            end
            if math.maxinteger == 2147483647 and k ~= "i" then
                assert(shift < 28 or shift == 28 and b < 8, "integer exceeds Lua range")
            end
            return n, pos
        end
    end
    error("varint overflow")
end

local function tag(k)
    if k == "d" then
        return 1
    end
    if k == "s" or k == "b" or definitions[k] then
        return 2
    end
    return 0
end

local function encode(name, object)
    local parts = {}
    for num, f in pairs(schema[name]) do
        local key, k, mode = f[1], f[2], f[3]
        local value = object[key]
        if value ~= nil and (mode ~= "" or (value ~= false and value ~= "" and value ~= 0)) then
            local t = tag(k)
            local items = mode == "r" and value or { value }
            assert(f[5] == 0 or #items <= f[5], key)
            for _, v in ipairs(items) do
                local bytes
                if t == 2 then
                    if definitions[k] then
                        bytes = encode(k, v)
                    else
                        bytes = v
                    end
                    assert(f[4] == 0 or #bytes <= f[4], key)
                    bytes = var(#bytes) .. bytes
                elseif t == 1 then
                    bytes = pack("<d", v)
                elseif type(v) == "table" then
                    bytes = v:varint()
                elseif k == "u" and type(v) == "string" then
                    bytes = v
                else
                    if k == "t" then
                        v = v and 1 or 0
                    end
                    if k == "z" then
                        v = (v << 1) ~ (v < 0 and -1 or 0)
                    end
                    if k == "i" and v < 0 and math.maxinteger == 2147483647 then
                        local low = var(v)
                        bytes = low:sub(1, 4) .. char(low:byte(5) | 240) .. "\xff\xff\xff\xff\x01"
                    else
                        bytes = var(v)
                    end
                end
                -- proto3 允许重复数值用非打包格式发送。
                parts[#parts + 1] = var(num << 3 | t) .. bytes
            end
        end
    end
    return table.concat(parts)
end

local function decode(name, s, start, last, strict)
    local obj, pos = {}, start
    local fields = schema[name]
    while pos <= last do
        local before = pos
        local key, len, v
        key, pos = integer(s, pos, last)
        local n, t = key >> 3, key & 7
        local f = fields[n]
        assert(n > 0 and n <= 0x1fffffff and (f or not strict), "unknown config field")
        local k = f and f[2]
        assert(not f or tag(k) == t, "bad field type")
        if t == 0 then
            local opaque = k == "u" and (f[1] == "session_epoch" or name == "Ping" or name == "Pong")
            -- nextRevisionQuery 使用数据库毫秒时间，32 位 Lua 不能直接解成整数。
            local revision = k == "u" and f[1] == "revision"
            v, pos = integer(s, pos, last, revision and "l" or k, opaque)
            if k == "t" then
                assert(v == 0 or v == 1, "invalid boolean")
                v = v == 1
            elseif k == "z" then
                v = (v >> 1) ~ -(v & 1)
            elseif k == "n" then
                assert(v >= 0 and (v >> 32) == 0, "uint32 overflow")
            elseif k == "i" then
                assert(v >= -2147483648 and v <= 2147483647, "int32 overflow")
            end
        elseif t == 2 then
            len, pos = integer(s, pos, last)
            assert(len >= 0 and len <= last - pos + 1, "invalid length")
            if f then
                assert(f[4] == 0 or len <= f[4], f[1])
                if definitions[k] then
                    v = decode(k, s, pos, pos + len - 1, strict or k == "ConfigItem")
                else
                    v = s:sub(pos, pos + len - 1)
                end
            end
            pos = pos + len
        elseif t == 1 or t == 5 then
            local size = t == 1 and 8 or 4
            assert(pos + size - 1 <= last, "short fixed value")
            if f then
                v = unpack("<d", s, pos)
            end
            pos = pos + size
        else
            error("invalid wire type")
        end
        if f then
            local field = f[1]
            if f[3] == "r" then
                local list = obj[field] or {}
                assert(#list < (f[5] > 0 and f[5] or 128), "repeated field limit")
                list[#list + 1], obj[field] = v, list
            else
                assert(obj[field] == nil, "duplicate field")
                if f[3] == "o" then
                    assert(not obj.case, "multiple oneof fields")
                    obj.case = field
                end
                obj[field] = v
            end
            if name == "ConfigItem" and field == "sha256" then
                -- 平台按确定性顺序序列化。直接剔除摘要字段，保留所有嵌套消息的原字节。
                obj.digest = M.sha(s:sub(start, before - 1) .. s:sub(pos, last))
            end
        end
    end
    if name == "ConfigItem" then
        obj.wire = s:sub(start, last)
    end
    return obj
end

function M.decode(name, s)
    assert(#s <= 16384, "oversized message")
    return decode(name, s, 1, #s, name == "ConfigItem")
end

M.encode = encode
return M
