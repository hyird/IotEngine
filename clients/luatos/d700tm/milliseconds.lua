-- LuatOS 32 位内核同时使用 int32 和 float32。用两个整数保存毫秒，
-- 仅把短时间差转成 Lua 整数，避免 epoch、UTC 截止时间或长运行时钟失真。
local M = {}
M.__index = M
local base = 1000000

function M.new(high, low)
    return setmetatable({ high + low // base, low % base }, M)
end

function M.unix(seconds)
    return M.new(seconds // 1000, seconds % 1000 * 1000)
end

function M:seconds()
    return self[1] * 1000 + self[2] // 1000
end

function M.__eq(a, b)
    return a[1] == b[1] and a[2] == b[2]
end

function M:__tostring()
    return self[1] == 0 and tostring(self[2]) or ("%d%06d"):format(self[1], self[2])
end

function M.__add(a, delta)
    return M.new(a[1], a[2] + delta)
end

function M.__sub(a, b)
    local h = a[1] - b[1]
    if h > 2000 then
        return 2000000000
    end
    if h < -2000 then
        return -2000000000
    end
    return h * base + a[2] - b[2]
end

local function parts(t)
    if type(t) == "number" then
        return t // base, t % base
    end
    return t[1], t[2]
end

function M.__lt(a, b)
    local ah, al = parts(a)
    local bh, bl = parts(b)
    return ah < bh or ah == bh and al < bl
end

function M.__le(a, b)
    return not M.__lt(b, a)
end

function M:varint()
    local high, low, out = self[1], self[2], ""
    repeat
        low = low + (high % 128) * base
        local b = low % 128
        high, low = high // 128, low // 128
        out = out .. string.char((high == 0 and low == 0) and b or b + 128)
    until high == 0 and low == 0
    return out
end

function M.decode(s, first, last)
    local high, low = 0, 0
    for i = last, first, -1 do
        low = low * 128 + (s:byte(i) & 127)
        high, low = high * 128 + low // base, low % base
        assert(high <= 10000000, "timestamp overflow")
    end
    return M.new(high, low)
end

return M
