local wire = require("wire")
local M = {}
local pack, unpack, char = string.pack, string.unpack, string.char
local functions = { COIL = 1, DISCRETE_INPUT = 2, HOLDING_REGISTER = 3, INPUT_REGISTER = 4 }
local formats = {
    INT16 = "i2",
    UINT16 = "I2",
    INT32 = "i4",
    UINT32 = "I4",
    INT64 = "i8",
    UINT64 = "I8",
    FLOAT32 = "f",
    FLOAT64 = "d",
    FLOAT = "f",
    DOUBLE = "d",
    WORD = "I2",
    DWORD = "I4",
}

local function crc(s)
    local c = 65535
    for i = 1, #s do
        c = c ~ s:byte(i)
        for _ = 1, 8 do
            c = c >> 1 ~ (c & 1 == 1 and 0xa001 or 0)
        end
    end
    return c
end

local function rtu(s)
    return s .. pack("<I2", crc(s))
end

local function read(d, fn, address, quantity)
    return {
        tx = rtu(pack(">BBI2I2", d.modbus_slave_id, fn, address, quantity)),
        bytes = fn < 3 and (quantity + 7) // 8 or quantity * 2,
    }
end

function M.plan(d)
    d.polls = {}
    if d.protocol == 1 then
        assert(#d.device_code == 10 and d.device_code:match("^%d+$"), "station address")
        d.station = wire.unhex(d.device_code)
        assert((d.sl651_response_mode or 1) <= 4, "SL651 mode")
        return d.station
    end
    if d.protocol == 6 then
        local c = d.industrial
        assert(#d.device_code == 12 and d.device_code:match("^%d+$"), "meter address")
        assert(c and (c.dlt645_version == 1997 or c.dlt645_version == 2007), "meter version")
        assert((c.dlt645_wakeup_bytes or 0) <= 4, "meter wakeup")
        d.station = wire.unhex(d.device_code):reverse()
        local seen = {}
        for _, p in ipairs(d.points) do
            assert(#p.identifier == (c.dlt645_version == 1997 and 4 or 8), "meter DI")
            assert(p.length and p.length <= 200, "meter length")
            assert(
                p.data_type == "HEX"
                    or (
                        (p.data_type == "BCD" or p.data_type == "BCD_SIGNED")
                        and p.length <= 8
                        and (p.digits or 0) <= 8
                    ),
                "meter encoding"
            )
            local di = wire.unhex(p.identifier):reverse()
            assert(not seen[di] or seen[di] == p.length, "meter alias")
            if not seen[di] then
                d.polls[#d.polls + 1] = { di = di, length = p.length }
                seen[di] = p.length
            end
        end
        return d.station
    end
    assert(d.protocol == 2 and d.modbus_mode == "RTU", "requires Modbus RTU")
    assert(d.modbus_slave_id and d.modbus_slave_id <= 247, "invalid slave")
    local limit = d.modbus_max_quantity or 125
    assert(limit <= 125 and limit >= 1, "register limit")
    for _, p in ipairs(d.points) do
        p.fn = assert(functions[p.register_type], "register type")
        p.address = p.address or 0
        assert(
            p.quantity
                and p.quantity >= 1
                and p.quantity <= (p.fn < 3 and 2000 or limit)
                and p.address + p.quantity <= 65536,
            "register range"
        )
    end
    table.sort(d.points, function(a, b)
        return a.fn < b.fn or (a.fn == b.fn and a.address < b.address)
    end)
    local start, stop, fn
    for _, p in ipairs(d.points) do
        local last = p.address + p.quantity
        if
            fn ~= p.fn
            or p.address > stop + (d.modbus_merge_gap or 0)
            or last - start > (fn < 3 and 2000 or limit)
        then
            if fn then
                d.polls[#d.polls + 1] = read(d, fn, start, stop - start)
            end
            start, stop, fn = p.address, last, p.fn
        else
            stop = math.max(last, stop)
        end
    end
    if fn then
        d.polls[#d.polls + 1] = read(d, fn, start, stop - start)
    end
    return d.modbus_slave_id
end

local function checksum(s)
    local sum = 0
    for i = 1, #s do
        sum = (sum + s:byte(i)) & 255
    end
    return char(sum)
end

local function shift(s, delta)
    return (s:gsub(".", function(b)
        return char((b:byte() + delta) & 255)
    end))
end

local function meterFrame(d, control, data)
    local frame = "\x68" .. d.station .. char(0x68, control, #data) .. shift(data, 0x33)
    return ("\xfe"):rep(d.industrial.dlt645_wakeup_bytes or 0) .. frame .. checksum(frame) .. "\x16"
end

function M.meter(d, p, seq, collected)
    local control = (d.industrial.dlt645_version == 2007 and 17 or 1) + (seq and 1 or 0)
    local data = p.di .. (seq and char(seq) or "")
    return {
        tx = meterFrame(d, control, data),
        control = control,
        seq = seq,
        meter = p,
        collected = collected or "",
    }
end

local function bcd(p, text)
    local negative, whole, fraction = text:match("^(%-?)(%d+)%.(%d+)$")
    if not whole then
        negative, whole = text:match("^(%-?)(%d+)$")
        fraction = ""
    end
    local decimals = p.digits or 0
    assert(whole and #fraction <= decimals and (negative == "" or p.data_type == "BCD_SIGNED"))
    local digits = (whole .. fraction .. ("0"):rep(decimals - #fraction)):gsub("^0+", "")
    assert(#digits <= 2 * p.length, "BCD overflow")
    local raw = wire.unhex(("0"):rep(2 * p.length - #digits) .. digits)
    assert(p.data_type ~= "BCD_SIGNED" or raw:byte(1) < 128, "BCD sign bit")
    if negative == "-" and #digits > 0 then
        raw = char(raw:byte(1) | 128) .. raw:sub(2)
    end
    return raw:reverse()
end

local function meterCommand(d, r)
    assert(#r.values == 1, "one meter point per write")
    local v = r.values[1]
    local p, c = d.byId[v.element_id], d.industrial
    assert(p and p.writable and c.dlt645_write_password and #c.dlt645_write_password == 4)
    local control, auth = 4, c.dlt645_write_password
    if c.dlt645_version == 2007 then
        assert(c.dlt645_operator_code and #c.dlt645_operator_code == 4)
        control, auth = 20, auth .. c.dlt645_operator_code
    end
    local text = v.expected.string_value or v.expected.decimal_value
    local raw = p.data_type == "HEX" and wire.unhex(text) or bcd(p, text)
    local di = wire.unhex(p.identifier):reverse()
    assert(#raw == p.length and #di + #auth + #raw <= 50)
    return {
        write = true,
        tx = meterFrame(d, control, di .. auth .. raw),
        control = control,
        meter = p,
        expected = raw,
        read = M.meter(d, { di = di, length = p.length }),
    }
end

local function meterActual(q, raw)
    local p, scalar = q.meter
    if p.data_type == "HEX" then
        scalar = { kind = 6, bytes_value = raw }
    else
        local bytes = raw:reverse()
        local neg = p.data_type == "BCD_SIGNED" and bytes:byte(1) >= 128
        if neg then
            bytes = char(bytes:byte(1) & 127) .. bytes:sub(2)
        end
        local digits = bytes:gsub(".", function(b)
            return ("%02x"):format(b:byte())
        end)
        assert(digits:match("^%d+$"), "bad BCD")
        local n = p.digits or 0
        digits = ("0"):rep(math.max(0, n + 1 - #digits)) .. digits
        local whole = digits:sub(1, #digits - n):gsub("^0+", "")
        local value = (whole == "" and "0" or whole) .. (n > 0 and "." .. digits:sub(-n) or "")
        scalar = { kind = 7, decimal_value = (neg and digits:find("[1-9]") and "-" or "") .. value }
    end
    return raw == q.expected, { { element_id = p.element_id, name = p.name, unit = p.unit, value = scalar } }
end

-- 返回 nil 表示尚未收全，false 表示错误帧。续读期间保留整组报文，最终长度正确才入队。
function M.reply(d, q, s)
    if q.meter then
        s = s:gsub("^\xfe+", "")
        if #s < 10 then
            return
        end
        local n, ctl = s:byte(10) + 12, s:byte(9)
        if #s < n then
            return
        end
        if
            #s ~= n
            or s:sub(1, 8) ~= "\x68" .. d.station .. "\x68"
            or ctl & 0xdf ~= 0x80 | q.control
            or checksum(s:sub(1, -3)) ~= s:sub(-2, -2)
            or s:byte(-1) ~= 22
        then
            return false
        end
        if q.write then
            return n == 12 and ctl & 32 == 0
        end
        local data, p = shift(s:sub(11, -3), -0x33), q.meter
        if data:sub(1, #p.di) ~= p.di or (q.seq and data:byte(-1) ~= q.seq) then
            return false
        end
        local raw = q.collected .. data:sub(#p.di + 1, q.seq and -2 or -1)
        if #raw <= #q.collected or #raw > p.length then
            return false
        end
        if ctl & 32 ~= 0 then
            if #raw >= p.length or (q.seq or 0) >= 31 then
                return false
            end
            return true, M.meter(d, p, (q.seq or 0) + 1, raw)
        end
        q.collected = raw
        return #raw == p.length
    end
    if #s < 3 then
        return
    end
    local n = s:byte(2) >= 128 and 5 or (q.write and 8 or q.bytes + 5)
    if #s < n then
        return
    end
    if #s ~= n or crc(s) ~= 0 or s:sub(1, 2) ~= q.tx:sub(1, 2) then
        return false
    end
    if q.write then
        return s:sub(1, 6) == q.tx:sub(1, 6)
    end
    return s:byte(3) == q.bytes
end

local function order(s, mode)
    if not mode or mode == "BIG_ENDIAN" then
        return s
    end
    if mode == "LITTLE_ENDIAN" then
        return s:reverse()
    end
    if mode == "LITTLE_ENDIAN_BYTE_SWAP" then
        s = s:reverse()
    else
        assert(mode == "BIG_ENDIAN_BYTE_SWAP", "byte order")
    end
    return (s:gsub("(.)(.)", "%2%1"))
end

local function encodeValue(p, expected)
    local v = expected[expected.case]
    if p.fn == 1 then
        assert(p.quantity == 1, "coil length")
        if v == "true" or v == "1" or v == true or v == 1 then
            return 1
        end
        assert(v == "false" or v == "0" or v == false or v == 0, "invalid coil")
        return 0
    end
    local fmt = assert(formats[p.data_type], "unsupported write type")
    if math.maxinteger == 2147483647 then
        assert(#fmt == 2 and fmt:sub(2) == "2" or fmt == "f", "write requires 64 bit Lua")
    end
    assert(string.packsize(">" .. fmt) == p.quantity * 2 and (p.scale or 1) == 1, "write width")
    local number = assert(tonumber(v), "write value")
    if fmt:sub(1, 1) == "I" then
        assert(number >= 0, "negative unsigned")
    end
    local bytes = pack(">" .. fmt, number)
    local result = unpack(">" .. fmt, bytes)
    assert(result == result and math.abs(result) < math.huge, "nonfinite")
    return order(bytes, p.byte_order)
end

-- 一条命令必须能以一次物理写入完成。禁止拆分非连续地址造成部分执行。
function M.command(d, request)
    assert(request.values and #request.values > 0, "values required")
    if d.protocol == 6 then
        return meterCommand(d, request)
    end
    assert(d.protocol == 2, "unsupported command")
    local points = {}
    for _, entry in ipairs(request.values) do
        local p = d.byId[entry.element_id]
        assert(p and p.writable and (p.fn == 1 or p.fn == 3), "not writable")
        points[#points + 1] = { point = p, raw = encodeValue(p, entry.expected) }
    end
    table.sort(points, function(a, b)
        return a.point.address < b.point.address
    end)
    local start, fn = points[1].point.address, points[1].point.fn
    local payload, count, bits = "", 0, 0
    for _, entry in ipairs(points) do
        local p = entry.point
        assert(p.address == start + count and p.fn == fn, "need contiguous values")
        if fn == 1 then
            bits = bits | (entry.raw << count)
        else
            payload = payload .. entry.raw
        end
        count = count + p.quantity
    end
    local code, data
    if fn == 1 then
        code = count == 1 and 5 or 15
        data = count == 1 and pack(">I2", bits * 65280) or pack(">I2BB", count, 1, bits)
    else
        code = count == 1 and 6 or 16
        data = count == 1 and payload or pack(">I2B", count, #payload) .. payload
    end
    return {
        write = true,
        tx = rtu(pack(">BBI2", d.modbus_slave_id, code, start) .. data),
        read = read(d, fn, start, count),
        points = points,
    }
end

function M.actual(q, response)
    if q.meter then
        return meterActual(q, response)
    end
    local values, match, pos = {}, true, 4
    for i, entry in ipairs(q.points) do
        local p, scalar, bytes = entry.point
        if p.fn == 1 then
            bytes = response:byte(4) >> (i - 1) & 1
            scalar = { kind = 1, bool_value = bytes == 1 }
        else
            bytes = response:sub(pos, pos + p.quantity * 2 - 1)
            pos = pos + #bytes
            local fmt = formats[p.data_type]
            local v = unpack(">" .. fmt, order(bytes, p.byte_order))
            if fmt:sub(1, 1) == "I" then
                scalar = { kind = 3, unsigned_value = v }
            elseif fmt:sub(1, 1) == "i" then
                scalar = { kind = 2, signed_value = v }
            else
                assert(v == v and math.abs(v) < math.huge, "invalid readback")
                scalar = { kind = 4, double_value = v }
            end
        end
        match = match and bytes == entry.raw
        values[i] = { element_id = p.element_id, name = p.name, unit = p.unit, value = scalar }
    end
    return match, values
end

function M.slFrame(s)
    local first = s:find("~~", 1, true)
    if not first then
        return nil, s:sub(-1) == "~" and "~" or ""
    end
    s = s:sub(first)
    if #s < 14 then
        return nil, s
    end
    local length = unpack(">I2", s, 12)
    local n = length + 17
    if n > 4096 or (s:byte(14) ~= 2 and s:byte(14) ~= 22) then
        return false, s:sub(2)
    end
    if #s < n then
        return nil, s
    end
    if (s:byte(n - 2) ~= 3 and s:byte(n - 2) ~= 23) or crc(s:sub(1, n - 2)) ~= unpack(">I2", s, n - 1) then
        return false, s:sub(2)
    end
    return s:sub(1, n), s:sub(n + 1)
end

function M.slAck(frame, sequence, serial, now, zone)
    local sign, h, m = (zone or ""):match("^([+-])(%d%d):(%d%d)$")
    local offset = sign and (tonumber(h) * 3600 + tonumber(m) * 60) * (sign == "-" and -1 or 1) or 28800
    local body = sequence .. serial .. wire.unhex(os.date("!%y%m%d%H%M%S", now:seconds() + offset))
    local s = "~~"
        .. frame:sub(4, 8)
        .. frame:sub(3, 3)
        .. frame:sub(9, 11)
        .. pack(">I2B", 0x8000 + #body, frame:byte(14))
        .. body
        .. char((#sequence > 0 or frame:byte(-3) == 3) and 4 or 6)
    return s .. pack(">I2", crc(s))
end

return M
