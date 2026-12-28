local wire = require("wire")
local ms = require("milliseconds")
local M = {}
local rates = {
    [1200] = true,
    [2400] = true,
    [4800] = true,
    [9600] = true,
    [19200] = true,
    [38400] = true,
    [57600] = true,
    [115200] = true,
    [230400] = true,
    [460800] = true,
}

function M.serial(s)
    local n = tonumber(s.channel:match("^/dev/ttyS([123])$"))
    assert(n and rates[s.baud_rate] and (n ~= 1 or s.baud_rate <= 230400), "invalid D700Tm port/rate")
    assert(s.data_bits == 8 and (s.stop_bits == 1 or s.stop_bits == 2), "requires 8 data bits")
    assert(s.parity == "none" or s.parity == "even" or s.parity == "odd", "invalid parity")
    assert(not s.rs485_rts_delay_before_us and not s.rs485_rts_delay_after_us, "custom RTS timing")
    return n
end

function M.empty()
    return { revision = 0, ports = {}, endpoints = {}, devices = {}, count = 0, deviceCount = 0 }
end

function M.begin(b, current)
    assert(
        b.revision and b.revision > 0 and b.revision >= current.revision and #b.sha256 == 32,
        "invalid or stale snapshot"
    )
    assert(b.revision ~= current.revision or b.sha256 == current.sha256, "revision conflict")
    assert((b.item_count or 0) <= 512, "too many items")
    return {
        revision = b.revision,
        count = b.item_count or 0,
        hash = b.sha256,
        next = 0,
        size = 0,
        hashes = {},
        items = {},
        config = M.empty(),
    }
end

local kinds = {
    "endpoint",
    "device",
    "modbus_register",
    "s7_area",
    "sl651_function",
    "sl651_element",
    "sl651_dictionary",
    "industrial_point",
    "dtu",
    "derived_point",
    "external_io",
}

local function reserve(c, endpoint)
    local id = M.serial(endpoint.serial)
    if endpoint.enabled then
        assert(not c.ports[id], "serial port conflict")
        c.ports[id] = endpoint
    end
end

function M.item(b, item)
    assert(
        b and b.next < b.count and item.revision == b.revision and (item.index or 0) == b.next,
        "config item out of order"
    )
    assert(
        item.case and kinds[item.kind] == item.case and item.sha256 and item.sha256 == item.digest,
        "config item hash/type"
    )
    b.size = b.size + #item.wire + 2
    assert(b.size <= 49152, "snapshot size limit")
    local x, c = item[item.case], b.config
    if item.endpoint then
        assert(#x.endpoint_id == 16 and not c.endpoints[x.endpoint_id], "duplicate endpoint")
        assert(
            x.transport == 2 and x.mode == 3 and (x.protocol == 2 or x.protocol == 6 or x.protocol == 1),
            "only serial RTU/DLT645/SL651 supported"
        )
        x.devices, x.stations = {}, {}
        reserve(c, x)
        c.endpoints[x.endpoint_id], c.count = x, c.count + 1
    elseif item.dtu then
        assert(x.south_mode == 3 and #x.channel_id == 16, "only serial DTU supported")
        assert(
            x.north_host and x.north_host:match("^[%w%.%-]+$") and x.north_port and x.north_port <= 65535,
            "DTU target"
        )
        assert(not x.heartbeat or x.heartbeat_interval_sec, "DTU heartbeat interval")
        reserve(c, x)
    elseif item.device then
        local ep = c.endpoints[x.endpoint_id]
        assert(
            ep and ep.protocol == x.protocol and #x.device_id == 16 and not c.devices[x.device_id],
            "invalid device binding"
        )
        x.interval = x.io_interval_ms or (x.report_interval_sec or 1) * 1000
        assert(x.interval >= 1000 and x.interval <= 3600000, "poll interval")
        x.points, x.byId, x.ep, x.due = {}, {}, ep, 0
        c.devices[x.device_id], c.deviceCount = x, c.deviceCount + 1
        assert(c.deviceCount <= 48, "too many devices")
        if x.enabled and ep.enabled then
            ep.devices[#ep.devices + 1] = x
        end
    else
        local d = assert(c.devices[x.device_id], "unknown device")
        if item.modbus_register or item.industrial_point then
            assert(d.protocol == (item.modbus_register and 2 or 6), "point type")
            assert(x.element_id and not d.byId[x.element_id], "duplicate point")
            d.points[#d.points + 1], d.byId[x.element_id] = x, x
        elseif item.sl651_function or item.sl651_element or item.sl651_dictionary then
            assert(d.protocol == 1, "SL651 point type")
        else
            -- 原文模式由 IotEngine 对同一摘要的快照执行派生表达式，不在设备运行远程代码。
            assert(item.derived_point, "unsupported config kind")
        end
    end
    b.next = b.next + 1
    b.hashes[b.next], b.items[b.next] = item.sha256, string.pack(">s2", item.wire)
end

function M.finish(b, commit)
    assert(
        b
            and b.next == b.count
            and commit.revision == b.revision
            and commit.sha256 == b.hash
            and wire.sha(table.concat(b.hashes)) == b.hash,
        "incomplete or corrupt snapshot"
    )
    local c = b.config
    for _, ep in pairs(c.endpoints) do
        for _, d in ipairs(ep.devices) do
            local key = require("fieldbus").plan(d)
            assert(not ep.stations[key], "duplicate station")
            ep.stations[key] = d
        end
    end
    c.revision, c.sha256 = b.revision, b.hash
    return c,
        string.pack(">I4I4I2c32", c.revision[1], c.revision[2], b.count, b.hash) .. table.concat(b.items)
end

function M.restore(data)
    if not data then
        return M.empty()
    end
    local high, low, count, sha, pos = string.unpack(">I4I4I2c32", data)
    local meta = { revision = ms.new(high, low), item_count = count, sha256 = sha }
    local b = M.begin(meta, M.empty())
    for _ = 1, count do
        local bytes
        bytes, pos = string.unpack(">s2", data, pos)
        M.item(b, wire.decode("ConfigItem", bytes))
    end
    assert(pos == #data + 1, "trailing snapshot data")
    return (M.finish(b, meta))
end

return M
