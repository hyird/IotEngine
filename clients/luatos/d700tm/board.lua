-- 逻辑口顺序对应外壳 A1/B1、A2/B2、A3/B3。未核实的端子不对平台开放。
local M = {
    Y100E = {
        -- 旧板须按板号填写，经确认后每路添加 {uart=串口号, en=方向脚, rx=接收电平}。
        -- 硬件自动收发的口省略 en 和 rx。此处不启用备用串口或调试口。
        uarts = {},
    },
    Air780EPM = {
        uarts = { { uart = 1, en = 25, rx = 0 }, { uart = 2 }, { uart = 3 } },
        led = 27,
        watchdog = 28,
        io_mv = 3300,
        auto_sim = true,
    },
}

function M.check(profile)
    assert(profile and #profile.uarts <= 3, "unknown board")
    local used, pins = {}, {}
    local function pin(n)
        if n ~= nil then
            assert(math.type(n) == "integer" and n >= 0 and not pins[n], "GPIO conflict")
            pins[n] = true
        end
    end
    pin(profile.led)
    pin(profile.watchdog)
    for _, channel in ipairs(profile.uarts) do
        local id = channel.uart
        assert(math.type(id) == "integer" and id > 0 and not used[id], "UART conflict")
        assert(not channel.en or channel.rx == 0 or channel.rx == 1, "RX level required")
        pin(channel.en)
        used[id] = true
    end
    return profile
end

return M
