PROJECT = "D700TmEdgeNode"
VERSION = "001.000.000"
sys = require("sys")

local settings = require("settings")
local board = require("board")
local profile = board.check(board[settings.module])
if profile.io_mv then
    pm.ioVol(pm.IOVOL_ALL_GPIO, profile.io_mv)
end
if profile.auto_sim then
    mobile.simid(2, true)
end
local led = profile.led and gpio.setup(profile.led, 0)
log.info("board", settings.module, rtos.bsp(), rtos.version(), string.packsize("j") * 8, #profile.uarts)
local transport = require("transport")
local Node = require("edgenode")
local ms = require("milliseconds")

local function mono()
    local high, low = mcu.ticks2(1)
    return ms.new(high, low)
end

-- Air153C 普通喂狗脉冲，主任务退出或停止调度后不再继续喂狗。
local serviced = mono()
sys.taskInit(function()
    if not profile.watchdog then
        return
    end
    local watchdog = gpio.setup(profile.watchdog, 0)
    while mono() - serviced < 30000 do
        watchdog(1)
        sys.wait(2000)
        watchdog(0)
        sys.wait(250)
        watchdog(1)
        sys.wait(200)
        watchdog(0)
        sys.wait(147550)
    end
end)

local function modem()
    local ip = socket.localIP()
    local registered = mobile.status()
    local csq = mobile.csq()
    if not csq or csq < 0 or csq > 31 then
        csq = nil
    end
    local iccid = mobile.iccid()
    return {
        iccid = iccid,
        modem_available = true,
        sim_state = iccid and #iccid > 0 and 2 or 1,
        mobile_registration_status = registered,
        mobile_registered = registered == 1 or registered == 5,
        apn = mobile.apn(),
        signal_csq = csq,
        signal_rssi_dbm = mobile.rssi(),
        signal_percent = csq and csq * 100 // 31,
        mobile_connected = ip ~= nil and ip ~= "0.0.0.0" and ip ~= "",
        mobile_ipv4 = ip and #ip <= 15 and ip or nil,
    }
end

local function bench()
    log.warn("edge", "No platform URL, passive RS485 check at 9600 8N1")
    for _, port in ipairs(profile.uarts) do
        assert(uart.setup(port.uart, 9600, 8, 1, uart.NONE, uart.LSB, 4096, port.en, port.rx) == 0)
    end
    while true do
        serviced = mono()
        for index, port in ipairs(profile.uarts) do
            local data = uart.read(port.uart, 1024)
            if data and #data > 0 then
                log.info("RS485", index, "received", #data)
            end
        end
        sys.wait(50)
    end
end

sys.taskInit(function()
    if settings.url == "" then
        return bench()
    end
    local imei = mobile.imei()
    while not imei or #imei ~= 15 do
        sys.wait(1000)
        serviced, imei = mono(), mobile.imei()
    end
    local node = Node.new(settings, imei, mono, modem)
    local ws, retry, delay = nil, 0, 2000
    local function opened()
        node:open(ws)
    end
    local function receive(data)
        node:receive(data)
    end
    local function step()
        local now = mono()
        if not ws and now >= retry then
            ws = transport.connect(settings, now)
        end
        if ws then
            ws:step(now, opened, receive)
        end
        node:tick()
    end
    while true do
        local ok, reason = pcall(step)
        if not ok then
            if ws then
                ws.tcp:close()
                ws = nil
            end
            node:disconnect()
            node:log("warn", "session", "retry", tostring(reason):sub(1, 100))
            retry = mono() + delay + math.random(0, 1000)
            delay = math.min(delay * 2, 60000)
        elseif node.online then
            delay = 2000
        end
        if led then
            led(node.online and 1 or 0)
        end
        serviced = mono()
        sys.waitUntil("EDGE_WAKE", 20)
    end
end)

sys.run()
