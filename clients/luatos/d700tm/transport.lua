local wire = require("wire")
local M = {}
local Tcp = {}
Tcp.__index = Tcp

function M.tcp(host, port, ca, now)
    local self = setmetatable({ host = host, port = port, expires = now + 30000 }, Tcp)
    -- 回调仅唤醒主任务，旧连接关闭后排队事件不再改变状态。
    -- LuatOS 回调参数是 lightuserdata，不能和 create 返回的 userdata 比较。
    self.ctrl = assert(socket.create(nil, function(_, event, err)
        if not self.ctrl then
            return
        end
        if err ~= 0 or event == socket.CLOSED then
            self.dead = true
        elseif event == socket.LINK then
            self.link = true
        elseif event == socket.ON_LINE then
            self.connected = true
        elseif event == socket.TX_OK or event == socket.EVENT then
            self.ready = true
        end
        sys.publish("EDGE_WAKE")
    end))
    if not socket.config(self.ctrl, nil, false, ca ~= nil, 60, 15, 3, ca) then
        self:close()
        error("socket.config")
    end
    local ok, up = socket.linkup(self.ctrl)
    self.dead, self.link = not ok, up
    return self
end

function Tcp:close()
    local ctrl = self.ctrl
    self.ctrl, self.dead = nil, true
    if ctrl then
        socket.close(ctrl)
        socket.release(ctrl)
    end
end

function Tcp:step(now)
    assert(not self.dead and (self.connected or now < self.expires), "socket disconnected")
    if self.link and not self.started then
        self.started = true
        local ok, up = socket.connect(self.ctrl, self.host, self.port)
        assert(ok, "connect")
        self.connected = self.connected or up
    end
    if self.connected and not self.online then
        self.ready, self.online = true, true
    end
    return self.online
end

function Tcp:send(data)
    local ok, full = socket.tx(self.ctrl, data)
    assert(ok, "socket.tx")
    self.ready = true
    return not full
end

function Tcp:receive()
    if not self.ready then
        return ""
    end
    local ok, data = socket.read(self.ctrl, 2048)
    assert(ok, "socket.read")
    if #data == 0 then
        local live, more = socket.wait(self.ctrl)
        assert(live, "socket.wait")
        self.ready = more
    end
    return data
end

-- Edge 要求二进制消息、带掩码的客户端帧以及与对端 Ping 同负载的 Pong。
local function frame(op, data)
    local n = #data
    local key = crypto.trng(4)
    local header = string.char(128 | op) .. (n < 126 and string.char(128 | n) or string.pack(">BI2", 254, n))
    local i = 0
    return header
        .. key
        .. data:gsub(".", function(b)
            i = i % 4 + 1
            return string.char(b:byte() ~ key:byte(i))
        end)
end

local Ws = {}
Ws.__index = Ws

function M.connect(settings, now)
    local scheme, authority = settings.url:match("^(wss?)://([%w%-%._:]+)/edge/v1/connect$")
    assert(scheme, "expected ws[s]://host[:port]/edge/v1/connect")
    local host, port = authority:match("^([%w%-%._]+):(%d+)$")
    if not host then
        host = assert(authority:match("^[%w%-%._]+$"), "invalid host")
        port = scheme == "wss" and 443 or 80
    end
    assert(tonumber(port) > 0 and tonumber(port) <= 65535, "port")
    local ca
    if scheme == "wss" then
        assert(settings.ca and #settings.ca > 0, "missing CA")
        ca = settings.ca
    end
    local key = crypto.base64_encode(crypto.trng(16))
    local accept =
        crypto.base64_encode(wire.unhex(crypto.sha1(key .. "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")))
    local request = "GET /edge/v1/connect HTTP/1.1\r\nHost: "
        .. authority
        .. "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: "
        .. key
        .. "\r\nSec-WebSocket-Version: 13\r\n\r\n"
    return setmetatable({
        tcp = M.tcp(host, tonumber(port), ca, now),
        accept = accept,
        buf = "",
        out = { request },
        bytes = #request,
        deadline = now + 35000,
    }, Ws)
end

function Ws:queue(op, data)
    if #data > 16384 or self.bytes + #data + 8 > 32768 or #self.out >= 64 then
        return false
    end
    local s = frame(op, data)
    self.out[#self.out + 1], self.bytes = s, self.bytes + #s
    return true
end

function Ws:parse(data, opened, received)
    local s = self.buf .. data
    if not self.active then
        local pos = s:find("\r\n\r\n", 1, true)
        assert((pos or #s) <= 4096, "HTTP header limit")
        if not pos then
            self.buf = s
            return
        end
        local h = s:sub(1, pos + 1)
        local fields = {}
        for k, v in h:gmatch("\r\n([%w%-]+):[ \t]*([^\r\n]-)[ \t]*%f[\r]") do
            fields[k:lower()] = v
        end
        assert(
            h:match("^HTTP/1%.1 101 ")
                and fields["sec-websocket-accept"] == self.accept
                and (fields.upgrade or ""):lower() == "websocket"
                and (fields.connection or ""):lower():find("%f[%a]upgrade%f[%A]")
                and not fields["sec-websocket-extensions"],
            "upgrade rejected"
        )
        self.active, s = true, s:sub(pos + 4)
        opened()
    end
    local pos = 1
    while pos + 1 <= #s do
        local a, n = s:byte(pos, pos + 1)
        local fin, op, start = a & 128 ~= 0, a & 15, pos + 2
        assert(a & 112 == 0 and n < 127, "invalid WS header")
        if n == 126 then
            if start + 1 > #s then
                break
            end
            n, start = string.unpack(">I2", s, start)
            assert(n >= 126, "noncanonical length")
        end
        assert(n <= 16384 and (op < 8 or (fin and n <= 125)), "WS frame limit")
        if start + n - 1 > #s then
            break
        end
        local payload = s:sub(start, start + n - 1)
        if op == 9 then
            assert(self:queue(10, payload), "pong blocked")
        elseif op == 8 then
            error("peer closed")
        elseif op ~= 10 then
            assert((op == 2 and not self.part) or (op == 0 and self.part), "binary message required")
            assert(#(self.part or "") + n <= 16384, "WS message limit")
            self.part = (self.part or "") .. payload
            if fin then
                local message = self.part
                self.part = nil
                received(message)
            end
        end
        pos = start + n
    end
    self.buf = s:sub(pos)
end

function Ws:step(now, opened, received)
    assert(self.active or now < self.deadline, "upgrade timeout")
    if not self.tcp:step(now) then
        return
    end
    for _ = 1, 8 do
        local s = self.out[1]
        if not s then
            break
        end
        if not self.tcp:send(s) then
            self.blocked = self.blocked or now
            assert(now - self.blocked < 15000, "WS send timeout")
            break
        end
        self.blocked = nil
        self.bytes = self.bytes - #s
        table.remove(self.out, 1)
    end
    for _ = 1, 8 do
        local data = self.tcp:receive()
        if #data == 0 then
            break
        end
        self:parse(data, opened, received)
    end
end

return M
