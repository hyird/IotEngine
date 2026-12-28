local wire, bus = require("wire"), require("fieldbus")
local snapshot, dtu = require("snapshot"), require("dtu")
local M, Port = {}, {}
Port.__index = Port

function M.new(node, channels)
    local ports = {}
    for n, channel in ipairs(channels) do
        ports[n] = setmetatable(
            { id = channel.uart, channel = channel, node = node, quiet = 0, buffer = "", cursor = 0 },
            Port
        )
    end
    return ports
end

function Port:setup(s)
    if self.settings then
        uart.on(self.id, "receive", nil)
        uart.close(self.id)
        self.settings = nil
    end
    self.buffer = ""
    if not s then
        return
    end
    local parity = ({ none = uart.NONE, odd = uart.ODD, even = uart.EVEN })[s.parity]
    assert(
        uart.setup(
            self.id,
            s.baud_rate,
            8,
            s.stop_bits,
            parity,
            uart.LSB,
            4096,
            self.channel.en,
            self.channel.rx
        ) == 0,
        "UART setup failed"
    )
    self.settings = s
    self.charMs = (9 + s.stop_bits + (s.parity == "none" and 0 or 1)) * 1000 / s.baud_rate
    self.gap = math.max(2, math.ceil(self.charMs * 3.5))
    self.quiet = self.node.mono() + self.gap
    uart.on(self.id, "receive", function()
        sys.publish("EDGE_WAKE")
    end)
end

function M.install(node, config, save)
    for index in pairs(config.ports) do
        assert(node.ports[index], "unmapped port")
    end
    for _, port in ipairs(node.ports) do
        assert(not port.command and not port.debug, "serial port reserved")
    end
    local ok, reason = pcall(function()
        for i, port in ipairs(node.ports) do
            local ep = config.ports[i]
            port:setup(ep and ep.serial)
        end
        if save then
            save()
        end
    end)
    for i, port in ipairs(node.ports) do
        port.q, port.job, port.cursor, port.sl = nil, nil, 0, nil
        if ok then
            if port.dtu then
                port.dtu:close()
            end
            port.ep = config.ports[i]
            port.dtu = port.ep and port.ep.channel_id and dtu.new(port.ep) or nil
        else
            port:setup(port.ep and port.ep.serial)
        end
    end
    assert(ok, reason)
    node.config = config
end

function Port:event(kind, request, dir, bytes, message)
    local s = self.debug
    if not s then
        return
    end
    local ok = self.node:emit("serial_debug_event", {
        session_id = s.id,
        kind = kind,
        request_sequence = request,
        sequence = s.sequence + 1,
        occurred_at_ms = self.node:time(),
        manual = s.manual,
        settings = self.settings,
        direction = dir,
        data = bytes,
        message = message,
        dropped_bytes = s.dropped,
    })
    if ok then
        s.sequence, s.dropped = s.sequence + 1, 0
    elseif bytes then
        s.dropped = s.dropped + #bytes
    end
end

function Port:observe(dir, data)
    if not self.debug then
        return
    end
    for i = 1, #data, 1024 do
        self:event("data", 0, dir, data:sub(i, i + 1023))
    end
end

function Port:write(data, now, private)
    local n = uart.write(self.id, data)
    self.quiet = now + math.ceil(self.charMs * #data) + self.gap
    if not private and n and n > 0 then
        self:observe("TX", data:sub(1, n))
    end
    return n == #data
end

function Port:resume()
    if self.debug and self.debug.manual then
        self:setup(self.ep and self.ep.serial)
        self.debug.manual = false
    end
end

function Port:release(sequence, reason)
    self:resume()
    self:event("closed", sequence, nil, nil, reason)
    self.debug = nil
end

function M.debug(node, r)
    assert(#r.session_id == 16 and r.request_sequence and r.request_sequence > 0, "debug id")
    local port
    for _, p in ipairs(node.ports) do
        if p.debug and p.debug.id == r.session_id then
            port = p
        end
    end
    local action, seq, now = r.action, r.request_sequence, node.mono()
    if not port and action == "open" then
        local n = tonumber(r.settings.channel:match("^/dev/ttyS([123])$"))
        port = node.ports[n]
        if not port or port.debug then
            node:emit("serial_debug_event", {
                session_id = r.session_id,
                kind = "closed",
                request_sequence = seq,
                sequence = 1,
                occurred_at_ms = node:time(),
                message = "port unavailable",
            })
            return
        end
        port.debug = { id = r.session_id, sequence = 0, request = 0, dropped = 0 }
    end
    if not port or seq <= port.debug.request then
        return
    end
    local s = port.debug
    s.request, s.expires = seq, now + 60000
    if action == "close" then
        return port:release(seq, "closed")
    end
    local ok = pcall(function()
        if action == "manual" then
            assert(not port.command and node.ports[snapshot.serial(r.settings)] == port)
            if port.dtu then
                port.dtu:close()
                port.dtu.down = {}
            end
            port.q, port.job, port.sl = nil, nil, nil
            local previous = port.settings
            if not pcall(port.setup, port, r.settings) then
                port:setup(previous)
                error("invalid settings")
            end
            s.manual = true
        elseif action == "monitor" then
            port:resume()
        elseif action == "write" then
            assert(s.manual and r.data and #r.data > 0 and now >= port.quiet)
            assert(port:write(r.data, now))
        else
            assert(action == "open" or action == "keepalive")
        end
    end)
    if ok then
        port:event("state", seq)
    else
        port:event("error", seq, nil, nil, "busy or invalid serial request")
    end
end

function Port:trace(d, direction, data, id, reply)
    if not (d.debug_enabled or d.ep.debug_enabled) or not self.node.online then
        return
    end
    self.node:emit("raw_packet", {
        packet_id = id,
        endpoint_id = d.endpoint_id,
        device_id = d.device_id,
        observed_at_ms = self.node:time(),
        debug = true,
        device_only = not d.ep.debug_enabled,
        direction = direction,
        payload = data:sub(1, 4096),
        reply_to_packet_id = reply,
        status = direction == "TX" and "sent" or "received",
    })
end

local function frames()
    return { raw_requests = {}, raw_payloads = {}, raw_packet_ids = {}, size = 0 }
end

local function append(f, request, response, id)
    local i = #f.raw_payloads + 1
    local cost = #request + #response + 32
    if f.size + cost > 12000 or i > 128 then
        return false
    end
    f.size = f.size + cost
    f.raw_requests[i], f.raw_payloads[i], f.raw_packet_ids[i] = request, response, id
    return true
end

local function validReport(body)
    if #body < 8 or body:sub(1, 2) == "\0\0" then
        return false
    end
    local date = {}
    for i = 3, 8 do
        local byte = body:byte(i)
        if byte >> 4 > 9 or byte & 15 > 9 then
            return false
        end
        date[i - 2] = (byte >> 4) * 10 + (byte & 15)
    end
    local days = { 31, date[1] % 4 == 0 and 29 or 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 }
    return days[date[2]]
        and date[3] >= 1
        and date[3] <= days[date[2]]
        and date[4] < 24
        and date[5] < 60
        and date[6] < 60
end

function Port:sl651(frame, now)
    local d = self.ep.stations[frame:sub(4, 8)]
    if not d then
        return
    end
    local id = wire.id()
    self:trace(d, "RX", frame, id)
    local mode = d.sl651_response_mode or 1
    local multi = frame:byte(14) == 22
    if mode == 1 and (multi or frame:byte(-3) ~= 3) then
        return
    end
    local seq, body = "", frame:sub(15, -4)
    local f
    if multi then
        if #body < 3 then
            return
        end
        seq, body = body:sub(1, 3), body:sub(4)
        local packed = string.unpack(">I3", seq)
        local index, total = packed & 4095, packed >> 12
        if index < 1 or index > total or total > 128 then
            return
        end
        local identity = frame:sub(4, 11)
        if index == 1 then
            self.sl =
                { frames = frames(), identity = identity, total = total, expires = now + 30000, body = body }
        end
        local sl = self.sl
        if
            not sl
            or sl.expires < now
            or sl.identity ~= identity
            or total ~= sl.total
            or index ~= #sl.frames.raw_payloads + 1
        then
            return
        end
        f, body = sl.frames, sl.body
        if not append(f, "", frame, id) then
            self.sl = nil
            return
        end
        if index < total then
            return
        end
        self.sl = nil
    else
        f = frames()
        append(f, "", frame, id)
    end
    if not validReport(body) then
        return
    end
    local code = ("%02X"):format(frame:byte(11))
    self.node:activity(d, now)
    if code == "2F" then
        return
    end
    -- 本地持久化成功后才向测站确认。
    local digest = wire.sha(table.concat(f.raw_payloads))
    local duplicate = d.lastReport == digest and now < d.repeatUntil
    if not duplicate and not self.node:report(d, f, code) then
        return
    end
    d.lastReport, d.repeatUntil = digest, now + 60000
    if mode == 2 or multi then
        local ack = bus.slAck(frame, seq, body:sub(1, 2), self.node:time(), d.timezone)
        if self:write(ack, now) then
            self:trace(d, "TX", ack, wire.id(), id)
        end
    end
end

function Port:complete(valid, nextRead, now)
    local job, q, data = self.job, self.q, self.buffer
    self.q, self.buffer = nil, ""
    local d, id = job.d, wire.id()
    if #data > 0 then
        self:trace(d, "RX", data, id, q.packet)
    end
    if valid then
        self.node:activity(d, now)
    else
        d.reason = #data == 0 and "timeout" or "invalid response"
        self.quiet = now + math.max(self.gap, 100)
        self.node:log("warn", "serial", d.reason, self.settings.channel)
    end
    if job == self.command then
        if valid and (q.write or nextRead) then
            job.nextRead = q.read or nextRead
            return
        end
        self.command, self.job = nil, nil
        if not valid then
            self.node:finish(
                job,
                6,
                q.write and "write acknowledgement missing" or "readback failed",
                nil,
                q.write
            )
        else
            local ok, match, actual = pcall(bus.actual, job.write, q.collected or data)
            if not ok then
                self.node:finish(job, 8, "readback invalid")
            else
                self.node:finish(job, match and 3 or 4, match and "verified" or "readback mismatch", actual)
            end
        end
        return
    end
    if valid then
        if not append(job.frames, q.tx, data, id) then
            self.node:log("error", "serial", "report capacity exceeded")
            self.job = nil
            return
        end
        if nextRead then
            job.nextRead = nextRead
            return
        end
    elseif q.meter then
        -- 续读失败时，不能把不完整的电表交换提交给平台。
        self.job = nil
        return
    end
    job.index = job.index + 1
    if not d.polls[job.index] then
        if #job.frames.raw_payloads > 0 and now >= (d.publishAt or 0) then
            if self.node:report(d, job.frames, "POLL") then
                d.publishAt = now + (d.report_interval_sec or 1) * 1000
            end
        end
        self.job = nil
    end
end

function Port:schedule(now)
    if self.command and not self.command.started then
        local c = self.command
        if not self.node:permit(c) then
            self.command = nil
            self.node:finish(c, 7, "expired or untrusted database time")
        else
            self.job = c
            c.nextRead = c.write
        end
    end
    local ep = self.ep
    if not self.job then
        for _ = 1, #ep.devices do
            self.cursor = self.cursor % #ep.devices + 1
            local d = ep.devices[self.cursor]
            if #d.polls > 0 and now >= d.due then
                local interval = d.fastUntil and now < d.fastUntil and d.fastInterval or d.interval
                d.due = now + interval
                self.job = { d = d, index = 1, frames = frames() }
                break
            end
        end
    end
    local job = self.job
    if not job then
        return
    end
    local q = job.nextRead or job.d.polls[job.index]
    job.nextRead = nil
    if q.di then
        q = bus.meter(job.d, q)
    end
    q.packet = wire.id()
    q.timeout = now + (job.timeout or 3000)
    self.q, self.buffer = q, ""
    if q.write then
        if not self.node:permit(job) then
            self.q, self.job, self.command = nil, nil, nil
            self.node:finish(job, 7, "expired before write")
            return
        end
        job.started = true
    end
    -- 电表写入包含口令和操作者代码，不进入调试或串口旁路。
    local private = q.meter and q.write
    if not self:write(q.tx, now, private) then
        self:complete(false, nil, now)
        return
    end
    if not private then
        self:trace(job.d, "TX", q.tx, q.packet)
    end
end

function Port:tick(now)
    if self.debug and now >= self.debug.expires then
        self:release(0, "expired")
    end
    if not self.settings then
        return
    end
    local manual = self.debug and self.debug.manual
    local data = uart.read(self.id, 2048)
    if data and #data > 0 then
        self:observe("RX", data)
        self.quiet = math.max(self.quiet, now + self.gap)
        if manual then
            return
        end
        if self.dtu then
            self.dtu:receive(data, now)
        elseif self.q or self.ep.protocol == 1 then
            if #self.buffer + #data > 12288 then
                self.buffer = ""
                if self.q then
                    self:complete(false, nil, now)
                end
                return
            end
            self.buffer = self.buffer .. data
        end
    end
    if manual then
        return
    end
    if self.dtu then
        return self.dtu:step(self, self.node, now)
    end
    if self.ep.protocol == 1 then
        for _ = 1, 16 do
            local frame
            frame, self.buffer = bus.slFrame(self.buffer)
            if frame == nil then
                break
            end
            if frame then
                self:sl651(frame, now)
            end
        end
    elseif self.q then
        local valid, more = bus.reply(self.job.d, self.q, self.buffer)
        if valid ~= nil or now >= self.q.timeout then
            self:complete(valid, more, now)
        end
    elseif now >= self.quiet then
        self:schedule(now)
    end
end

return M
