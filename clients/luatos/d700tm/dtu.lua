local transport = require("transport")
local M = {}
M.__index = M

function M.new(cfg)
    return setmetatable({
        cfg = cfg,
        retry = 0,
        reportAt = 0,
        serial = "",
        up = {},
        down = {},
        sequence = 0,
        limit = math.min(cfg.queue_bytes or 8192, 16384),
        pending = 0,
        status = {
            channel_id = cfg.channel_id,
            upstream_bytes = 0,
            downstream_bytes = 0,
            traces = {},
            omitted_traces = 0,
            client_count = 1,
        },
    }, M)
end

function M:close()
    if self.conn then
        self.conn:close()
    end
    self.conn = nil
end

function M:trace(dir, data, now)
    if not self.cfg.debug_enabled then
        return
    end
    local s = self.status
    self.sequence = self.sequence + 1
    if #s.traces == 8 then
        s.omitted_traces = s.omitted_traces + 1
        return
    end
    s.traces[#s.traces + 1] = {
        direction = dir,
        payload = data:sub(1, 256),
        total_bytes = #data,
        sequence = self.sequence,
        monotonic_ms = now,
        client_slot = dir:sub(1, 5) == "south" and 1 or 0,
    }
end

function M:receive(data, now)
    if self.pending + #data > self.limit or #self.up >= 64 then
        self.status.error = "serial uplink queue full"
        return
    end
    self.serial = self.serial .. data
    self.pending = self.pending + #data
    self.flushAt = now + (self.cfg.serial_frame_ms or 0)
    self:trace("south-rx", data, now)
end

local function network(self, now)
    local c, s = self.cfg, self.status
    if not self.conn then
        if now < self.retry then
            return
        end
        self.conn = transport.tcp(c.north_host, c.north_port, nil, now)
        self.registration = c.registration
        self.heartbeat = now + (c.heartbeat_interval_sec or 0) * 1000
    end
    local tcp = self.conn
    if not tcp:step(now) then
        return
    end
    if self.registration then
        if not tcp:send(self.registration) then
            return
        end
        self:trace("registration", self.registration, now)
        self.registration = nil
    end
    if c.heartbeat and now >= self.heartbeat and tcp:send(c.heartbeat) then
        self:trace("heartbeat", c.heartbeat, now)
        self.heartbeat = now + c.heartbeat_interval_sec * 1000
    end
    local bytes = self.up[1]
    if bytes and tcp:send(bytes) then
        table.remove(self.up, 1)
        self.pending = self.pending - #bytes
        s.upstream_bytes = s.upstream_bytes + #bytes
        self:trace("north-tx", bytes, now)
    end
    if #self.down < 4 then
        local rx = tcp:receive()
        if rx ~= "" and not c.uplink_only then
            self.down[#self.down + 1] = rx
            self:trace("north-rx", rx, now)
        end
    end
end

function M:step(port, node, now)
    if #self.serial >= 2048 or (self.flushAt and now >= self.flushAt) then
        self.up[#self.up + 1] = self.serial
        self.serial, self.flushAt = "", nil
    end
    local ok = pcall(network, self, now)
    local s = self.status
    if not ok then
        self:close()
        self.retry, s.error = now + 5000, "north connection lost"
        self.down = {}
    end
    if self.down[1] and now >= port.quiet then
        local data = table.remove(self.down, 1)
        if port:write(data, now) then
            s.downstream_bytes = s.downstream_bytes + #data
            self:trace("south-tx", data, now)
        else
            s.error = "incomplete serial write"
        end
    end
    if now >= self.reportAt and node.online then
        s.north_state = not self.conn and "reconnecting" or self.conn.online and "connected" or "connecting"
        s.south_state, s.queued_bytes = "connected", self.pending
        if node:emit("dtu_status", s) then
            self.reportAt = now + (self.cfg.debug_enabled and 1000 or 30000)
            s.traces, s.omitted_traces, s.error = {}, 0, nil
        end
    end
end

return M
