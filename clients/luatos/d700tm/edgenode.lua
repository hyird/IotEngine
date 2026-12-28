local wire, snapshot = require("wire"), require("snapshot")
local ms = require("milliseconds")
local storage, board = require("storage"), require("board")
local Node = {}
Node.__index = Node
local levels = { debug = 1, info = 2, warn = 3, error = 4 }

function Node.new(settings, imei, mono, modem)
    assert(imei and #imei == 15 and imei:match("^%d+$"), "IMEI unavailable")
    local profile = board.check(board[settings.module])
    local platform = wire.sha(settings.url .. "\0" .. imei .. "\0" .. settings.module):sub(1, 16)
    local store = storage.open(settings.root or "/", platform)
    local self = setmetatable({
        settings = settings,
        imei = imei,
        platform = platform,
        mono = mono,
        modem = modem,
        store = store,
        logs = {},
        level = store:load("level") or "info",
        generation = 0,
        config = snapshot.empty(),
        owner = store:load("owner"),
    }, Node)
    assert(levels[self.level], "invalid log level")
    self.ports = {}
    if #profile.uarts > 0 then
        self.serial = require("ports")
        self.ports = self.serial.new(self, profile.uarts)
        self.serial.install(self, snapshot.restore(store:load("config")))
    end
    return self
end

function Node:time()
    if self.utc then
        return self.utc + (self.mono() - self.syncedAt)
    end
    return ms.unix(os.time())
end

function Node:log(level, source, message, detail)
    if levels[level] < levels[self.level] then
        return
    end
    local lines = self.logs
    if #lines == 48 then
        table.remove(lines, 1)
    end
    lines[#lines + 1] =
        { time_ms = self:time(), level = level, source = source, message = message, detail = detail }
    log[level](source, message, detail or "")
end

function Node:emit(kind, body, id)
    if not self.ws or not (self.online or kind == "hello" or kind == "heartbeat") then
        return false
    end
    local msg = {
        protocol_version = 6,
        message_id = id or wire.id(),
        platform_id = self.platform,
        node_id = self.node,
        session_epoch = self.epoch,
        sequence = self.seq + 1,
        created_at_ms = self:time(),
        [kind] = body,
    }
    local data = wire.encode("Envelope", msg)
    if #data > self.limit or not self.ws:queue(2, data) then
        return false
    end
    self.seq = msg.sequence
    return true
end

function Node:open(ws)
    self.ws, self.seq, self.received, self.limit = ws, 0, 0, 16384
    self.helloAt, self.nextBeat = self.mono(), self.mono() + 30000
    local h = self.modem()
    h.imei, h.model, h.software_version = self.imei, "YED-D700Tm", VERSION
    h.hostname, h.architecture = "D700Tm-" .. self.imei:sub(-6), self.settings.module
    h.supported_protocol_versions, h.last_applied_config_version = { 6 }, self.config.revision
    local enabled = #self.ports > 0
    h.log_level, h.supports_logs, h.supports_serial, h.supports_device_config =
        self.level, true, enabled, enabled
    h.supports_raw_telemetry, h.supports_status_reporting, h.supports_command_start_before =
        enabled, true, enabled
    h.supports_derived_output_types = enabled
    assert(self:emit("hello", h))
end

function Node:disconnect()
    self.ws, self.online, self.pending, self.node, self.epoch, self.sample = nil, false, false, nil, nil, nil
    self.beat, self.staged, self.waiting, self.skipped = nil, nil, nil, nil
    self.generation = self.generation + 1
    for _, p in ipairs(self.ports) do
        if p.debug then
            p:release(0, "disconnect")
        end
        if p.command and not p.command.started then
            self:finish(p.command, 7, "session closed")
            p.command = nil
        end
    end
end

function Node:capabilities()
    local channels = {}
    for i = 1, #self.ports do
        channels[i] =
            { path = "/dev/ttyS" .. i, display_name = "RS485-" .. i, available = true, rs485 = true }
    end
    local enabled = #channels > 0
    assert(self:emit("capability_report", {
        serial_ports = channels,
        supported_protocols = enabled and { 1, 2, 6 } or {},
        network_stack = "LuatOS",
        supports_serial_debug = enabled,
        supports_dtu = enabled,
        supports_derived_points = enabled,
        derived_function_level = enabled and 2 or 0,
    }))
end

function Node:heartbeat()
    local h = self.modem()
    local now = self.mono()
    h.uptime_sec, h.active_config_version = now:seconds(), self.config.revision
    h.managed_endpoint_count, h.managed_device_count = self.config.count, self.config.deviceCount
    h.outbox_records, h.outbox_bytes = self.store.count, self.store.size
    h.memory_used_bytes, h.log_level = math.floor(collectgarbage("count") * 1024), self.level
    h.nonce = self.seq + 1
    assert(self:emit("heartbeat", h))
    self.beat, self.nextBeat = { sent = now, nonce = h.nonce }, now + (self.online and 240000 or 30000)
end

function Node:activity(d, now)
    if not d.last then
        self.statusAt = 0
    end
    d.last, d.observed, d.reason = now, self:time(), nil
end

function Node:status(d)
    local active = d.last and self.mono() - d.last < (d.online_timeout_sec or 900) * 1000
    return {
        device_id = d.device_id,
        state = active and "connected" or "disconnected",
        reason = d.reason,
        last_activity_at_ms = d.observed,
    }
end

function Node:statuses()
    local devices = {}
    for _, d in pairs(self.config.devices) do
        devices[#devices + 1] = self:status(d)
        if #devices == 8 then
            self:emit("device_status_report", { devices = devices })
            devices = {}
        end
    end
    if #devices > 0 then
        self:emit("device_status_report", { devices = devices })
    end
    self.statusAt = self.mono() + 60000
end

function Node:report(d, frames, code)
    if self:time():seconds() < 1609459200 then
        return false
    end
    local r = {
        record_id = wire.id(),
        device_id = d.device_id,
        endpoint_id = d.endpoint_id,
        protocol = d.protocol,
        function_code = code,
        direction = "UP",
        observed_at_ms = self:time(),
        device_status = self:status(d),
        configuration_sha256 = self.config.sha256,
        raw_requests = frames.raw_requests,
        raw_payloads = frames.raw_payloads,
        raw_packet_ids = frames.raw_packet_ids,
    }
    local ok, stored = pcall(self.store.push, self.store, r)
    if not ok or not stored then
        self:log("error", "outbox", ok and "queue full" or "storage failure")
        return false
    end
    return true
end

local function transition(self, kind, x)
    assert(self.serial, "board UART mapping not configured")
    if kind == "config_begin" then
        self.staged = snapshot.begin(x, self.config)
    elseif kind == "config_item" then
        snapshot.item(self.staged, x)
    else
        local c, bytes = snapshot.finish(self.staged, x)
        self.staged = nil
        if c.revision ~= self.config.revision then
            self.serial.install(self, c, function()
                self.store:save("config", bytes)
            end)
        end
        self.statusAt = 0
        self:log("info", "config", "snapshot applied", tostring(c.revision))
        return {
            revision = c.revision,
            sha256 = c.sha256,
            endpoint_count = c.count,
            device_count = c.deviceCount,
        }
    end
end

function Node:configure(kind, x)
    if kind == "config_begin" then
        self.staged, self.skipped = nil, nil
    elseif self.skipped then
        return
    end
    local ok, applied = pcall(transition, self, kind, x)
    if not ok then
        local index = self.staged and self.staged.next or 0
        self.staged, self.skipped = nil, true
        local message = tostring(applied):sub(1, 96)
        self:log("warn", "config", "snapshot rejected", message)
        assert(self:emit("config_rejected", {
            revision = x.revision,
            code = "invalid_config",
            message = message,
            failed_item_index = index,
        }))
    elseif applied then
        assert(self:emit("config_applied", applied))
    end
end

-- 只有相关联的数据库时间样本参与控制。以收发两端时间的误差区间判断时钟是否跳变。
function Node:sampleTime(sent, db)
    local now, prev = self.mono(), self.sample
    local valid = sent and db and db > 0 and now >= sent and now - sent <= 2000
    if valid and prev then
        local margin = (now - prev.sent + 999) // 1000 + 2
        local delta = db - prev.db
        valid = delta <= now - prev.sent + margin and delta >= sent - prev.now - margin
    end
    if not valid then
        self.generation, self.sample = self.generation + 1, nil
        self.nextBeat = math.min(self.nextBeat, now + 5000)
        return
    end
    self.sample = { db = db, sent = sent, now = now }
end

function Node:permit(job)
    local s, now = self.sample, self.mono()
    if not (self.online and s and job.generation == self.generation and job.deadline) then
        return false
    end
    local elapsed = now - s.sent
    return elapsed >= 0 and elapsed < 330000 and job.deadline > s.db + elapsed + (elapsed + 998) // 999 + 2
end

function Node:finish(job, state, message, actual, missing)
    local result = {
        command_id = job.id,
        device_id = job.d.device_id,
        state = state,
        message = message,
        completed_at_ms = self:time(),
        actual_values = actual,
        write_ack_missing = missing,
    }
    self.store:record(job.slot, result, false)
    if job.started and job.fast and job.fast > 0 then
        job.d.fastUntil = self.mono() + job.fast * 1000
        job.d.fastInterval = math.max(job.fastInterval or 1, 1) * 1000
        job.d.due, job.d.publishAt = 0, 0
    end
    self.retryResults = 0
end

function Node:command(r)
    assert(#r.command_id == 16 and #r.device_id == 16, "command identity")
    local slot, prior = self.store:command(r.command_id)
    local d = self.config.devices[r.device_id]
    local function reject(reason)
        self:emit("command_result", {
            command_id = r.command_id,
            device_id = r.device_id,
            state = 7,
            message = reason,
            completed_at_ms = self:time(),
        }, r.command_id)
    end
    if prior then
        if prior.result.device_id ~= r.device_id then
            return reject("wrong device")
        end
        if prior.busy then
            self:emit("command_progress", { command_id = r.command_id, state = 2 })
        else
            self:emit("command_result", prior.result, r.command_id)
        end
        return
    end
    if not slot or not d or not d.enabled or not d.ep.enabled or r.external_io or r.node_io_channel then
        return reject("device or command unavailable")
    end
    local p = self.ports[snapshot.serial(d.ep.serial)]
    if p.command or (p.debug and p.debug.manual) then
        return reject("serial busy")
    end
    local ok, write = pcall(require("fieldbus").command, d, r)
    if not ok then
        return reject("invalid or unsupported write")
    end
    local job = {
        id = r.command_id,
        slot = slot,
        generation = self.generation,
        deadline = r.start_before_ms,
        d = d,
        write = write,
        timeout = math.min(15000, r.timeout_ms or 5000),
        fast = r.fast_read_duration_sec,
        fastInterval = r.fast_read_interval_sec,
    }
    if not self:permit(job) then
        return reject("expired or untrusted database time")
    end
    -- 先持久化不确定结果。写入与回读之间掉电时，恢复后只补报，绝不自动重发写入。
    local saved = pcall(self.store.record, self.store, slot, {
        command_id = r.command_id,
        device_id = d.device_id,
        state = 6,
        message = "write outcome unknown",
        write_ack_missing = true,
        completed_at_ms = self:time(),
    }, false)
    if not saved then
        return reject("command journal unavailable")
    end
    self.store.commands[slot].busy, p.command = true, job
    self:emit("command_progress", { command_id = job.id, state = 1, message = "accepted" })
end

function Node:queryLogs(r)
    local lines = {}
    for i = #self.logs, 1, -1 do
        local l = self.logs[i]
        if (not r.level or r.level == l.level) and (not r.source or r.source == l.source) then
            table.insert(lines, 1, l)
            if #lines >= (r.limit or 48) then
                break
            end
        end
    end
    self:emit("log_result", { request_id = r.request_id, success = true, lines = lines })
end

function Node:receive(data)
    local m = wire.decode("Envelope", data)
    local k = m.case
    assert(
        m.protocol_version == 6 and m.platform_id == self.platform and m.sequence and k,
        "invalid envelope"
    )
    local x = m[k]
    if not self.online and k == "hello_ack" then
        assert(
            x.negotiated_protocol_version == 6
                and (not self.serial or x.raw_telemetry)
                and #x.assigned_node_id == 16
                and m.node_id == x.assigned_node_id
                and x.session_epoch
                and x.session_epoch ~= "\0"
                and x.session_epoch == m.session_epoch
                and x.platform_time_ms > 0
                and m.sequence > 0
                and x.max_message_size >= 1024,
            "bad HelloAck"
        )
        assert(not self.owner or self.owner == m.node_id, "node binding changed")
        if not self.owner then
            self.store:save("owner", m.node_id)
            self.owner = m.node_id
        end
        self.limit = math.min(16384, x.max_message_size)
        self.node, self.epoch, self.received = m.node_id, m.session_epoch, m.sequence
        self.utc, self.syncedAt = x.platform_time_ms, self.mono()
        self.online, self.pending = true, false
        self.waiting, self.statusAt, self.retryResults, self.beat = nil, 0, 0, nil
        self:sampleTime(self.helloAt, x.database_time_ms)
        self:capabilities()
        self:heartbeat()
        self:log("info", "session", "approved")
        return
    end
    assert(m.sequence > self.received, "stale sequence")
    self.received = m.sequence
    if not self.online then
        if k == "enrollment_pending" then
            self.pending = true
            self:log("info", "session", "pending approval")
        elseif self.pending and k == "heartbeat_ack" and self.beat and self.beat.nonce == x.nonce then
            self.beat = nil
        else
            error("enrollment rejected")
        end
        return
    end
    assert(m.node_id == self.node and m.session_epoch == self.epoch, "stale session")
    if k == "heartbeat_ack" then
        if x.nonce or x.database_time_ms then
            local sent = self.beat and self.beat.nonce == x.nonce and self.beat.sent
            self:sampleTime(sent, x.database_time_ms)
            if sent then
                self.beat = nil
                if x.platform_time_ms and x.platform_time_ms > 0 then
                    self.utc, self.syncedAt = x.platform_time_ms, self.mono()
                end
            end
        end
        if x.request_capability_report then
            self:capabilities()
        end
        if x.request_device_status then
            self:statuses()
        end
    elseif k == "ping" then
        assert(self:emit("pong", x))
    elseif k == "config_begin" or k == "config_item" or k == "config_commit" then
        self:configure(k, x)
    elseif k == "telemetry_ack" then
        if self.waiting and self.waiting.id == (x.accepted_record_ids or {})[1] then
            self.store:ack(self.waiting.id)
            self.waiting = nil
        end
    elseif k == "command_request" then
        self:command(x)
    elseif k == "command_result_ack" then
        local slot, c = self.store:command(x.command_id)
        if c and c.sent and not c.ack then
            self.store:record(slot, c.result, true)
        end
    elseif k == "serial_debug_request" and self.serial then
        self.serial.debug(self, x)
    elseif k == "log_request" then
        self:queryLogs(x)
    elseif k == "log_level_request" then
        local ok = levels[x.level] and pcall(self.store.save, self.store, "level", x.level)
        if ok then
            self.level = x.level
        end
        self:emit(
            "log_level_result",
            { request_id = x.request_id, success = ok or false, level = self.level }
        )
    elseif k == "error" then
        self:log("warn", "session", "server rejected message", x.code)
    end
end

function Node:tick()
    local now = self.mono()
    for _, p in ipairs(self.ports) do
        p:tick(now)
    end
    if not self.ws then
        return
    end
    if not self.pending and not self.online then
        assert(now - self.helloAt < 30000, "hello timeout")
        return
    end
    assert(not self.beat or now - self.beat.sent < 25000, "heartbeat timeout")
    if now >= self.nextBeat and not self.beat then
        self:heartbeat()
    end
    if not self.online then
        return
    end
    if now >= self.statusAt then
        self:statuses()
    end
    if now >= self.retryResults then
        for _, c in pairs(self.store.commands) do
            if not c.ack and not c.busy then
                c.sent = self:emit("command_result", c.result, c.id)
            end
        end
        self.retryResults = now + 5000
    end
    if self.store.count > 0 and (not self.waiting or now >= self.waiting.retry) then
        local r = self.store:head()
        if self:emit("telemetry_batch", { records = { r } }, r.record_id) then
            self.waiting = { id = r.record_id, retry = now + 10000 }
        end
    end
end

return Node
