"""Run after clients/luatos/d700tm/build.py. No board or platform credentials needed."""

import base64
import hashlib
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from uuid import uuid4

from lupa.lua53 import LuaError, LuaRuntime
from websockets.sync.server import serve

BUILD = Path(__file__).resolve().parents[3] / "build/d700tm"
sys.path.insert(0, str(BUILD / "proto"))
import edge_pb2 as pb

NOW = 1735689600000
EPOCH = 0xF123456789ABCDEF
NODE = uuid4().bytes


def crc(data):
    c = 0xFFFF
    for b in data:
        c ^= b
        for _ in range(8):
            c = (c >> 1) ^ (0xA001 if c & 1 else 0)
    return c


def rtu(hex_text):
    data = bytes.fromhex(hex_text)
    return data + struct.pack("<H", crc(data))


def serial(n):
    return pb.SerialSettings(
        channel=f"/dev/ttyS{n}", baud_rate=9600, data_bits=8, stop_bits=1, parity="none", rs485=True
    )


def device(n, protocol=2):
    ep = pb.EndpointConfig(
        endpoint_id=uuid4().bytes, enabled=True, transport=2, mode=3, protocol=protocol, serial=serial(n)
    )
    d = pb.DeviceConfig(
        device_id=uuid4().bytes,
        endpoint_id=ep.endpoint_id,
        enabled=True,
        protocol=protocol,
        report_interval_sec=60,
        online_timeout_sec=120,
        modbus_slave_id=n,
        modbus_mode="RTU",
        modbus_max_quantity=125,
    )
    items = [pb.ConfigItem(kind=1, endpoint=ep), pb.ConfigItem(kind=2, device=d)]
    if protocol == 2:
        for address in [0, 1]:
            point = pb.ModbusRegisterConfig(
                device_id=d.device_id,
                element_id=f"P{address}",
                address=address,
                quantity=1,
                register_type="HOLDING_REGISTER",
                data_type="UINT16",
                byte_order="BIG_ENDIAN",
                scale=1.0,
                decimals=-1,
                writable=True,
            )
            items.append(pb.ConfigItem(kind=3, modbus_register=point))
    return items


class Edge(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=BUILD)
        self.addCleanup(tmp.cleanup)
        self.lua = LuaRuntime(encoding=None)
        self.g = self.lua.globals()
        self.g.scripts = (BUILD / "LuaTools").as_posix().encode()
        self.g.root = Path(tmp.name).as_posix().encode() + b"/"
        self.g.rand = os.urandom
        self.g.sha = lambda s: hashlib.sha256(s).hexdigest().encode()
        self.g.sha1 = lambda s: hashlib.sha1(s).hexdigest().encode()
        self.g.b64 = base64.b64encode
        self.run_lua = self.lua.execute
        for f in (BUILD / "LuaTools").glob("*.lua"):
            self.lua.compile(f.read_bytes(), name=f.name)
        self.run_lua(b"""
            package.path=scripts.."/?.lua;"..package.path
            VERSION="001.000.000"
            crypto={trng=rand,sha256=sha,sha1=sha1,base64_encode=b64}
            now=0
            local function nothing() end
            log={debug=nothing,info=nothing,warn=nothing,error=nothing}
            sys={publish=nothing}
            rx,tx,pins={},{},{}
            uart={NONE=0,EVEN=2,ODD=1,LSB=0,close=nothing,on=nothing,
              setup=function(id,baud,bits,stop,parity,order,size,pin)
                if fail==id then fail=nil return -1 end
                pins[id]=pin or -1
                return 0
              end,
              read=function(id) local s=rx[id] rx[id]="" return s or "" end,
              write=function(id,s) table.insert(tx,{id,s}) return #s end}
            received={}
            socket={create=function() return {} end,config=function() return true end,
              linkup=function() return true,true end,connect=function() return true,true end,
              close=nothing,release=nothing,wait=function() return true,false end,
              tx=function(_,data) table.insert(received,data) return true,false,true end,
              read=function() local s=incoming incoming=nil return true,s or "" end}
            ws={queue=function(_,op,data) assert(op==2) table.insert(out,data) return true end}
            function boot()
                node=require("edgenode").new({url="ws://lab/edge/v1/connect",root=root,module="Air780EPM"},
                    "490154203237518",function() return require("milliseconds").new(0,now) end,
                    function() return {signal_rssi_dbm=-83, mobile_connected=true} end)
            end
            boot()
        """)
        self.start()

    def start(self):
        self.seq = 0
        self.run_lua(b"out={} node:open(ws)")
        h = self.take("hello")
        self.platform = h.platform_id
        self.assertEqual(
            (h.protocol_version, h.hello.signal_rssi_dbm, list(h.hello.supported_protocol_versions)),
            (6, -83, [6]),
        )
        self.assertTrue(h.hello.supports_raw_telemetry)
        return h

    def take(self, kind):
        for i in range(1, len(self.g.out) + 1):
            msg = pb.Envelope.FromString(self.g.out[i])
            if msg.WhichOneof("payload") == kind:
                self.run_lua(f"table.remove(out,{i})".encode())
                return msg
        self.fail(f"missing {kind}")

    def send(self, kind, payload, **overrides):
        self.seq += 1
        fields = {
            "protocol_version": 6,
            "platform_id": self.platform,
            "node_id": NODE,
            "session_epoch": EPOCH,
            "sequence": self.seq,
            "message_id": uuid4().bytes,
            "created_at_ms": NOW + self.g.now,
        }
        fields.update(overrides)
        self.g.message = pb.Envelope(**fields, **{kind: payload}).SerializeToString()
        self.run_lua(b"node:receive(message)")

    def approve(self):
        self.seq = 0
        self.send(
            "hello_ack",
            pb.HelloAck(
                assigned_node_id=NODE,
                session_epoch=EPOCH,
                negotiated_protocol_version=6,
                raw_telemetry=True,
                max_message_size=16384,
                platform_time_ms=NOW + self.g.now,
                database_time_ms=NOW + self.g.now,
            ),
        )
        cap = self.take("capability_report")
        self.assertEqual(cap.session_epoch, EPOCH)
        self.assertEqual(
            [s.path for s in cap.capability_report.serial_ports], [f"/dev/ttyS{i}" for i in (1, 2, 3)]
        )
        beat = self.take("heartbeat").heartbeat
        self.send("heartbeat_ack", pb.HeartbeatAck(nonce=beat.nonce, database_time_ms=NOW + self.g.now))

    def config(self, items, revision=1, corrupt=False, reject=False):
        hashes = []
        for i, item in enumerate(items):
            item.index, item.revision, item.sha256 = i, revision, b""
            item.sha256 = hashlib.sha256(item.SerializeToString(deterministic=True)).digest()
            hashes.append(item.sha256)
        digest = hashlib.sha256(b"".join(hashes)).digest()
        self.send("config_begin", pb.ConfigBegin(revision=revision, item_count=len(items), sha256=digest))
        if corrupt:
            items[0].endpoint.name = "changed"
        for item in items:
            self.send("config_item", item)
        self.send("config_commit", pb.ConfigCommit(revision=revision, sha256=digest))
        if reject:
            self.assertEqual(self.take("config_rejected").config_rejected.revision, revision)
        else:
            applied = self.take("config_applied").config_applied
            self.assertEqual((applied.revision, applied.sha256), (revision, digest))
        return digest

    def tick(self, delta=25, port=1, data=None):
        self.g.now += delta
        if data is not None:
            self.g.rx[port] = data
        self.run_lua(b"node:tick()")

    def test_pending_and_stale(self):
        self.send("enrollment_pending", pb.EnrollmentStatus(code="pending"), session_epoch=777)
        self.tick(30001)
        heartbeat = self.take("heartbeat")
        self.assertFalse(heartbeat.node_id or heartbeat.session_epoch)
        self.send("heartbeat_ack", pb.HeartbeatAck(nonce=heartbeat.heartbeat.nonce), session_epoch=777)
        self.approve()
        self.send("ping", pb.Ping(nonce=1234))
        self.assertEqual(self.take("pong").pong.nonce, 1234)
        with self.assertRaises(LuaError):
            self.send("ping", pb.Ping(), session_epoch=3)
        with self.assertRaises(LuaError):
            self.send("ping", pb.Ping(), sequence=1)

    def test_snapshot_atomic_and_raw_replay(self):
        self.approve()
        configs = device(1) + device(2) + device(3)
        digest = self.config(configs)
        self.assertEqual([self.g.pins[i] for i in (1, 2, 3)], [25, -1, -1])
        self.config(device(1), 2, corrupt=True, reject=True)
        self.config(device(1) + device(1), 2, reject=True)
        self.g.fail = 2
        self.config(device(2), 2, reject=True)
        self.tick()
        self.assertEqual(len(self.g.tx), 3)
        self.assertEqual(self.g.tx[1][2], rtu("010300000002"))
        response = rtu("01030400010002")
        self.tick(data=response[:3])
        self.tick(data=response[3:])
        msg = self.take("telemetry_batch").telemetry_batch.records[0]
        self.assertEqual(
            (msg.raw_requests[0], msg.raw_payloads[0], msg.configuration_sha256),
            (rtu("010300000002"), response, digest),
        )
        self.assertFalse(msg.values)
        self.tick(port=2, data=rtu("02030400010002")[:-1] + b"\x00")
        self.assertEqual(self.g.node.store.count, 1)
        self.run_lua(b"node:disconnect() boot()")
        self.assertEqual(self.start().hello.last_applied_config_version, 1)
        self.approve()
        self.tick()
        self.assertEqual(self.take("telemetry_batch").telemetry_batch.records[0], msg)
        self.send("telemetry_ack", pb.TelemetryAck(accepted_record_ids=[uuid4().bytes]))
        self.assertEqual(self.g.node.store.count, 1)
        self.send("telemetry_ack", pb.TelemetryAck(accepted_record_ids=[msg.record_id]))
        self.assertEqual(self.g.node.store.count, 0)
        self.config([], 2)
        self.run_lua(b"boot()")
        self.assertEqual(self.start().hello.last_applied_config_version, 2)

    def test_millisecond_revision(self):
        self.approve()
        self.config(device(1), NOW + 909)
        self.config(device(2), NOW + 908, reject=True)
        self.config(device(3), NOW + 909, reject=True)
        self.config(device(2), NOW + 910)
        self.run_lua(b"node:disconnect() boot()")
        self.assertEqual(self.start().hello.last_applied_config_version, NOW + 910)

    def request(self):
        self.approve()
        cfg = device(1)
        self.config(cfg)
        return pb.CommandRequest(
            command_id=uuid4().bytes,
            device_id=cfg[1].device.device_id,
            start_before_ms=NOW + 3000,
            timeout_ms=5000,
            readback_count=1,
            values=[pb.CommandValue(element_id="P0", expected=pb.ScalarValue(kind=5, string_value="123"))],
        )

    def test_write_and_readback(self):
        r = self.request()
        self.send("command_request", r)
        self.tick()
        self.assertEqual(self.g.tx[1][2], rtu("01060000007b"))
        self.send("command_request", r)
        self.tick(data=self.g.tx[1][2])
        self.tick()
        self.assertEqual(self.g.tx[2][2], rtu("010300000001"))
        self.tick(data=rtu("010302007b"))
        m = self.take("command_result")
        self.assertEqual(m.command_result.state, 3)
        self.assertEqual(m.command_result.actual_values[0].value.unsigned_value, 123)
        self.send("command_result_ack", pb.CommandResultAck(command_id=r.command_id))
        self.run_lua(b"node:disconnect() boot()")
        self.start()
        self.approve()
        self.send("command_request", r)
        replay = self.take("command_result")
        self.assertEqual(replay.command_result, m.command_result)
        self.assertEqual(replay.message_id, m.message_id)
        self.assertEqual(len(self.g.tx), 2)

    def test_multiple_coils_mismatch_and_timeout(self):
        self.approve()
        cfg = device(1)
        for item in cfg[2:]:
            item.modbus_register.register_type = "COIL"
            item.modbus_register.data_type = "BOOL"
        self.config(cfg)
        r = pb.CommandRequest(
            command_id=uuid4().bytes,
            device_id=cfg[1].device.device_id,
            start_before_ms=NOW + 10000,
            timeout_ms=5000,
            values=[
                pb.CommandValue(element_id=f"P{i}", expected=pb.ScalarValue(kind=5, string_value=str(i)))
                for i in (0, 1)
            ],
        )
        self.send("command_request", r)
        self.tick()
        self.assertEqual(self.g.tx[1][2], rtu("010f000000020102"))
        self.tick(data=rtu("010f00000002"))
        self.tick()
        self.tick(data=rtu("01010101"))
        result = self.take("command_result").command_result
        self.assertEqual(result.state, 4)
        self.assertEqual([v.value.bool_value for v in result.actual_values], [True, False])
        self.send("command_result_ack", pb.CommandResultAck(command_id=r.command_id))
        r.command_id = uuid4().bytes
        self.send("command_request", r)
        self.tick()
        self.tick(5001)
        self.assertTrue(self.take("command_result").command_result.write_ack_missing)
        self.assertEqual(len(self.g.tx), 3)

    def test_storage_limit_and_failure(self):
        self.approve()
        self.config(device(1))
        self.run_lua(b"rename=os.rename os.rename=function() return nil,'write failed' end")
        self.config(device(2), 2, reject=True)
        self.run_lua(b"os.rename=rename boot()")
        self.assertEqual(self.start().hello.last_applied_config_version, 1)
        self.run_lua(b"""
            local w=require('wire')
            for i=1,64 do assert(node.store:push({record_id=w.id()})) end
            assert(not node.store:push({record_id=w.id()}))
            local head=node.store:head()
            boot()
            assert(node.store:head().record_id==head.record_id)
        """)

    def test_logs(self):
        self.approve()
        self.send("log_level_request", pb.LogLevelRequest(request_id=uuid4().bytes, level="warn"))
        self.assertTrue(self.take("log_level_result").log_level_result.success)
        self.run_lua(b"node:log('warn','serial','bad CRC')")
        self.send("log_request", pb.LogRequest(request_id=uuid4().bytes, source="serial", limit=1))
        self.assertEqual(self.take("log_result").log_result.lines[0].message, "bad CRC")
        self.run_lua(b"boot()")
        self.assertEqual(self.g.node.level, b"warn")

    def test_y100e_unconfirmed_board(self):
        self.run_lua(b"""
            local profile=require("board").Y100E
            assert(#profile.uarts == 0 and not profile.led and not profile.watchdog and not profile.io_mv)
            node=require("edgenode").new({url="wss://lab/edge/v1/connect",root=root,module="Y100E"},
                  "490154203237518",function() return require("milliseconds").new(0,now) end,function() return {} end)
            out={} node:open(ws)
        """)
        h = self.take("hello")
        self.platform = h.platform_id
        self.assertEqual(h.hello.architecture, "Y100E")
        self.assertFalse(h.hello.supports_serial or h.hello.supports_device_config)
        self.send(
            "hello_ack",
            pb.HelloAck(
                assigned_node_id=NODE,
                session_epoch=EPOCH,
                negotiated_protocol_version=6,
                max_message_size=16384,
                platform_time_ms=NOW,
            ),
        )
        cap = self.take("capability_report").capability_report
        self.assertFalse(cap.serial_ports or cap.supports_dtu or cap.supports_serial_debug)
        self.config(device(1), reject=True)
        self.tick()
        self.assertFalse(len(self.g.tx))

    def test_y100e_main_and_tls(self):
        # 在无 GPIO、无 pm 库的宿主上运行入口，确保旧版启动不触碰新版硬件。
        self.run_lua(b"""
          local tasks={}
          package.loaded.sys=sys
          sys.taskInit=function(fn) tasks[#tasks+1]=coroutine.create(fn) end
          sys.waitUntil=coroutine.yield
          sys.run=function()
            assert(coroutine.resume(tasks[1]))
            assert(coroutine.resume(tasks[2]))
          end
          rtos={bsp=function() return "stub" end,version=function() return "test" end}
          mcu={ticks2=function() return 0,now end}
          mobile={imei=function() return "490154203237518" end, status=function() return 1 end,
              rssi=function() return -69 end,csq=function() return 12 end,iccid=function() return "123" end,
              apn=function() return "carrier" end}
          socket.localIP=function() return "10.1.2.3" end
          package.loaded.settings={module="Y100E",url="wss://test/edge/v1/connect",
              ca="CA",root=root}
          socket.config=function(_,_,_,tls,_,_,_,ca) verified=tls and ca=="CA" return true end
          assert(loadfile(scripts.."/main.lua"))()
          assert(verified==true and not next(pins))
          assert(received[1]:find("GET /edge/v1/connect",1,true))
        """)

    def test_mapping_requires_configured_port(self):
        self.run_lua(b"""
          local board=require("board")
          assert(not pcall(board.check,{uarts={{uart=1},{uart=1}}}))
          assert(not pcall(board.check,{uarts={{uart=1,en=2,rx=0}},led=2}))
          board.Y100E.uarts={{uart=2}}
          node=require("edgenode").new({module="Y100E",url="ws://test/edge/v1/connect",root=root},
              "490154203237518",function() return require("milliseconds").new(0,now) end,
              function() return {signal_rssi_dbm=-83} end)
        """)
        self.start()
        self.send(
            "hello_ack",
            pb.HelloAck(
                assigned_node_id=NODE,
                session_epoch=EPOCH,
                negotiated_protocol_version=6,
                max_message_size=16384,
                platform_time_ms=NOW,
                raw_telemetry=True,
            ),
        )
        self.assertEqual(len(self.take("capability_report").capability_report.serial_ports), 1)
        self.config(device(2), reject=True)
        self.config(device(1), 2)
        self.tick()
        self.assertEqual(self.g.tx[1][1], 2)

    def test_socket_async(self):
        self.run_lua(b"""
            socket.LINK,socket.ON_LINE,socket.EVENT,socket.CLOSED=1,2,3,4
            socket.create=function(_,fn) cb=fn return {} end
            socket.linkup=function() return true,false end
            socket.connect=function() return true,false end
            local t=require("transport").tcp("test",1,nil,0)
            assert(not t:step(0))
            cb({},socket.LINK,0)
            assert(not t:step(1))
            cb({},socket.ON_LINE,0)
            assert(t:step(2))
            assert(t:receive() == "")
            incoming="ok"
            cb({},socket.EVENT,0)
            assert(t:receive()=="ok")
            t:close()
            cb({},socket.ON_LINE,0)
            assert(t.dead and not t.ctrl)
        """)

    def test_crash_before_readback(self):
        r = self.request()
        self.send("command_request", r)
        self.tick()
        self.run_lua(b"boot()")
        self.start()
        self.approve()
        self.send("command_request", r)
        self.assertTrue(self.take("command_result").command_result.write_ack_missing)
        self.assertEqual(len(self.g.tx), 1)

    def test_deadline_and_nonce(self):
        r = self.request()
        self.send("command_request", r)
        self.tick(3100)
        self.assertEqual(self.take("command_result").command_result.state, 7)
        self.send("heartbeat_ack", pb.HeartbeatAck(nonce=555, database_time_ms=NOW))
        r.command_id, r.start_before_ms = uuid4().bytes, NOW + 20000
        self.send("command_request", r)
        self.assertEqual(self.take("command_result").command_result.state, 7)
        self.assertTrue(all(self.g.tx[i][2][1] == 3 for i in range(1, len(self.g.tx) + 1)))

    def test_manual_debug_and_restore(self):
        self.approve()
        self.config(device(1))
        r = pb.SerialDebugRequest(session_id=uuid4().bytes, settings=serial(1))

        def action(seq, name, data=b""):
            r.action, r.request_sequence, r.data = name, seq, data
            self.send("serial_debug_request", r)

        action(1, "open")
        action(2, "manual")
        self.tick()
        action(3, "write", b"\x00\xff")
        action(3, "write", b"duplicate")
        self.tick(data=b"reply")
        self.assertEqual(len(self.g.tx), 1)
        events = [self.take("serial_debug_event").serial_debug_event for _ in range(5)]
        self.assertEqual([e.sequence for e in events], [1, 2, 3, 4, 5])
        self.assertEqual(events[-1].data, b"reply")
        self.tick(61000)
        self.tick()
        self.assertEqual(self.g.tx[2][2], rtu("010300000002"))
        self.assertEqual(self.take("serial_debug_event").serial_debug_event.kind, "closed")

    def test_dtu(self):
        self.approve()
        self.config(
            [
                pb.ConfigItem(
                    kind=9,
                    dtu=pb.DtuConfig(
                        channel_id=uuid4().bytes,
                        enabled=True,
                        south_mode=3,
                        serial=serial(2),
                        north_host="example.org",
                        north_port=5010,
                        registration=b"REG",
                        heartbeat=b"HB",
                        heartbeat_interval_sec=10,
                        serial_frame_ms=30,
                    ),
                )
            ]
        )
        self.tick(port=2, data=b"A")
        self.tick(port=2, data=b"B")
        self.tick(40)
        self.assertEqual([self.g.received[i] for i in (1, 2)], [b"REG", b"AB"])
        self.g.incoming = b"down"
        self.run_lua(b"node.ports[2].dtu.conn.ready=true")
        self.tick(10000)
        self.assertEqual(self.g.received[3], b"HB")
        self.assertEqual(self.g.tx[1][2], b"down")

    def test_dlt645_continuation(self):
        self.approve()
        cfg = device(3, 6)
        d = cfg[1].device
        d.device_code, d.industrial.dlt645_version = "123456789012", 2007
        cfg.append(
            pb.ConfigItem(
                kind=8,
                industrial_point=pb.IndustrialPointConfig(
                    device_id=d.device_id,
                    element_id="energy",
                    identifier="00010000",
                    length=4,
                    data_type="BCD",
                ),
            )
        )
        self.config(cfg)

        def frame(control, data):
            raw = (
                bytes.fromhex("6812907856341268")
                + bytes([control, len(data) + 4])
                + bytes.fromhex("33333433")
            )
            raw += bytes((b + 51) & 255 for b in data)
            return raw + bytes([sum(raw) & 255, 22])

        self.tick()
        self.assertEqual(self.g.tx[1][2], frame(17, b""))
        self.tick(port=3, data=frame(0xB1, b"\x12\x34"))
        self.tick()
        self.assertEqual(self.g.tx[2][2], frame(18, b"\x01"))
        self.tick(port=3, data=frame(0x92, b"\x56\x78\x01"))
        self.assertEqual(len(self.take("telemetry_batch").telemetry_batch.records[0].raw_requests), 2)

    def test_sl651(self):
        self.approve()
        cfg = device(2, 1)
        cfg[1].device.device_code = "1234567890"
        cfg[1].device.sl651_response_mode = 2
        self.config(cfg)
        s = bytes.fromhex("7e7e011234567890123432000802000125010101010103")
        s += struct.pack(">H", crc(s))
        self.tick(port=2, data=s)
        record = self.take("telemetry_batch").telemetry_batch.records[0]
        self.assertEqual(list(record.raw_requests), [b""])
        self.assertEqual(record.raw_payloads[0], s)
        ack = self.g.tx[1][2]
        self.assertEqual(ack[:8], bytes.fromhex("7e7e123456789001"))
        self.assertEqual(crc(ack[:-2]), int.from_bytes(ack[-2:], "big"))
        self.tick(port=2, data=s)
        self.assertEqual(self.g.node.store.count, 1)
        self.assertEqual(len(self.g.tx), 2)

    def test_meter_write_signed_bcd(self):
        self.approve()
        cfg = device(1, 6)
        d = cfg[1].device
        d.device_code, d.industrial.dlt645_version = "123456789012", 1997
        d.industrial.dlt645_write_password = bytes.fromhex("00010203")
        cfg.append(
            pb.ConfigItem(
                kind=8,
                industrial_point=pb.IndustrialPointConfig(
                    device_id=d.device_id,
                    element_id="setting",
                    identifier="1234",
                    writable=True,
                    length=3,
                    digits=2,
                    data_type="BCD_SIGNED",
                ),
            )
        )
        self.config(cfg)
        self.send(
            "command_request",
            pb.CommandRequest(
                command_id=uuid4().bytes,
                device_id=d.device_id,
                start_before_ms=NOW + 3000,
                values=[
                    pb.CommandValue(
                        element_id="setting", expected=pb.ScalarValue(kind=5, string_value="-13.25")
                    )
                ],
            ),
        )

        def meter(control, data):
            payload = bytes.fromhex("6812907856341268") + bytes([control, len(data)])
            payload += bytes((x + 51) & 255 for x in data)
            return payload + bytes([sum(payload) & 255, 22])

        self.tick()
        self.assertEqual(self.g.tx[1][2], meter(4, bytes.fromhex("341200010203251380")))
        self.tick(data=meter(0x84, b""))
        self.tick()
        self.assertEqual(self.g.tx[2][2], meter(1, bytes.fromhex("3412")))
        self.tick(data=meter(0x81, bytes.fromhex("3412251380")))
        result = self.take("command_result").command_result
        self.assertEqual(result.state, 3)
        self.assertEqual(result.actual_values[0].value.decimal_value, "-13.25")

    def test_websocket_loopback(self):
        # 仅以本地 TCP 代替 LuatOS socket。HTTP 升级、分片、掩码和会话都走实际 Lua。
        done = threading.Event()
        completed = threading.Event()
        errors = []

        def server(ws):
            try:
                self.assertEqual(ws.request.path, "/edge/v1/connect")
                h = pb.Envelope.FromString(ws.recv(timeout=3))
                self.assertEqual(h.hello.imei, "490154203237518")
                env = pb.Envelope(
                    protocol_version=6,
                    sequence=1,
                    node_id=NODE,
                    session_epoch=EPOCH,
                    platform_id=h.platform_id,
                    hello_ack=pb.HelloAck(
                        assigned_node_id=NODE,
                        session_epoch=EPOCH,
                        raw_telemetry=True,
                        max_message_size=16384,
                        negotiated_protocol_version=6,
                        database_time_ms=NOW,
                        platform_time_ms=NOW,
                    ),
                )
                wire = env.SerializeToString()
                ws.send([wire[:8], wire[8:]])
                probe = ws.ping(b"gateway")
                self.assertTrue(pb.Envelope.FromString(ws.recv(timeout=3)).HasField("capability_report"))
                self.assertTrue(pb.Envelope.FromString(ws.recv(timeout=3)).heartbeat.nonce)
                self.assertTrue(probe.wait(2))
            except BaseException as exc:  # noqa: BLE001 - 在测试主线程重新抛出服务线程的异常。
                errors.append(exc)
            finally:
                done.set()
                completed.wait(2)

        with serve(server, "127.0.0.1", 0, compression=None, close_timeout=0.5) as srv:
            worker = threading.Thread(target=srv.serve_forever, daemon=True)
            worker.start()
            with socket.create_connection(srv.socket.getsockname(), timeout=2) as cli:
                cli.settimeout(0.01)
                self.g.transmit = cli.sendall

                def read():
                    try:
                        return cli.recv(1024)
                    except TimeoutError:
                        return b""

                self.g.read = read
                self.run_lua(b"""
                    node:disconnect()
                    socket.tx=function(_,data) transmit(data) return true,false,true end
                    socket.read=function() return true,read() end
                    socket.wait=function() return true,true end
                    conn=require("transport").connect(node.settings,0)
                    function loop()
                        conn:step(now,function() node:open(conn) end,function(s) node:receive(s) end)
                        node:tick()
                    end
                """)
                deadline = time.monotonic() + 4
                while not done.is_set() and time.monotonic() < deadline:
                    self.g.loop()
                completed.set()
                self.assertTrue(done.is_set(), "websocket server timed out")
                if errors:
                    raise errors[0]
            srv.shutdown()
            worker.join(2)

    def test_websocket(self):
        self.run_lua(b"""
            conn=require("transport").connect({url="ws://host:81/edge/v1/connect"},0)
            function parse(s)
                conn:parse(s,function() up=true end,function(data) got=data end)
            end
        """)
        request = self.g.conn.out[1]
        key = request.split(b"Sec-WebSocket-Key: ")[1].split(b"\r\n")[0]
        accept = base64.b64encode(hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
        header = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
        header += b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n"
        for b in header + b"\x02\x02ab\x89\x02hi\x80\x02cd":
            self.g.parse(bytes([b]))
        self.assertEqual(self.g.got, b"abcd")
        response = self.g.conn.out[2]
        self.assertEqual(response[:2], b"\x8a\x82")
        self.assertEqual(bytes(a ^ b for a, b in zip(response[2:4], response[6:])), b"hi")
        for bad in [b"\x82\x7e\x40\x01", b"\x81\x01x", b"\x82\x80"]:
            with self.assertRaises(LuaError):
                self.g.parse(bad)


class SmallLua(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("LUA32"), "set LUA32 to a Lua 5.3 LUA_32BITS executable")
    def test_millisecond_revision(self):
        digest = hashlib.sha256(b"").digest()
        begin = pb.ConfigBegin(revision=NOW + 987, sha256=digest)
        commit = pb.ConfigCommit(revision=begin.revision, sha256=digest)
        script = r"""
            local wire, snapshot = require("wire"), require("snapshot")
            crypto={sha256=function(data) assert(data=="") return arg[3] end}
            local staged=snapshot.begin(wire.decode("ConfigBegin",wire.unhex(arg[1])),snapshot.empty())
            local cfg,bytes=snapshot.finish(staged,wire.decode("ConfigCommit",wire.unhex(arg[2])))
            local restored=snapshot.restore(bytes)
            assert(restored.revision==cfg.revision and tostring(restored.revision)=="1735689600987")
            local encoded=wire.encode("Heartbeat",{active_config_version=restored.revision})
            print((encoded:gsub(".",function(c) return ("%02x"):format(c:byte()) end)))
        """
        output = subprocess.check_output(
            [
                os.environ["LUA32"],
                "-",
                begin.SerializeToString().hex(),
                commit.SerializeToString().hex(),
                digest.hex(),
            ],
            input=script,
            cwd=BUILD / "LuaTools",
            text=True,
        )
        self.assertEqual(pb.Heartbeat.FromString(bytes.fromhex(output)).active_config_version, begin.revision)

    @unittest.skipUnless(os.environ.get("LUA32"), "set LUA32 to a Lua 5.3 LUA_32BITS executable")
    def test_clock_epoch_and_ping(self):
        message = pb.Envelope(
            protocol_version=6,
            sequence=1,
            platform_id=NODE,
            node_id=NODE,
            session_epoch=EPOCH,
            created_at_ms=NOW + 987,
            ping=pb.Ping(nonce=2**64 - 1),
        )
        script = r"""
            local ms=require('milliseconds')
            local wire=require('wire')
            assert(math.maxinteger==2147483647 and string.packsize('n')==4)
            local env=wire.decode("Envelope",wire.unhex(arg[1]))
            local time=env.created_at_ms
            assert(time:seconds()==1735689600 and time[2]%1000 == 987)
            local now=ms.new(5000,999999)
            assert(now+1>now and now+330000-now==330000 and now>0)
            assert(not (now+330000<now+330000))
            assert(time+13-ms.unix(1735689601)==0)
            local gate=setmetatable({generation=0,online=true,mono=function() return now end},
                require("edgenode"))
            gate:sampleTime(now,time)
            assert(gate:permit({generation=0,deadline=time+3000}))
            now=now+3000
            assert(not gate:permit({generation=0,deadline=time+3000}))
            local bus=require("fieldbus")
            local d={protocol=2,modbus_mode="RTU",modbus_slave_id=1,points={
                {register_type="HOLDING_REGISTER",address=0,quantity=2}}}
            bus.plan(d)
            assert(d.polls[1].tx==wire.unhex("010300000002c40b"))
            assert(bus.reply(d,d.polls[1],wire.unhex("010304000100022a32")))
            env.created_at_ms=time+37
            local encoded=wire.encode("Envelope",env)
            print((encoded:gsub(".",function(c) return ("%02x"):format(c:byte()) end)))
        """
        with tempfile.TemporaryDirectory(dir=BUILD) as temp:
            path = Path(temp) / "test.lua"
            path.write_text(script, encoding="ascii")
            output = subprocess.check_output(
                [os.environ["LUA32"], str(path), message.SerializeToString().hex()],
                cwd=BUILD / "LuaTools",
                text=True,
            )
        message.created_at_ms += 37
        self.assertEqual(pb.Envelope.FromString(bytes.fromhex(output.strip())), message)


if __name__ == "__main__":
    unittest.main()
