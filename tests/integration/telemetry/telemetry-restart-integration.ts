// 服务重启前后设备状态一致：最新值、在线时间、存储锚点与派生期限都从库恢复，历史不重不漏。
// 先强制结束进程，再正常停机，各验证一遍。夹具为本测试独占，重启后的进程登记回夹具状态以便清理。
import assert from 'node:assert/strict';
import { once } from 'node:events';
import net from 'node:net';
import { basename, dirname, join } from 'node:path';
import { type HistoryFrame, historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import {
    apiBase,
    databaseUrl,
    fixtureDirectory,
} from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const engine = Bun.env.IOT_TEST_ENGINE;
assert(engine, 'IOT_TEST_ENGINE is required; run through CTest');
const executable = join(fixtureDirectory, basename(engine));
const fixtureState = join(dirname(fixtureDirectory), 'state.cmake');
const db = new Bun.SQL(databaseUrl);
const tag = `restart-${crypto.randomUUID()}`;
const token = await issueAccessToken(db, ADMIN_USER_ID);
const counterPoint = crypto.randomUUID();
const doubledPoint = crypto.randomUUID();
const levelPoint = crypto.randomUUID();
const rainPoint = crypto.randomUUID();
// 存储间隔覆盖整个重启过程，验证重连后的第一轮采集仍沿用原锚点。
const kIntervalMs = 30000;
const kOnlineMs = 30000;
const kDerivedAgeMs = 5000;

async function request(method: string, path: string, body?: unknown) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    const text = await response.text();
    assert.equal(response.status, 200, `${method} ${path}: ${text}`);
    const result = JSON.parse(text);
    assert.equal(result.code, 0, `${method} ${path}: ${text}`);
    return result.data;
}

async function createProtocol(protocol: string, suffix: string, config: unknown): Promise<string> {
    const name = `${tag}-${suffix}`;
    await request('POST', '/v1/protocols', { protocol, name, enabled: true, config });
    return (await db`SELECT id FROM protocol_config WHERE name=${name}`)[0].id;
}

async function createLink(protocol: string, endpoint: unknown): Promise<string> {
    const name = `${tag}-${protocol}`;
    await request('POST', '/v1/links', {
        name,
        protocol,
        execution: 'collector',
        status: 'enabled',
        endpoint,
    });
    return (await db`SELECT id FROM link WHERE name=${name}`)[0].id;
}

async function createDevice(suffix: string, settings: Record<string, unknown>): Promise<string> {
    const name = `${tag}-${suffix}`;
    await request('POST', '/v1/devices', {
        name,
        status: 'enabled',
        online_timeout: kOnlineMs / 1000,
        remote_control: true,
        timezone: '+00:00',
        ...settings,
    });
    return (await db`SELECT id FROM device WHERE name=${name}`)[0].id;
}

type View = {
    reportTime?: string;
    runtimeState: string;
    points: Record<string, { value: string; quality: string }>;
};
async function view(device: string): Promise<View> {
    const item = await request('GET', `/v1/devices/${device}`);
    return {
        reportTime: item.reportTime,
        runtimeState: item.runtimeState,
        points: Object.fromEntries(
            item.elements.map((element: { id: string; value: string; quality: string }) => [
                element.id,
                { value: element.value, quality: element.quality },
            ])
        ),
    };
}

// 每个从站的取值逐次加一；静默的从站不应答。
const plain = 1;
const spaced = 2;
const timed = 3;
const served = new Map<number, number[]>([
    [plain, []],
    [spaced, []],
    [timed, []],
]);
const silent = new Set<number>();
const modbus = Bun.listen<{ buffer: Buffer }>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(socket) {
            socket.data = { buffer: Buffer.alloc(0) };
        },
        data(socket, input) {
            socket.data.buffer = Buffer.concat([socket.data.buffer, input]);
            while (socket.data.buffer.length >= 12) {
                const query = socket.data.buffer.subarray(0, 12);
                socket.data.buffer = socket.data.buffer.subarray(12);
                const values = served.get(query[6]);
                assert(values, `unexpected Modbus slave ${query[6]}`);
                if (silent.has(query[6])) continue;
                values.push(values.length + 1);
                const reply = Buffer.from([...query.subarray(0, 4), 0, 5, query[6], 3, 2, 0, 0]);
                reply.writeUInt16BE(values.length, 9);
                socket.write(reply);
            }
        },
        error() {},
        close() {},
    },
});

function bcdTime(at: number, parts: number) {
    const digits = new Date(at).toISOString().replace(/\D/g, '').slice(2, 14);
    return Buffer.from(digits, 'hex').subarray(0, parts);
}
const levelField = (value: string) => Buffer.from(`3912${value}`, 'hex');
const rainField = (value: string) => Buffer.from(`2610${value}`, 'hex');
function stationFrame(code: number, sequence: number, observedAt: number, field: Buffer) {
    const address = Buffer.from([0, 0, 0, 0, code]);
    const body = Buffer.concat([
        Buffer.from([0, sequence]),
        bcdTime(Date.now(), 6),
        Buffer.from([0xf1, 0xf1]),
        address,
        Buffer.from([0x49, 0xf0, 0xf0]),
        bcdTime(observedAt, 5),
        field,
    ]);
    const bytes = Buffer.concat([
        Buffer.from([0x7e, 0x7e, 1]),
        address,
        Buffer.from([0, 0, 0x32, 0, body.length, 2]),
        body,
        Buffer.from([3]),
    ]);
    let crc = 0xffff;
    for (const byte of bytes) {
        crc ^= byte;
        for (let bit = 0; bit < 8; bit++) crc = crc & 1 ? (crc >> 1) ^ 0xa001 : crc >> 1;
    }
    return Buffer.concat([bytes, Buffer.from([crc >> 8, crc & 255])]);
}

let station: net.Socket | undefined;
let acknowledgements = 0;
async function connectStation(port: number) {
    station?.destroy();
    acknowledgements = 0;
    await until(async () => {
        const candidate = net.createConnection({ host: '127.0.0.1', port });
        try {
            await once(candidate, 'connect');
        } catch {
            return false;
        }
        station = candidate;
        candidate.on('error', () => {});
        // 平台确认帧固定 25 字节。
        candidate.on('data', (data) => {
            acknowledgements += data.length / 25;
        });
        return true;
    }, 'SL651 listener did not start');
}
async function report(...frames: Buffer[]) {
    const expected = acknowledgements + frames.length;
    for (const frame of frames) station?.write(frame);
    await until(() => acknowledgements >= expected, 'station report was not acknowledged');
}

async function engineProcess() {
    const pid = /^set\(fixture_pids (\d+)\)$/.exec(
        (await Bun.file(fixtureState).text()).trim()
    )?.[1];
    assert(pid, 'fixture did not record its engine process');
    return Number(pid);
}

async function restart(signal: 'SIGKILL' | 'SIGTERM') {
    const pid = await engineProcess();
    process.kill(pid, signal);
    await until(() => {
        try {
            process.kill(pid, 0);
            return false;
        } catch {
            return true;
        }
    }, `iot-engine did not exit after ${signal}`);
    const child = Bun.spawn([executable], {
        cwd: fixtureDirectory,
        stdin: 'ignore',
        stdout: Bun.file(join(fixtureDirectory, `engine-${signal}.out`)),
        stderr: Bun.file(join(fixtureDirectory, `engine-${signal}.err`)),
    });
    child.unref();
    await Bun.write(fixtureState, `set(fixture_pids ${child.pid})\n`);
    await until(async () => {
        assert.equal(child.exitCode, null, 'iot-engine exited during restart');
        try {
            return (await fetch(`${apiBase}/internal/health/ready`)).ok;
        } catch {
            return false;
        }
    }, 'iot-engine did not become ready after restart');
}

try {
    const probe = net.createServer();
    await once(probe.listen(0, '127.0.0.1'), 'listening');
    const stationPort = (probe.address() as net.AddressInfo).port;
    await once(probe.close(), 'close');

    const pollConfig = {
        storagePolicy: 'report',
        readInterval: 1,
        byteOrder: 'BIG_ENDIAN',
        registers: [
            {
                id: counterPoint,
                name: 'counter',
                registerType: 'HOLDING_REGISTER',
                dataType: 'UINT16',
                address: 0,
                quantity: 1,
            },
        ],
    };
    const target = crypto.randomUUID();
    const pollLink = await createLink('Modbus', {
        transport: 'tcp',
        mode: 'TCP Client',
        ip: '',
        port: 0,
        targets: [
            { id: target, name: 'meters', ip: '127.0.0.1', port: modbus.port, status: 'enabled' },
        ],
    });
    const meter = async (suffix: string, slave: number, config: unknown) =>
        createDevice(suffix, {
            device_code: String(slave),
            link_id: pollLink,
            target_id: target,
            protocol_config_id: await createProtocol('Modbus', suffix, config),
            modbus_mode: 'TCP',
            slave_id: slave,
        });
    const plainDevice = await meter('plain', plain, pollConfig);
    const spacedDevice = await meter('spaced', spaced, {
        ...pollConfig,
        storageIntervalSeconds: kIntervalMs / 1000,
    });
    const timedDevice = await meter('timed', timed, {
        ...pollConfig,
        derivedPoints: [
            {
                id: doubledPoint,
                name: 'doubled',
                kind: 'expression',
                valueType: 'number',
                expression: 'x * 2',
                inputs: [{ alias: 'x', pointId: counterPoint }],
                unit: '',
                unitMode: 'fixed',
                maxAgeSeconds: kDerivedAgeMs / 1000,
                visible: true,
            },
        ],
    });

    const stationConfig = {
        responseMode: 'M2',
        storagePolicy: 'report',
        funcs: [
            {
                funcCode: '32',
                dir: 'UP',
                name: 'report',
                elements: [
                    {
                        id: levelPoint,
                        name: 'level',
                        position: '3912',
                        encode: 'BCD',
                        length: 2,
                        digits: 2,
                    },
                    {
                        id: rainPoint,
                        name: 'rain',
                        position: '2610',
                        encode: 'BCD',
                        length: 2,
                        digits: 0,
                    },
                ],
            },
        ],
    };
    const stationModel = await createProtocol('SL651', 'station', stationConfig);
    const latePoint = crypto.randomUUID();
    const lateModel = await createProtocol('SL651', 'late', {
        ...stationConfig,
        derivedPoints: [
            {
                id: latePoint,
                name: 'twice level',
                kind: 'expression',
                valueType: 'number',
                expression: 'x * 2',
                inputs: [{ alias: 'x', pointId: levelPoint }],
                unit: '',
                unitMode: 'fixed',
                maxAgeSeconds: 2,
                visible: true,
            },
        ],
    });
    const stationLink = await createLink('SL651', {
        transport: 'tcp',
        mode: 'TCP Server',
        ip: '0.0.0.0',
        port: stationPort,
        targets: [],
    });
    const stations: string[] = [];
    for (const code of [1, 2, 3])
        stations.push(
            await createDevice(`station-${code}`, {
                device_code: `000000000${code}`,
                link_id: stationLink,
                protocol_config_id: code === 3 ? lateModel : stationModel,
                online_timeout: 3600,
                heartbeat: { mode: 'OFF' },
                registration: { mode: 'OFF' },
            })
        );
    const [stationDevice, interruptedDevice, lateDevice] = stations;

    let sequence = 0;
    let spacedFrames = 0;
    const observed = Math.floor(Date.now() / 60000) * 60000 - 3600000;
    // 采集端应用新设备配置之前收到的上报不会确认，测站重连后重发。
    for (const code of [1, 2, 3]) {
        const first =
            code === 3
                ? stationFrame(code, ++sequence, observed, Buffer.alloc(0))
                : stationFrame(code, ++sequence, observed - 60000, levelField('0001'));
        await until(async () => {
            await connectStation(stationPort);
            station?.write(first);
            await Bun.sleep(500);
            return acknowledgements === 1;
        }, `station ${code} was not accepted`);
    }
    // 已在本 Worker 收到独立的空活动。后到的上一分钟有效帧不能刷新活动，
    // 但新开的派生窗口即使已经过期，也必须自行推进，不能靠重启或下一条上报。
    assert.equal(Date.parse((await view(lateDevice)).reportTime ?? ''), observed);
    await report(stationFrame(3, ++sequence, observed - 60000, levelField('0250')));
    await until(
        async () => (await view(lateDevice)).points[latePoint]?.quality === 'stale',
        'late SL651 input after empty activity lost its window deadline',
        5000
    );
    assert.equal(Date.parse((await view(lateDevice)).reportTime ?? ''), observed);
    assert.deepEqual(
        (await historyFrames(db, lateDevice)).map((frame) => [frame.at, frame.values[latePoint]]),
        [
            [observed - 60000, 5],
            [observed - 58000, null],
        ]
    );

    const offlineRule = `${tag}-offline`;
    const rule = crypto.randomUUID();
    for (const [round, signal] of (['SIGKILL', 'SIGTERM'] as const).entries()) {
        // 最新值来自不同的帧；最后一帧观测时间更早，只补历史。
        const minute = observed + round * 600000;
        const rain = stationFrame(1, ++sequence, minute + 120000, rainField(`000${round + 5}`));
        await report(
            stationFrame(1, ++sequence, minute + 60000, levelField(`121${round}`)),
            rain,
            stationFrame(1, ++sequence, minute, levelField('9999'))
        );

        // 间隔存储的设备刚写入一条历史时重启，锚点最能说明问题。
        await until(
            async () => (await historyFrames(db, spacedDevice)).length > spacedFrames,
            'the spaced device did not store a sample',
            kIntervalMs + 15000
        );
        await until(
            async () => (await view(timedDevice)).points[doubledPoint]?.quality === 'good',
            'the derived value was not calculated'
        );
        await until(
            async () => (await view(plainDevice)).runtimeState === 'online',
            'the plain device did not come online'
        );
        for (const slave of served.keys()) silent.add(slave);
        const devices = [plainDevice, spacedDevice, stationDevice];
        await until(
            async () =>
                (await view(plainDevice)).points[counterPoint]?.value ===
                    String(served.get(plain)?.at(-1)) &&
                (await view(spacedDevice)).points[counterPoint]?.value ===
                    String(served.get(spaced)?.at(-1)),
            'the live view did not reach the last sample'
        );
        // 让同一设备的离线与派生窗口同时跨越重启。第二轮还需从上轮告警恢复。
        if (!round) {
            await request('POST', '/v1/alerts/rules', {
                name: offlineRule,
                device_id: timedDevice,
                severity: 'warning',
                conditions: [{ type: 'offline', duration: kDerivedAgeMs / 1000 }],
                recovery_condition: 'reverse',
                recovery_wait_seconds: 0,
                silence_duration: 0,
            });
        }
        const offlineEvents =
            () => db`SELECT a.status, extract(epoch FROM a.triggered_at)*1000 AS at
            FROM alert_record a JOIN alert_rule r ON r.id=a.rule_id
            WHERE r.name=${offlineRule} ORDER BY a.triggered_at`;
        const timedReport = Date.parse((await view(timedDevice)).reportTime ?? '');
        const previous = await offlineEvents();
        assert.equal(previous.length, round);
        assert(previous.every((event) => event.status === 'resolved'));
        const before = await Promise.all(devices.map(view));
        const history = await Promise.all(devices.map((device) => historyFrames(db, device)));
        assert.deepEqual(
            history[0].map((frame) => frame.values[counterPoint]),
            served.get(plain)
        );
        assert.equal(before[0].runtimeState, 'online');
        assert.equal(before[2].runtimeState, 'online');
        assert.deepEqual(
            [before[2].points[levelPoint].value, before[2].points[rainPoint].value],
            [`12.1${round}`, `000${round + 5}`]
        );
        assert.equal(Date.parse(before[2].reportTime ?? ''), minute + 120000);
        const anchor = history[1].at(-1)?.at ?? 0;
        spacedFrames = history[1].length;

        if (signal === 'SIGTERM') {
            // 只读目标不能通过管理 API 新建。模拟已有的历史规则，由启动恢复读取。
            await db`INSERT INTO data_sync_rule(id,name,source_device_id,source_point_id,
                target_device_id,target_point_id,created_by)
                VALUES(${rule},${tag},${stationDevice},${levelPoint},${plainDevice},${counterPoint},${ADMIN_USER_ID})`;
        }

        // 停机时正在途中的上报：未确认就由测站重发，历史只应有一条。
        const interrupted = stationFrame(2, ++sequence, minute, levelField('0100'));
        station?.write(interrupted);
        await restart(signal);

        assert.deepEqual(await Promise.all(devices.map(view)), before, 'restart changed the state');
        assert.deepEqual(
            await Promise.all(devices.map((device) => historyFrames(db, device))),
            history,
            'restart changed stored history'
        );

        // 停报期间的派生期限跨重启仍然到期，且只到期一次。
        const expirations = (frames: HistoryFrame[]) =>
            frames.filter((frame) => frame.values[doubledPoint] === null).length;
        await until(
            async () => (await view(timedDevice)).points[doubledPoint]?.quality === 'stale',
            'the derived value did not expire after restart'
        );
        assert.equal(
            (await view(timedDevice)).points[counterPoint].value,
            String(served.get(timed)?.at(-1)),
            'the expired input lost its last value'
        );
        assert.equal(expirations(await historyFrames(db, timedDevice)), round + 1);
        await until(async () => {
            const events = await offlineEvents();
            return events.length === round + 1 && events.at(-1)?.status === 'active';
        }, 'the offline deadline was lost on restart');
        const triggeredAt = Number((await offlineEvents()).at(-1)?.at);
        assert(triggeredAt >= timedReport + kDerivedAgeMs, 'offline alert triggered early');

        await connectStation(stationPort);
        await report(rain, interrupted);
        assert.deepEqual(await historyFrames(db, stationDevice), history[2], 'replay was stored');
        assert.deepEqual(await view(stationDevice), before[2], 'replay changed the latest values');
        assert.equal(
            (await historyFrames(db, interruptedDevice)).filter((frame) => frame.at === minute)
                .length,
            1,
            'a report interrupted by the restart must be stored once'
        );

        silent.delete(spaced);
        silent.delete(timed);
        await until(
            async () =>
                Number((await view(spacedDevice)).points[counterPoint].value) >
                Number(before[1].points[counterPoint].value),
            'polling did not resume after restart'
        );
        assert(Date.now() < anchor + kIntervalMs, 'restart took longer than the storage interval');
        assert.equal(
            (await historyFrames(db, spacedDevice)).length,
            spacedFrames,
            'restart lost the storage anchor'
        );
        await until(
            async () => (await view(plainDevice)).runtimeState === 'offline',
            'the online window did not expire after restart',
            kOnlineMs + 5000
        );
        const offline = Date.now() - Date.parse(before[0].reportTime ?? '');
        assert(
            offline >= kOnlineMs && offline < kOnlineMs + 5000,
            `online window changed across restart: ${offline} ms`
        );
        silent.clear();
        assert.equal((await offlineEvents()).length, round + 1, 'offline deadline fired twice');
        console.log(`PASS ${signal}: latest values, online window, anchors and device deadlines`);
    }

    await until(
        async () => (await historyFrames(db, spacedDevice)).length > spacedFrames,
        'interval storage did not continue after restart',
        kIntervalMs + 5000
    );
    const times = (await historyFrames(db, spacedDevice)).map((frame) => frame.at);
    for (let index = 1; index < times.length; ++index)
        assert(times[index] - times[index - 1] >= kIntervalMs, `samples too close: ${times}`);
    silent.add(plain);
    const expected = served.get(plain) ?? [];
    await until(
        async () => (await historyFrames(db, plainDevice)).length >= expected.length,
        'samples after restart were not stored'
    );
    assert.deepEqual(
        (await historyFrames(db, plainDevice)).map((frame) => frame.values[counterPoint]),
        expected,
        'history lost or duplicated a sample across restarts'
    );
    console.log('PASS history is complete and spaced across both restarts');

    // 规则锁阻止下发，但不能阻止测站的持久化确认。重启后测站不再上报。
    await db.begin(async (tx) => {
        await tx`SELECT id FROM data_sync_rule WHERE id=${rule} FOR UPDATE`;
        await report(stationFrame(1, ++sequence, observed + 1800000, levelField('2345')));
        await until(
            async () =>
                (
                    await tx`SELECT 1 FROM pg_locks WHERE relation='data_sync_rule'::regclass
                    AND mode='RowShareLock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
                ).length > 0,
            'source sample was acknowledged but the rule never reached submission'
        );
        await restart('SIGKILL');
    });
    // 目标只读，因此处理候选的可观察结果是记录失败，而不是等待下一条源样本。
    await until(async () => {
        const [result] =
            await db`SELECT synced_source, synced_status FROM data_sync_rule WHERE id=${rule}`;
        return result.synced_source === '23.45' && result.synced_status === 'FAILED';
    }, 'restart lost the committed source value');
    console.log('PASS a committed sync candidate survives a crash without another sample');
} finally {
    station?.destroy();
    modbus.stop(true);
    await db.close();
}
