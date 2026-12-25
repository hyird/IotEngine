// 采集到入库的对外语义：轮询逐条入库；SL651 与 MQTT QoS 1 只在提交后确认；
// PostgreSQL 停顿或断开期间推送不丢失、轮询不停止；无法入库的样本单独隔离，不回成功确认。
import assert from 'node:assert/strict';
import { once } from 'node:events';
import net from 'node:net';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const tag = `publication-${crypto.randomUUID()}`;
const token = await issueAccessToken(db, ADMIN_USER_ID);
const levelPoint = crypto.randomUUID();
const queryPoint = crypto.randomUUID();
const controlPoint = crypto.randomUUID();
const replyPoint = crypto.randomUUID();
const counterPoint = crypto.randomUUID();
const labelPoint = crypto.randomUUID();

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

async function createProtocol(protocol: string, config: unknown): Promise<string> {
    const name = `${tag}-${protocol}`;
    await request('POST', '/v1/protocols', { protocol, name, enabled: true, config });
    return (await db`SELECT id FROM protocol_config WHERE name=${name}`)[0].id;
}

async function createLink(
    protocol: string,
    endpoint: unknown,
    status = 'enabled'
): Promise<string> {
    const name = `${tag}-${protocol}`;
    await request('POST', '/v1/links', {
        name,
        protocol,
        execution: 'collector',
        status,
        endpoint,
    });
    return (await db`SELECT id FROM link WHERE name=${name}`)[0].id;
}

async function createDevice(suffix: string, settings: Record<string, unknown>): Promise<string> {
    const name = `${tag}-${suffix}`;
    await request('POST', '/v1/devices', {
        name,
        status: 'enabled',
        online_timeout: 120,
        remote_control: true,
        timezone: '+00:00',
        ...settings,
    });
    return (await db`SELECT id FROM device WHERE name=${name}`)[0].id;
}

async function liveValue(device: string, point: string): Promise<string | undefined> {
    const { elements } = await request('GET', `/v1/devices/${device}`);
    return elements.find((element: { id: string }) => element.id === point)?.value;
}

// 每次应答返回一个新序号，供历史逐条对账。
const served = new Map<number, number[]>();
let answering = true;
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
                if (!answering) continue;
                const values = served.get(query[6]) ?? [];
                served.set(query[6], values);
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

// 只实现采集端用到的报文；确认编号按收到的顺序记录。
const acknowledged: number[] = [];
let subscribed = false;
let subscriber: Bun.Socket<{ buffer: Buffer }> | undefined;
const broker = Bun.listen<{ buffer: Buffer }>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(socket) {
            socket.data = { buffer: Buffer.alloc(0) };
        },
        data(socket, input) {
            let buffer = Buffer.concat([socket.data.buffer, input]);
            while (buffer.length >= 2) {
                let length = 0;
                let offset = 1;
                let shift = 0;
                while (offset < buffer.length && buffer[offset] & 128) {
                    length |= (buffer[offset++] & 127) << shift;
                    shift += 7;
                }
                if (offset === buffer.length) break;
                length |= buffer[offset++] << shift;
                if (buffer.length < offset + length) break;
                const header = buffer[0];
                const body = buffer.subarray(offset, offset + length);
                buffer = buffer.subarray(offset + length);
                if (header === 0x10) {
                    if (body[7] & 2) subscribed = false;
                    socket.write(Buffer.from([0x20, 2, Number(subscribed), 0]));
                    if (subscribed) subscriber = socket;
                } else if (header === 0x82) {
                    subscribed = true;
                    const granted: number[] = [];
                    for (let at = 2; at < body.length; at += 3 + body.readUInt16BE(at))
                        granted.push(1);
                    socket.write(
                        Buffer.from([0x90, 2 + granted.length, body[0], body[1], ...granted])
                    );
                    subscriber = socket;
                } else if (header === 0x40) acknowledged.push(body.readUInt16BE());
                else if (header === 0xc0) socket.write(Buffer.from([0xd0, 0]));
            }
            socket.data.buffer = Buffer.from(buffer);
        },
        error() {},
        close(socket) {
            if (subscriber === socket) subscriber = undefined;
        },
    },
});

// 观测时间随编号递增且早于接收时间，新旧关系不依赖发送快慢。
const labelStart = Date.now() - 60000;
function publishLabel(id: number, ...labels: string[]) {
    const topic = Buffer.from('site/label');
    const records = labels.map((label, index) => ({
        code: 'M001',
        time: labelStart + id * 1000 + index,
        label,
    }));
    const payload = Buffer.from(JSON.stringify(records.length === 1 ? records[0] : records));
    const body = Buffer.concat([
        Buffer.from([0, topic.length]),
        topic,
        Buffer.from([0, id]),
        payload,
    ]);
    assert(body.length < 128 && subscriber, 'MQTT collector is not subscribed');
    const packet = Buffer.concat([Buffer.from([0x32, body.length]), body]);
    subscriber.write(packet);
    return packet;
}

function stationFrame(sequence: number, sendingSecond = 5, observationMinute = 4, value = 0x34) {
    return stationPacket(0x32, [
        ...[0, sequence, 0x26, 0x09, 0x15, 0x03, 0x04, sendingSecond],
        ...[0xf1, 0xf1, 0, 0, 0, 0, 1, 0x49],
        ...[0xf0, 0xf0, 0x26, 0x09, 0x15, 0x03, observationMinute],
        ...[0x39, 0x12, 0x12, value],
    ]);
}

function queryReply(serial: number, ending: number) {
    return stationPacket(
        0x38,
        [0, serial, 0x26, 0x09, 0x15, 0x03, 0x04, serial, 0x39, 0x12, 0x12, serial],
        ending
    );
}

function stationPacket(code: number, body: number[], ending = 3) {
    const bytes = Buffer.from([
        ...[0x7e, 0x7e, 1, 0, 0, 0, 0, 1, 0, 0, code, 0, body.length, 2],
        ...body,
        ending,
    ]);
    let crc = 0xffff;
    for (const byte of bytes) {
        crc ^= byte;
        for (let bit = 0; bit < 8; bit++) crc = crc & 1 ? (crc >> 1) ^ 0xa001 : crc >> 1;
    }
    return Buffer.concat([bytes, Buffer.from([crc >> 8, crc & 255])]);
}

let station: net.Socket | undefined;
let stationReplies = Buffer.alloc(0);
async function connectStation(port: number) {
    station?.destroy();
    stationReplies = Buffer.alloc(0);
    await until(async () => {
        const candidate = net.createConnection({ host: '127.0.0.1', port });
        try {
            await once(candidate, 'connect');
        } catch {
            return false;
        }
        station = candidate;
        candidate.on('error', () => {});
        candidate.on('data', (data: Buffer) => {
            stationReplies = Buffer.concat([stationReplies, data]);
        });
        return true;
    }, 'SL651 listener did not start');
}
// 平台确认帧固定 25 字节，流水号位于正文开头。
function stationAcknowledgements() {
    return Array.from({ length: Math.floor(stationReplies.length / 25) }, (_, index) =>
        stationReplies.readUInt16BE(index * 25 + 14)
    );
}

async function debugPackets(scope: string, id: string): Promise<Record<string, string>[]> {
    const rounds = (await redis.send('ZRANGE', [
        `iot:debug:v4:${scope}:${id}`,
        '0',
        '-1',
    ])) as string[];
    const packets = await Promise.all(
        rounds.map((round) =>
            redis.send('ZRANGE', [`iot:debug:v4:acquisition:${round}:packets`, '0', '-1'])
        )
    );
    return Promise.all(
        (packets.flat() as string[]).map((packet) =>
            redis.send('HGETALL', [`iot:debug:v4:packet:${packet}`])
        )
    );
}

// 期间任何访问 telemetry_frame 的语句都会等待，包括本测试的查询。
async function withHistoryLocked(action: () => Promise<void>) {
    const holder = await db.reserve();
    try {
        await holder`BEGIN`;
        await holder`LOCK TABLE telemetry_frame IN ACCESS EXCLUSIVE MODE`;
        await action();
    } finally {
        await holder`ROLLBACK`;
        holder.release();
    }
}

// 断开正在等待的提交，使服务端收到连接错误并重试。
async function terminateBlockedCommits() {
    await until(
        async () =>
            (
                await db`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                    WHERE datname=current_database() AND cardinality(pg_blocking_pids(pid))>0
                      AND query LIKE '%telemetry_frame%'`
            ).length > 0,
        'no telemetry commit was waiting for PostgreSQL'
    );
}

try {
    const probe = net.createServer();
    await once(probe.listen(0, '127.0.0.1'), 'listening');
    const stationPort = (probe.address() as net.AddressInfo).port;
    await once(probe.close(), 'close');

    const bcd = { position: '3912', encode: 'BCD', length: 2, digits: 2 };
    const stationModel = await createProtocol('SL651', {
        responseMode: 'M2',
        storagePolicy: 'report',
        funcs: [
            {
                funcCode: '32',
                dir: 'UP',
                name: 'report',
                elements: [{ id: levelPoint, name: 'level', ...bcd }],
            },
            {
                funcCode: '38',
                dir: 'DOWN',
                name: 'query',
                elements: [{ id: queryPoint, name: 'request', ...bcd }],
                responseElements: [{ id: replyPoint, name: 'response', ...bcd }],
            },
            {
                funcCode: '4C',
                dir: 'DOWN',
                name: 'control',
                elements: [{ id: controlPoint, name: 'pump', ...bcd }],
                responseElements: [{ id: crypto.randomUUID(), name: 'pump state', ...bcd }],
            },
        ],
    });
    const stationEndpoint = {
        transport: 'tcp',
        mode: 'TCP Server',
        ip: '0.0.0.0',
        port: stationPort,
        targets: [],
    };
    const stationLink = await createLink('SL651', stationEndpoint, 'disabled');
    const stationDevice = await createDevice('station', {
        device_code: '0000000001',
        link_id: stationLink,
        protocol_config_id: stationModel,
        heartbeat: { mode: 'OFF' },
        registration: { mode: 'OFF' },
    });

    const pollModel = await createProtocol('Modbus', {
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
    });
    const pollTarget = crypto.randomUUID();
    const pollLink = await createLink('Modbus', {
        transport: 'tcp',
        mode: 'TCP Client',
        ip: '',
        port: 0,
        targets: [
            {
                id: pollTarget,
                name: 'meters',
                ip: '127.0.0.1',
                port: modbus.port,
                status: 'enabled',
            },
        ],
    });
    const polled: { slave: number; device: string }[] = [];
    for (const slave of [1, 2, 3])
        polled.push({
            slave,
            device: await createDevice(`meter-${slave}`, {
                device_code: `P${slave}`,
                link_id: pollLink,
                target_id: pollTarget,
                protocol_config_id: pollModel,
                modbus_mode: 'TCP',
                slave_id: slave,
            }),
        });

    const labelModel = await createProtocol('MQTT', {
        identityProperty: 'serial',
        parameters: [{ name: 'serial', dataType: 'STRING' }],
        storagePolicy: 'report',
        topic: 'site/label',
        payloadFormat: 'json',
        identitySource: 'payload',
        deviceCodeField: '/code',
        timeField: '/time',
        timeFormat: 'unix_ms',
        qos: 1,
        reports: [
            {
                id: crypto.randomUUID(),
                name: 'label',
                topic: 'site/label',
                qos: 1,
                identitySource: 'payload',
                deviceCodeField: '/code',
                timeSource: 'payload',
                timeFormat: 'unix_ms',
                reportTemplate: '{"code":"$param:serial","time":"$time","label":"$point:label"}',
                pointFields: [{ pointId: labelPoint, field: '/label' }],
            },
        ],
        points: [{ id: labelPoint, name: 'label', field: '/label', dataType: 'STRING' }],
    });
    const labelTarget = crypto.randomUUID();
    const labelLink = await createLink('MQTT', {
        mode: 'TCP Client',
        ip: '',
        port: 0,
        targets: [
            {
                id: labelTarget,
                name: 'broker',
                ip: '127.0.0.1',
                port: broker.port,
                status: 'enabled',
                mqtt: { clientId: tag, keepAliveSeconds: 30 },
            },
        ],
    });
    const labelDevice = await createDevice('label', {
        device_code: 'M001',
        link_id: labelLink,
        target_id: labelTarget,
        protocol_config_id: labelModel,
        parameters: { serial: 'M001' },
    });

    await request('PUT', `/v1/devices/${stationDevice}/debug`, { enabled: true });
    await request('PUT', `/v1/links/${stationLink}/debug`, { enabled: true });
    // 最后才允许监听。TCP 连通即证明该采集端已读到两个调试开关提交后的配置。
    await request('PUT', `/v1/links/${stationLink}`, {
        name: `${tag}-SL651`,
        protocol: 'SL651',
        execution: 'collector',
        status: 'enabled',
        endpoint: stationEndpoint,
    });
    await connectStation(stationPort);
    station?.write(stationFrame(1));
    await until(() => stationAcknowledgements().length === 1, 'first report was not acknowledged');
    // 收到确认时历史已经提交，不需要等待。
    const [initial, ...others] = await historyFrames(db, stationDevice);
    assert(initial, 'the station was acknowledged before its report was committed');
    assert.equal(others.length, 0);
    assert.equal(initial.at, Date.parse('2026-09-15T03:04:00Z'));
    assert.deepEqual(initial.values, { [levelPoint]: '12.34' });

    const firstPayload = stationFrame(1).toString('hex').toUpperCase();
    assert.deepEqual(initial.rawPayloads, [firstPayload]);
    for (const [scope, id] of [
        ['device', stationDevice],
        ['link', stationLink],
    ]) {
        await until(
            async () => (await debugPackets(scope, id)).some((row) => row.direction === 'TX'),
            `${scope}: acknowledgement was not captured`
        );
        const rows = await debugPackets(scope, id);
        const received = rows.filter((row) => row.payload_hex === firstPayload);
        assert.equal(received.length, 1, `${scope}: one received packet was captured twice`);
        assert(received[0].parsed_json);
        assert(
            rows.some(
                (row) => row.direction === 'TX' && row.reply_to_packet_id === received[0].event_id
            ),
            'ACK must reference the received packet'
        );
    }

    for (const second of [0x10, 0x15]) {
        await connectStation(stationPort);
        station?.write(stationFrame(1, second));
        await until(
            () => stationAcknowledgements().length === 1,
            'replay after reconnect was not acknowledged'
        );
        assert.deepEqual(stationAcknowledgements(), [1], 'ACK must echo the retransmitted serial');
    }
    station?.write(stationFrame(1, 0x15, 5, 0x34));
    station?.write(stationFrame(1, 0x15, 5, 0x35));
    await until(
        () => stationAcknowledgements().length === 3,
        'distinct observations were not acknowledged'
    );
    assert.deepEqual(
        (await historyFrames(db, stationDevice)).map((frame) => frame.values[levelPoint]).sort(),
        ['12.34', '12.34', '12.35'],
        'a replay duplicated history or a corrected value was discarded'
    );
    await until(
        async () =>
            (await debugPackets('device', stationDevice)).filter(
                (row) => row.acquisition_id === initial.id && row.direction === 'TX'
            ).length === 3,
        'each replay must keep its own acknowledgement'
    );
    assert.equal(
        (await debugPackets('device', stationDevice)).filter(
            (row) => row.acquisition_id === initial.id && row.direction === 'RX'
        ).length,
        3,
        'replayed packets must share one acquisition'
    );
    console.log('PASS SL651 acknowledgement follows commit; replays share one history row');

    await until(() => subscriber !== undefined, 'MQTT collector did not subscribe');
    publishLabel(1, 'first');
    await until(() => acknowledged.length === 1, 'first MQTT report was not acknowledged');
    assert.deepEqual(
        (await historyFrames(db, labelDevice)).map((frame) => frame.values[labelPoint]),
        ['first'],
        'MQTT was acknowledged before its report was committed'
    );
    await until(
        () => polled.every(({ slave }) => (served.get(slave)?.length ?? 0) >= 2),
        'polling did not start'
    );

    // 一次查询的 ETB、ETX 分别入库。只提交中间帧不能完成命令。
    stationReplies = Buffer.alloc(0);
    const command = await request('POST', `/v1/devices/${stationDevice}/commands`, {
        idempotency_key: crypto.randomUUID(),
        elements: [{ elementId: queryPoint, value: '12.34' }],
    });
    const commandId = command.command_ids[0];
    const commandStatus = async (id = commandId) =>
        (await db`SELECT status FROM command_operation WHERE id=${id}`)[0].status;
    await until(() => stationReplies.length >= 29, 'SL651 query did not reach the station');
    assert.equal(stationReplies[10], 0x38);
    assert.equal(stationReplies.at(-3), 0x05);
    stationReplies = Buffer.alloc(0);
    station?.write(queryReply(5, 0x17));
    await until(() => stationReplies.length >= 25, 'SL651 ETB was not acknowledged');
    assert.deepEqual(stationAcknowledgements(), [5]);
    assert.equal(stationReplies.at(-3), 0x06);
    const replies = async () =>
        (await historyFrames(db, stationDevice)).filter((frame) => frame.functionCode === '38');
    assert.deepEqual(
        (await replies()).map((frame) => frame.values[replyPoint]),
        ['12.05']
    );
    assert.notEqual(await commandStatus(), 'SUCCEEDED');

    stationReplies = Buffer.alloc(0);
    const stalledReports = [
        queryReply(6, 0x03),
        ...[2, 3, 4].map((serial) => stationFrame(serial, 5, 5 + serial)),
    ];
    const original = subscriber;
    let latest: Buffer | undefined;
    await withHistoryLocked(async () => {
        const before = polled.map(({ slave }) => served.get(slave)?.length ?? 0);
        for (const report of stalledReports) station?.write(report);
        publishLabel(2, 'a', 'b');
        // PostgreSQL 的 jsonb 不接受 NUL。
        publishLabel(3, 'broken\u0000');
        latest = publishLabel(4, 'latest');
        // 首个上报仍在等待提交时，后续报文照常接收和解析。
        await until(async () => {
            const parsed = (await debugPackets('device', stationDevice))
                .filter((row) => row.parsed_json)
                .map((row) => row.payload_hex);
            return stalledReports.every((report) =>
                parsed.includes(report.toString('hex').toUpperCase())
            );
        }, 'an uncommitted report blocked reception');
        await terminateBlockedCommits();
        // 重试先恢复设备状态，同样需要读取历史。
        await terminateBlockedCommits();
        await until(
            () =>
                polled.every(
                    ({ slave }, index) => (served.get(slave)?.length ?? 0) >= before[index] + 3
                ),
            'polling stopped while PostgreSQL was unavailable'
        );
        assert.equal(stationReplies.length, 0, 'SL651 was acknowledged or retried before commit');
        assert.notEqual(await commandStatus(), 'SUCCEEDED', 'command completed before commit');
        assert.deepEqual(acknowledged, [1], 'MQTT was acknowledged before commit');
    });
    await until(
        () =>
            stationAcknowledgements().length >= 4 &&
            subscriber !== undefined &&
            subscriber !== original,
        'SL651 did not resume or MQTT did not reconnect after the rejected report'
    );
    assert.deepEqual(
        stationAcknowledgements(),
        [6, 2, 3, 4],
        'SL651 acknowledgements out of order'
    );
    assert.equal(stationReplies[22], 0x04);
    await until(
        async () => (await commandStatus()) === 'SUCCEEDED',
        'SL651 command did not finish'
    );
    const frames = await replies();
    assert.deepEqual(
        frames.map((frame) => frame.values[replyPoint]),
        ['12.05', '12.06'],
        'a later response of the same SL651 command was deduplicated'
    );
    assert.notEqual(frames[0].id, frames[1].id);

    // 故意不回复水泵开关控制。即便遥测站保持在线，也不能重发可能已执行的请求。
    stationReplies = Buffer.alloc(0);
    const control = await request('POST', `/v1/devices/${stationDevice}/commands`, {
        idempotency_key: crypto.randomUUID(),
        elements: [{ elementId: controlPoint, value: '1' }],
    });
    await until(() => stationReplies.length >= 29, 'SL651 control did not reach the station');
    assert.equal(stationReplies[10], 0x4c);
    assert.equal(stationReplies[26], 0x05);
    assert.deepEqual(acknowledged, [1, 2], 'MQTT acknowledged a rejected report or skipped ahead');
    // Broker 隔离含 NUL 的 3；在同一持久会话重投已入库、尚未确认的 4。
    await until(
        async () =>
            (await historyFrames(db, labelDevice)).some(
                (frame) => frame.values[labelPoint] === 'latest'
            ),
        'the rejected report blocked a valid one'
    );
    assert(latest && subscriber);
    latest[0] |= 8;
    subscriber.write(latest);
    await until(() => acknowledged.length === 3, 'MQTT did not acknowledge the redelivery');
    assert.deepEqual(acknowledged, [1, 2, 4], 'MQTT acknowledgements out of order');
    assert.deepEqual(
        (await historyFrames(db, stationDevice)).slice(-3).map((frame) => frame.at),
        [7, 8, 9].map((minute) => Date.parse(`2026-09-15T03:0${minute}:00Z`)),
        'a pushed report was lost or duplicated'
    );
    assert.deepEqual(
        (await historyFrames(db, labelDevice)).map((frame) => frame.values[labelPoint]),
        ['first', 'a', 'b', 'latest'],
        'a sample PostgreSQL rejects must be discarded alone'
    );
    await until(
        async () => (await liveValue(labelDevice, labelPoint)) === 'latest',
        'the latest value did not follow the reports after the rejected one'
    );
    console.log('PASS push reports survive a PostgreSQL outage and are acknowledged in order');

    const recovered = polled.map(({ slave }) => served.get(slave)?.length ?? 0);
    await until(
        () =>
            polled.every(
                ({ slave }, index) => (served.get(slave)?.length ?? 0) >= recovered[index] + 2
            ),
        'polling did not continue after recovery'
    );
    answering = false;
    for (const { slave, device } of polled) {
        const expected = served.get(slave) ?? [];
        await until(
            async () => (await historyFrames(db, device)).length >= expected.length,
            `slave ${slave}: polled samples are missing from history`
        );
        assert.deepEqual(
            (await historyFrames(db, device)).map((frame) => frame.values[counterPoint]),
            expected,
            `slave ${slave}: history differs from the values served`
        );
    }
    console.log('PASS every polled value is stored once and in order across the outage');

    await until(
        async () => (await commandStatus(control.command_ids[0])) === 'UNKNOWN',
        'SL651 timed-out control did not settle as unknown'
    );
    assert.equal(stationReplies.length, 29, 'SL651 control was retransmitted after timeout');
    stationReplies = Buffer.alloc(0);
    station?.write(stationFrame(1, 0x15));
    await until(() => stationReplies.length >= 25, 'control timeout disconnected the station');
    assert.deepEqual(stationAcknowledgements(), [1]);
    console.log('PASS SL651 control timeout does not replay the write or break reporting');
} finally {
    station?.destroy();
    modbus.stop(true);
    broker.stop(true);
    await db`UPDATE device SET deleted_at=NOW(),updated_at=NOW() WHERE name LIKE ${`${tag}%`}`;
    const links = await db`SELECT id FROM link WHERE name LIKE ${`${tag}%`}`;
    for (const { id } of links) await request('DELETE', `/v1/links/${id}`);
    await db`UPDATE protocol_config SET deleted_at=NOW(),updated_at=NOW() WHERE name LIKE ${`${tag}%`}`;
    redis.close();
    await db.close();
}
