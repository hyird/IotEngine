import assert from 'node:assert/strict';
import { once } from 'node:events';
import net from 'node:net';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const viewer = crypto.randomUUID(),
    role = crypto.randomUUID();
const token = (actor) => signAccessToken(actor, { username: actor === admin ? 'admin' : actor });
const point = crypto.randomUUID(),
    enabledPoint = crypto.randomUUID(),
    target = crypto.randomUUID(),
    derived = crypto.randomUUID();
const name = `mqtt-${crypto.randomUUID()}`;
let link = '',
    model = '',
    legacyModel = '',
    published = false,
    acknowledgements = 0,
    commands = 0;
const commandMessageId = crypto.randomUUID();
let resultSubscriptions = 0;
let pendingResult:
    | {
          socket: Bun.Socket<{ buffer: Buffer; subscribed: boolean }>;
          payload: Record<string, unknown>;
      }
    | undefined;
const devices: string[] = [];
const clients = new Set<Bun.Socket<{ buffer: Buffer; subscribed: boolean }>>();
// 设备上报时间早于接收时间，派生值不得因此被误判为来自未来。
const time = Date.now() - 5000;
let originalPublish = '';

function packet(header: number, body: Buffer) {
    const length: number[] = [];
    let remaining = body.length;
    do {
        let byte = remaining % 128;
        remaining = Math.floor(remaining / 128);
        if (remaining) byte |= 128;
        length.push(byte);
    } while (remaining);
    return Buffer.concat([Buffer.from([header, ...length]), body]);
}
function text(input: string) {
    const value = Buffer.from(input);
    const length = Buffer.alloc(2);
    length.writeUInt16BE(value.length);
    return Buffer.concat([length, value]);
}
function readPackets(
    buffer: Buffer,
    receive: (header: number, body: Buffer, frame: Buffer) => void
) {
    while (buffer.length >= 2) {
        let length = 0,
            offset = 1,
            multiplier = 1;
        for (;;) {
            if (offset === buffer.length) return buffer;
            assert(offset <= 4, 'invalid MQTT remaining length');
            const byte = buffer[offset++];
            length += (byte & 127) * multiplier;
            if (!(byte & 128)) break;
            multiplier *= 128;
        }
        const end = offset + length;
        if (buffer.length < end) break;
        receive(buffer[0], buffer.subarray(offset, end), buffer.subarray(0, end));
        buffer = buffer.subarray(end);
    }
    return buffer;
}
function telemetry(socket: Bun.Socket<{ buffer: Buffer; subscribed: boolean }>) {
    if (!published || !socket.data.subscribed) return;
    const payload = {
        devices: [
            { code: 'D001', metrics: { temperature: 256 }, time },
            { code: 'D002', metrics: { temperature: 281 }, time },
        ],
    };
    const frame = packet(
        0x32,
        Buffer.concat([
            text('factory/telemetry'),
            Buffer.from([0, 7]),
            Buffer.from(JSON.stringify(payload)),
        ])
    );
    originalPublish = frame.toString('hex').toUpperCase();
    socket.write(frame.subarray(0, 3));
    socket.write(frame.subarray(3));
    socket.write(
        packet(
            0x32,
            Buffer.concat([
                text('factory/state'),
                Buffer.from([0, 8]),
                Buffer.from(JSON.stringify({ device: 'D001', state: { enabled: true }, time })),
            ])
        )
    );
}
const broker = Bun.listen<{ buffer: Buffer; subscribed: boolean }>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(socket) {
            socket.data = { buffer: Buffer.alloc(0), subscribed: false };
            clients.add(socket);
        },
        data(socket, data) {
            const buffer = Buffer.concat([socket.data.buffer, data]);
            socket.data.buffer = readPackets(buffer, (header, body) => {
                if (header === 0x10) {
                    assert.equal(body.subarray(2, 6).toString(), 'MQTT');
                    assert.equal(body[6], 4);
                    assert.equal(body[7] & 2, 0, 'collector requested a clean session');
                    assert.equal(body.subarray(12, 12 + body.readUInt16BE(10)).toString(), name);
                    socket.write(Buffer.from([0x20, 2, 0, 0]));
                } else if (header === 0x82) {
                    const granted: number[] = [];
                    for (let offset = 2; offset < body.length; ) {
                        const size = body.readUInt16BE(offset);
                        const filter = body.subarray(offset + 2, offset + 2 + size).toString();
                        assert(
                            [
                                'factory/telemetry',
                                'factory/state',
                                'factory/D001/result',
                                'factory/D002/result',
                            ].includes(filter)
                        );
                        if (filter.endsWith('/result')) ++resultSubscriptions;
                        granted.push(1);
                        offset += 3 + size;
                    }
                    socket.data.subscribed = true;
                    socket.write(packet(0x90, Buffer.from([body[0], body[1], ...granted])));
                    telemetry(socket);
                } else if (header === 0x40) {
                    assert([7, 8].includes(body.readUInt16BE()));
                    ++acknowledgements;
                } else if (header === 0xc0) socket.write(Buffer.from([0xd0, 0]));
                else if (header >> 4 === 3) {
                    const size = body.readUInt16BE(),
                        topic = body.subarray(2, 2 + size).toString();
                    assert.equal(topic, 'factory/commands');
                    const payload = JSON.parse(body.subarray(4 + size).toString());
                    if (payload.requestId !== undefined) {
                        assert.equal(header & 1, 0, 'control must not be retained');
                        assert(Number.isSafeInteger(payload.requestId) && payload.requestId > 0);
                        assert.equal(payload.address, 'A001');
                        pendingResult = { socket, payload };
                    } else
                        assert.deepEqual(payload, {
                            cmd: 'set',
                            device: 'D001',
                            control: { targetTemperature: 15, enabled: false },
                        });
                    ++commands;
                    socket.write(Buffer.from([0x40, 2, body[2 + size], body[3 + size]]));
                } else throw Error(`unexpected MQTT packet ${header}`);
            });
        },
        close(socket) {
            clients.delete(socket);
        },
        error(_socket, error) {
            throw error;
        },
    },
});

async function http(method: string, path: string, data?: unknown, actor: string | false = admin) {
    const response = await fetch(apiBase + path, {
        method,
        headers: {
            ...(actor ? { Authorization: `Bearer ${token(actor)}` } : {}),
            'Content-Type': 'application/json',
        },
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    return { status: response.status, body: await response.json() };
}
async function ok(method: string, path: string, data?: unknown, actor = admin) {
    const response = await http(method, path, data, actor);
    assert.equal(response.status, 200, JSON.stringify(response.body));
    assert.equal(response.body.code, 0, JSON.stringify(response.body));
    return response.body.data;
}

async function createLink(name: string, target: string, port: number) {
    await ok('POST', '/v1/links', {
        name,
        protocol: 'MQTT',
        status: 'enabled',
        endpoint: {
            mode: 'TCP Client',
            ip: '',
            port: 0,
            targets: [
                {
                    id: target,
                    name: 'Broker',
                    ip: 'localhost',
                    port,
                    status: 'enabled',
                    mqtt: { clientId: name, keepAliveSeconds: 30 },
                },
            ],
        },
    });
    return (await db`SELECT id FROM link WHERE name=${name}`)[0].id;
}

async function createDevice(
    name: string,
    code: string,
    link: string,
    target: string,
    model: string
) {
    await ok('POST', '/v1/devices', {
        name: `${name}-${code}`,
        device_code: code,
        link_id: link,
        target_id: target,
        protocol_config_id: model,
        online_timeout: 60,
        remote_control: true,
        parameters: {
            serial: code,
            uuid: `user-${code}`,
            address: code === 'D001' ? 'A001' : 'A002',
            channel: 2,
            enabled: true,
            metadata: { type: 'water' },
        },
        timezone: '+08:00',
        status: 'enabled',
    });
    return (await db`SELECT id FROM device WHERE name=${`${name}-${code}`}`)[0].id;
}

type BrokerAddress = { host: string; port: number };
type Publisher = {
    publish(topic: string, qos: 1 | 2, payload: unknown): Promise<void>;
    close(): void;
};

async function collectorProxy(address: BrokerAddress) {
    const sockets = new Set<net.Socket>();
    const packets: { header: number; body: Buffer }[] = [];
    let drop: number[] | undefined = [];
    let refused = 0;
    const relay = (source: net.Socket, destination: net.Socket) => {
        let pending: Buffer = Buffer.alloc(0);
        sockets.add(source);
        source.on('data', (chunk: Buffer) => {
            const buffer = pending.length ? Buffer.concat([pending, chunk]) : chunk;
            pending = readPackets(buffer, (header, body, frame) => {
                packets.push({ header, body });
                if (drop && !drop.includes(header)) destination.write(frame);
            });
        });
        source.on('error', () => source.destroy());
        source.on('close', () => {
            sockets.delete(source);
            destination.destroy();
        });
    };
    const server = net.createServer((collector) => {
        if (!drop) {
            ++refused;
            collector.destroy();
            return;
        }
        const upstream = net.createConnection(address);
        relay(collector, upstream);
        relay(upstream, collector);
    });
    const listening = once(server, 'listening');
    server.listen(0, '127.0.0.1');
    await listening;
    const cut = () => {
        drop = undefined;
        for (const socket of sockets) socket.destroy();
    };
    return {
        port: (server.address() as net.AddressInfo).port,
        cut,
        get refused() {
            return refused;
        },
        resume(...ignoredHeaders: number[]) {
            drop = ignoredHeaders;
        },
        frames: (header: number) => packets.filter((frame) => frame.header === header),
        publications: (topic: string) =>
            packets.filter(
                ({ header, body }) =>
                    header >> 4 === 3 &&
                    body.subarray(2, 2 + body.readUInt16BE()).toString() === topic
            ),
        close() {
            cut();
            server.close();
        },
    };
}

// Publish directly, not through the cut collector connection. A completed exchange
// means the broker accepted the non-retained message while the collector was away.
async function openPublisher(address: BrokerAddress, clientId: string): Promise<Publisher> {
    let reply: Buffer = Buffer.alloc(0);
    const socket = await Bun.connect({
        hostname: address.host,
        port: address.port,
        socket: {
            data(_, bytes) {
                reply = Buffer.concat([reply, bytes]);
            },
        },
    });
    async function exchange(request: Buffer, expected: number[]) {
        socket.write(request);
        await until(
            () => reply.length >= expected.length,
            `missing MQTT reply ${expected[0]}`,
            5000
        );
        assert.deepEqual(reply, Buffer.from(expected));
        reply = Buffer.alloc(0);
    }
    try {
        await exchange(
            packet(0x10, Buffer.concat([text('MQTT'), Buffer.from([4, 2, 0, 0]), text(clientId)])),
            [0x20, 2, 0, 0]
        );
    } catch (error) {
        socket.end();
        throw error;
    }
    let sequence = 0;
    return {
        async publish(topic: string, qos: 1 | 2, payload: unknown) {
            const id = Buffer.from([0, ++sequence]);
            const body = Buffer.concat([text(topic), id, Buffer.from(JSON.stringify(payload))]);
            await exchange(packet(0x30 | (qos << 1), body), [qos === 1 ? 0x40 : 0x50, 2, ...id]);
            if (qos === 2) await exchange(packet(0x62, id), [0x70, 2, ...id]);
        },
        close() {
            socket.end(Buffer.from([0xe0, 0]));
        },
    };
}

async function verifyOfflineQueue(
    url: string,
    config: { reports: { topic: string; qos: number }[] }
) {
    const brokerUrl = new URL(url);
    assert.equal(brokerUrl.protocol, 'mqtt:');
    const address = { host: brokerUrl.hostname, port: Number(brokerUrl.port) || 1883 };
    const clientId = `${name}-queue`,
        code = `Q${crypto.randomUUID().slice(0, 8)}`,
        targetId = crypto.randomUUID();
    const measurement = `${clientId}/temperature`,
        state = `${clientId}/state`,
        replacement = `${clientId}/replacement`;
    const reports = [
        { ...config.reports[0], topic: measurement, qos: 1 },
        { ...config.reports[1], topic: state, qos: 2 },
    ];
    const proxy = await collectorProxy(address);
    let modelId = '',
        linkId = '',
        deviceId = '';
    let publisher: Publisher | undefined;
    try {
        publisher = await openPublisher(address, `${clientId}-publisher`);
        const { publish } = publisher;
        await ok('POST', '/v1/protocols', {
            protocol: 'MQTT',
            name: clientId,
            enabled: true,
            config: { ...config, topic: measurement, reports },
        });
        modelId = (await db`SELECT id FROM protocol_config WHERE name=${clientId}`)[0].id;
        linkId = await createLink(clientId, targetId, proxy.port);
        deviceId = await createDevice(clientId, code, linkId, targetId, modelId);
        const samples = async () =>
            (await historyFrames(db, deviceId)).flatMap((frame) =>
                [point, enabledPoint]
                    .filter((id) => id in frame.values)
                    .map((id) => ({ id, time: frame.at, value: frame.values[id] }))
            );
        const start = Date.now() - 5000;
        const temperature = (value: number, time: number) =>
            publish(measurement, 1, { devices: [{ code, metrics: { temperature: value }, time }] });
        const enabled = (topic: string, value: boolean, time: number) =>
            publish(topic, 2, { device: code, state: { enabled: value }, time });

        await until(() => {
            const grants = proxy.frames(0x90).flatMap(({ body }) => [...body.subarray(2)]);
            return grants.includes(1) && grants.includes(2);
        }, 'Mosquitto did not grant both report QoS levels');
        await temperature(210, start);
        await until(
            async () => proxy.frames(0x40).length === 1 && (await samples()).length === 1,
            'initial live sample was not collected'
        );

        const subscriptions = proxy.frames(0x90).length;
        proxy.cut();
        await until(() => proxy.refused > 0, 'collector did not attempt to reconnect');
        await temperature(220, start + 1);
        await enabled(state, true, start + 2);
        assert.equal((await samples()).length, 1, 'offline reports bypassed the proxy');

        // Lose PUBACK and stop QoS 2 after Mosquitto received PUBREC but before
        // the collector sees PUBREL. A resumed session now owes DUP and PUBREL.
        const before = proxy.frames(0x20).length;
        proxy.resume(0x40, 0x62);
        await until(
            () => proxy.frames(0x40).length === 2 && proxy.frames(0x62).length === 1,
            'queued reports did not resume through PUBACK and PUBREL'
        );
        proxy.cut();
        proxy.resume(0x70);
        await until(
            () => proxy.frames(0x40).length === 3 && proxy.frames(0x70).length === 1,
            'collector did not finish the retransmitted QoS 1 and QoS 2 exchanges'
        );
        assert.deepEqual(
            proxy.publications(measurement).map((frame) => frame.header),
            [0x32, 0x32, 0x3a],
            'Mosquitto did not retransmit the unacknowledged QoS 1 PUBLISH with DUP'
        );
        assert.deepEqual(
            proxy.publications(state).map((frame) => frame.header),
            [0x34],
            'QoS 2 should resume with PUBREL, not another PUBLISH'
        );
        await until(
            async () => (await samples()).some((row) => row.id === enabledPoint),
            'PUBREL alone did not recover the original QoS 2 payload'
        );

        // Lose PUBCOMP too. A second PUBREL must be acknowledged without a second sample.
        proxy.cut();
        proxy.resume();
        await until(() => proxy.frames(0x70).length === 2, 'repeated PUBREL was not acknowledged');
        assert.equal(proxy.frames(0x62).length, 3);
        assert.deepEqual(
            proxy
                .frames(0x20)
                .slice(before)
                .map(({ body }) => body[0]),
            [1, 1, 1],
            'Mosquitto did not resume the persistent session on each reconnect'
        );
        await temperature(230, start + 3);
        await until(
            async () =>
                proxy.frames(0x40).length === 4 &&
                (await samples()).some((row) => row.time === start + 3),
            'live telemetry stopped after the repeated PUBREL'
        );
        assert.equal(
            proxy.frames(0x90).length,
            subscriptions,
            'resuming an unchanged session unnecessarily replayed subscriptions'
        );
        await ok('PUT', `/v1/protocols/${modelId}`, {
            config: { reports: [reports[0], { ...reports[1], topic: replacement }] },
        });
        await until(
            () => proxy.frames(0xb0).length > 0 && proxy.frames(0x90).length > subscriptions,
            'persistent subscriptions were not synchronized after a topic change'
        );
        assert.equal(proxy.frames(0x20).at(-1)?.body[0], 1, 'topic change reset the session');
        await enabled(state, true, start + 4);
        await enabled(replacement, false, start + 5);
        await until(
            async () => (await samples()).some((row) => row.time === start + 5),
            'replacement topic was not collected'
        );
        assert.equal(proxy.publications(state).length, 1, 'broker kept the retired subscription');
        assert.deepEqual(
            (await samples()).map((row) => [row.id, row.time, row.value]),
            [
                [point, start, 210],
                [point, start + 1, 220],
                [enabledPoint, start + 2, true],
                [point, start + 3, 230],
                [enabledPoint, start + 5, false],
            ],
            'offline delivery, retransmission or subscription sync lost or duplicated a sample'
        );
        console.log(
            'PASS MQTT Mosquitto: offline QoS 1/2, DUP, repeated PUBREL, subscription sync'
        );
    } finally {
        proxy.close();
        publisher?.close();
        try {
            if (deviceId) await http('DELETE', `/v1/devices/${deviceId}`);
            if (linkId) await http('DELETE', `/v1/links/${linkId}`);
            if (modelId) await http('DELETE', `/v1/protocols/${modelId}`);
        } finally {
            // A final Clean Session CONNECT erases the test's persistent broker state.
            if (linkId) (await openPublisher(address, clientId)).close();
        }
    }
}

async function reconnectFixtureSubscribers() {
    const database = new URL(redisUrl).pathname.slice(1) || '0';
    const listing = String(await redis.send('CLIENT', ['LIST', 'TYPE', 'PUBSUB']));
    let disconnected = 0;
    for (const line of listing.trim().split('\n')) {
        const client = Object.fromEntries(
            line
                .trim()
                .split(' ')
                .map((field) => {
                    const separator = field.indexOf('=');
                    return [field.slice(0, separator), field.slice(separator + 1)];
                })
        );
        if (client.db === database && Number(client.sub) > 0) {
            disconnected += Number(await redis.send('CLIENT', ['KILL', 'ID', client.id]));
        }
    }
    assert(disconnected > 0, 'fixture notification subscribers were not connected');
}

try {
    await ensureAuthSession(db, admin);
    const config = {
        identityProperty: 'serial',
        parameters: [
            { name: 'serial', dataType: 'STRING' },
            { name: 'uuid', dataType: 'STRING' },
            { name: 'address', dataType: 'STRING' },
            { name: 'channel', dataType: 'DOUBLE' },
            { name: 'enabled', dataType: 'BOOL' },
            { name: 'metadata', dataType: 'JSON' },
        ],
        storagePolicy: 'report',
        topic: 'factory/telemetry',
        payloadFormat: 'json',
        recordsPath: '/devices',
        identitySource: 'payload',
        deviceCodeField: '/code',
        timeField: '/time',
        timeFormat: 'unix_ms',
        commandTopic: 'factory/commands',
        commandTemplate:
            '{"cmd":"set","device":"$param:serial","control":{"targetTemperature":"$point:温度","enabled":"$point:开关"}}',
        qos: 1,
        derivedPoints: [
            {
                id: derived,
                name: '温度换算',
                kind: 'expression',
                valueType: 'number',
                expression: 'x * 0.1 - 1',
                inputs: [{ alias: 'x', pointId: point }],
                unit: '℃',
                unitMode: 'fixed',
                maxAgeSeconds: 300,
                visible: true,
            },
        ],
        reports: [
            {
                id: crypto.randomUUID(),
                name: '测量',
                topic: 'factory/telemetry',
                qos: 1,
                recordsPath: '/devices',
                identitySource: 'payload',
                deviceCodeField: '/code',
                timeSource: 'payload',
                timeFormat: 'unix_ms',
                reportTemplate:
                    '{"code":"$param:serial","time":"$time","metrics":{"temperature":"$point:温度"}}',
                pointFields: [{ pointId: point, field: '/metrics/temperature' }],
            },
            {
                id: crypto.randomUUID(),
                name: '状态',
                topic: 'factory/state',
                qos: 1,
                identitySource: 'payload',
                deviceCodeField: '/device',
                timeSource: 'payload',
                timeFormat: 'unix_ms',
                reportTemplate:
                    '{"device":"$param:serial","time":"$time","state":{"enabled":"$point:开关"}}',
                pointFields: [{ pointId: enabledPoint, field: '/state/enabled' }],
            },
        ],
        points: [
            {
                id: point,
                name: '温度',
                field: '/metrics/temperature',
                dataType: 'DOUBLE',
                unit: '℃',
                writable: true,
            },
            {
                id: enabledPoint,
                name: '开关',
                field: '/metrics/enabled',
                dataType: 'BOOL',
                writable: true,
            },
        ],
    };
    assert.equal(
        (
            await http(
                'POST',
                '/v1/protocols/preview-mqtt',
                { config, topic: 'factory/telemetry', payload: '{}' },
                false
            )
        ).status,
        401
    );
    for (const invalid of [
        {
            timeSource: 'payload',
            reportTemplate: '{"code":"$param:serial","metrics":{"temperature":"$point:温度"}}',
        },
        { timeSource: 'received' },
        { timeSource: 'payload', timeField: '/wrong' },
        {
            timeSource: 'payload',
            reportTemplate:
                '{"code":"$param:serial","a":"$time","b":"$time","metrics":{"temperature":"$point:温度"}}',
        },
    ]) {
        const rejected = await http('POST', '/v1/protocols', {
            protocol: 'MQTT',
            name: `${name}-invalid-time`,
            config: { ...config, reports: [{ ...config.reports[0], ...invalid }] },
        });
        assert.equal(
            rejected.status,
            400,
            'inconsistent data time selection must fail before saving'
        );
    }
    const preview = await ok('POST', '/v1/protocols/preview-mqtt', {
        config,
        topic: 'factory/telemetry',
        payload: JSON.stringify({
            devices: [{ code: 'D001', metrics: { temperature: 256 }, time }],
        }),
    });
    assert.equal(preview.records[0].deviceCode, 'D001');
    assert.equal(preview.records[0].points[0].value, '256');
    await ok('POST', '/v1/protocols', { protocol: 'MQTT', name, enabled: true, config });
    model = (await db`SELECT id FROM protocol_config WHERE name=${name}`)[0].id;
    link = await createLink(name, target, broker.port);
    for (const code of ['D001', 'D002']) {
        devices.push(await createDevice(name, code, link, target, model));
    }
    type ModbusPoint = {
        id: string;
        readable: boolean;
        operations: { id: string; name: string }[];
    };
    const modbusPoints = (actor = admin): Promise<ModbusPoint[]> =>
        ok('GET', `/v1/modbus-server/devices/${devices[0]}/points`, undefined, actor);
    const card = () => ok('GET', `/v1/devices/${devices[0]}`);
    assert.deepEqual(
        (await card()).cardPointIds,
        [point, enabledPoint, derived],
        'card must include the union of reports and visible derived values'
    );
    assert.equal((await card()).element_count, 3);
    await until(
        async () =>
            (await card()).elements.some(
                (element: { id: string; quality: string }) =>
                    element.id === point && element.quality === 'missing'
            ),
        'report point was not initialized before telemetry'
    );
    const initialPoints = await modbusPoints();
    assert.equal(
        initialPoints.find((element) => element.id === point)?.readable,
        true,
        'an unsampled report point remains readable'
    );
    assert.equal(
        initialPoints.find((element) => element.id === derived)?.readable,
        true,
        'derived points remain readable'
    );
    // 阻塞共享原文写入：不能先暴露任何设备的半条历史，也不能提前确认整包。
    const holder = await db.reserve();
    try {
        await holder`BEGIN`;
        await holder`LOCK TABLE telemetry_packet IN SHARE MODE`;
        published = true;
        for (const socket of clients) telemetry(socket);
        await until(
            async () =>
                (
                    await holder`SELECT 1 FROM pg_locks WHERE relation='telemetry_packet'::regclass
                    AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
                ).length > 0,
            'shared MQTT packet did not reach storage'
        );
        assert.equal(acknowledgements, 0, 'MQTT was acknowledged before storing the shared packet');
        for (const id of devices) {
            assert.deepEqual(await historyFrames(db, id), [], 'shared packet was not atomic');
        }
    } finally {
        await holder`ROLLBACK`;
        holder.release();
    }
    await until(() => acknowledgements >= 2, 'MQTT did not resume after storing the shared packet');
    for (const [index, id] of devices.entries()) {
        const reported = async (key: string) =>
            (await historyFrames(db, id)).find((frame) => key in frame.values);
        await until(async () => !!(await reported(point)), 'MQTT batch did not reach both devices');
        const native = await reported(point);
        assert.equal(native?.protocol, 'MQTT');
        assert.equal(native?.values[point], index === 0 ? 256 : 281);
        assert.equal(native?.at, time);
        // 派生值与原始样本在同一事务中可见。
        const calculated = Number((await reported(derived))?.values[derived]);
        assert(Math.abs(calculated - (index === 0 ? 24.6 : 27.1)) < 0.00001);
    }
    await until(
        async () =>
            (await historyFrames(db, devices[0])).some(
                (frame) => frame.values[enabledPoint] === true
            ),
        'second MQTT report did not use its own mapping'
    );
    const [shared] = await db`SELECT count(DISTINCT f.device_id)::int AS devices,
        count(DISTINCT f.packet_id)::int AS packets, bool_and(f.raw_packets IS NULL AND f.raw_payloads IS NULL) AS normalized
        FROM telemetry_frame f JOIN telemetry_packet p ON p.id=f.packet_id
        WHERE p.payload=decode(${originalPublish}, 'hex')`;
    assert.deepEqual([shared.devices, shared.packets, shared.normalized], [2, 1, true]);
    const statePreview = await ok('POST', '/v1/protocols/preview-mqtt', {
        config,
        topic: 'factory/state',
        payload: JSON.stringify({ device: 'D001', state: { enabled: true }, time }),
        deviceCode: 'D001',
    });
    assert.equal(statePreview.records[0].points.length, 1);
    assert.equal(statePreview.records[0].points[0].id, enabledPoint);
    const connectionKey = `iot:v3:device:connection:${devices[0]}`;
    const previousConnection = await redis.send('HGET', [connectionKey, 'connection_id']);
    const previousAcknowledgements = acknowledgements;
    await ok('PUT', `/v1/protocols/${model}`, { config: { reports: [config.reports[0]] } });
    assert.equal(
        (await ok('GET', `/v1/protocols/${model}`)).config.reports.length,
        1,
        'deleted report survived save'
    );
    await until(async () => {
        const current = await card();
        return (
            JSON.stringify(current.cardPointIds) === JSON.stringify([point, derived]) &&
            current.element_count === 2
        );
    }, 'removing a report did not remove its control-only point from the card');
    const formerlyReported = (await modbusPoints()).find((element) => element.id === enabledPoint);
    assert.equal(
        formerlyReported?.readable,
        false,
        'named reports override the leftover legacy field and previous sample'
    );
    assert.deepEqual(
        formerlyReported?.operations.map((operation) => operation.id),
        [''],
        'legacy control remains selectable without a message ID'
    );
    await until(async () => {
        const connection = await redis.send('HGET', [connectionKey, 'connection_id']);
        return (
            !!connection &&
            connection !== previousConnection &&
            acknowledgements > previousAcknowledgements
        );
    }, 'device did not reconnect and acknowledge telemetry after report configuration changed');
    const command = await ok('POST', `/v1/devices/${devices[0]}/commands`, {
        idempotency_key: crypto.randomUUID(),
        elements: [
            { elementId: point, value: '15' },
            { elementId: enabledPoint, value: '0' },
        ],
    });
    assert.equal(command.command_ids.length, 1, 'one MQTT message must have one acknowledgement');
    await until(async () => commands === 1, 'MQTT command was not sent');
    await until(
        async () =>
            (await db`SELECT status FROM command_operation WHERE id=${command.command_ids[0]}`)[0]
                ?.status === 'SUCCEEDED',
        'MQTT command did not complete after PUBACK'
    );
    const requestPoint = crypto.randomUUID();
    const responseConfig = {
        ...config,
        commandTopic: '',
        commandTemplate: '',
        commands: [
            {
                id: commandMessageId,
                name: '设置并确认',
                topic: 'factory/commands',
                template:
                    '{"requestId":"$point:请求编号","address":"$param:address","deviceUuid":"$param:uuid","deviceCode":"$param:serial","channel":"$param:channel","enabled":"$param:enabled","metadata":"$param:metadata","cmd":"set","value":"$point:温度"}',
                requiredPointIds: [point, requestPoint],
                response: {
                    topic: 'factory/{param:serial}/result',
                    matchFields: ['/requestId', '/address', '/cmd'],
                    codeField: '/body/code',
                    successCode: 0,
                    timeoutMs: 1000,
                },
            },
        ],
        points: [
            { ...config.points[0], writable: true },
            { ...config.points[1], writable: false },
            { id: requestPoint, name: '请求编号', field: '', dataType: 'DOUBLE', writable: true },
        ],
    };
    const reportConnection = await redis.send('HGET', [connectionKey, 'connection_id']);
    await ok('PUT', `/v1/protocols/${model}`, { config: responseConfig });
    await until(async () => {
        const connection = await redis.send('HGET', [connectionKey, 'connection_id']);
        return resultSubscriptions >= 2 && !!connection && connection !== reportConnection;
    }, 'result subscriptions and device connection were not projected');
    await until(
        async () =>
            (await card()).elements.some((element: { id: string }) => element.id === requestPoint),
        'control parameter was not projected'
    );
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${viewer},${viewer},'unused-test-password')`;
    await ensureAuthSession(db, viewer);
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:device:query","iot:device:command"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${crypto.randomUUID()},${viewer},${role})`;
    const sharePath = `/v1/devices/${devices[0]}/shares`;
    const share = { subject_type: 'user', subject_id: viewer };
    await ok('PUT', sharePath, { shares: [{ ...share, access_level: 'view' }] });
    const from = encodeURIComponent(new Date(time - 1).toISOString());
    const to = encodeURIComponent(new Date(time + 1).toISOString());
    const historyPath = `/v1/devices/${devices[0]}/history?startTime=${from}&endTime=${to}`;
    const raw = async (actor: string) => {
        const history: { list: { values: Record<string, unknown>; rawPayloadHex: string[] }[] } =
            await ok('GET', historyPath, undefined, actor);
        const row = history.list.find((record) => point in record.values);
        assert(row, 'device values disappeared when filtering a shared MQTT packet');
        return row.rawPayloadHex;
    };
    assert.deepEqual(await raw(admin), [originalPublish]);
    assert.deepEqual(await raw(viewer), [], 'partial grant exposed a second device');
    const peerShare = `/v1/devices/${devices[1]}/shares`;
    await ok('PUT', peerShare, { shares: [{ ...share, access_level: 'view' }] });
    assert.deepEqual(await raw(viewer), [originalPublish]);
    await ok('PUT', peerShare, { shares: [] });
    assert.deepEqual(await raw(viewer), [], 'revocation retained shared packet access');
    const viewPoints = await modbusPoints(viewer);
    assert(
        !viewPoints.some((element) => element.id === requestPoint),
        'a view grant must not expose a control-only point'
    );
    assert.equal(viewPoints.find((element) => element.id === point)?.readable, true);
    await ok('PUT', sharePath, { shares: [{ ...share, access_level: 'operate' }] });
    const operatePoints = await modbusPoints(viewer);
    const controlOnly = operatePoints.find((element) => element.id === requestPoint);
    assert.equal(controlOnly?.readable, false, 'a control-only parameter is write-only');
    assert.deepEqual(controlOnly?.operations, [{ id: commandMessageId, name: '设置并确认' }]);
    const reportAndCommand = operatePoints.find((element) => element.id === point);
    assert.equal(
        reportAndCommand?.readable,
        true,
        'a point present in both contracts remains readable'
    );
    assert.deepEqual(
        reportAndCommand?.operations.map((operation) => operation.id),
        [commandMessageId]
    );
    let requestNumber = 1000;
    const submit = () =>
        ok('POST', `/v1/devices/${devices[0]}/commands`, {
            idempotency_key: crypto.randomUUID(),
            mqttMessageId: commandMessageId,
            elements: [
                { elementId: point, value: '15' },
                { elementId: requestPoint, value: String(++requestNumber) },
            ],
        });
    const status = async (id: string) =>
        (await db`SELECT status,reason FROM command_operation WHERE id=${id}`)[0];
    const reply = (body: unknown, topic = 'factory/D001/result') => {
        assert(pendingResult);
        pendingResult.socket.write(
            packet(
                0x32,
                Buffer.concat([text(topic), Buffer.from([0, 7]), Buffer.from(JSON.stringify(body))])
            )
        );
    };
    pendingResult = undefined;
    const confirmed = await submit();
    await until(async () => !!pendingResult, 'generic control not published');
    assert.notEqual(
        (await status(confirmed.command_ids[0])).status,
        'SUCCEEDED',
        'PUBACK reported execution success'
    );
    const sent = pendingResult!.payload;
    assert.equal(sent.deviceUuid, 'user-D001');
    assert.equal(sent.deviceCode, 'D001');
    assert.equal(sent.address, 'A001');
    assert.equal(sent.channel, 2);
    assert.equal(sent.enabled, true);
    assert.deepEqual(sent.metadata, { type: 'water' });
    reply({ ...sent, requestId: 1, body: { code: 0 } });
    reply({ ...sent, body: { code: 0 } }, 'factory/D002/result');
    await Bun.sleep(100);
    assert.notEqual(
        (await status(confirmed.command_ids[0])).status,
        'SUCCEEDED',
        'unmatched reply completed command'
    );
    reply({ ...sent, body: { code: 0, response_hex: '0103020000B844' } });
    await until(
        async () => (await status(confirmed.command_ids[0])).status === 'SUCCEEDED',
        'device success was not persisted'
    );
    assert(
        (await status(confirmed.command_ids[0])).reason.includes('0103020000B844'),
        'result detail lost'
    );
    pendingResult = undefined;
    const rejected = await submit();
    await until(async () => !!pendingResult, 'second control not published');
    assert.notEqual(pendingResult!.payload.requestId, sent.requestId, 'command ID reused');
    reply({ ...pendingResult!.payload, body: { code: 1, msg: 'timeout', response_hex: null } });
    await until(
        async () => (await status(rejected.command_ids[0])).status === 'FAILED',
        'device failure was not persisted'
    );
    pendingResult = undefined;
    const expired = await submit();
    await until(async () => !!pendingResult, 'timeout control not published');
    const beforeTimeout = commands;
    await until(
        async () => (await status(expired.command_ids[0])).status === 'UNKNOWN',
        'missing result did not become unconfirmed'
    );
    await Bun.sleep(1100);
    assert.equal(commands, beforeTimeout, 'control was automatically replayed');
    // A lost notification is recovered by draining durable entries on reconnect.
    await redis.send('XADD', [
        'iot:v3:command-result',
        '*',
        'command_id',
        expired.command_ids[0],
        'device_id',
        devices[0],
        'device_code',
        'D001',
        'success',
        '1',
        'result_state',
        'SUCCEEDED',
        'message_id',
        crypto.randomUUID(),
        'reason',
        'fixture_delayed_result',
    ]);
    await reconnectFixtureSubscribers();
    await until(
        async () => (await status(expired.command_ids[0])).status === 'SUCCEEDED',
        'result with a missing wake notification was not consumed after reconnect'
    );
    await ok('PUT', `/v1/protocols/${model}`, {
        config: { pointVisibility: { [point]: false } },
    });
    await until(
        async () =>
            JSON.stringify((await card()).cardPointIds) === JSON.stringify([enabledPoint, derived]),
        'explicitly hidden report point remained on the card'
    );
    await ok('POST', '/v1/protocols', {
        protocol: 'MQTT',
        name: `${name}-legacy`,
        config: {
            ...config,
            reports: undefined,
            reportTemplate: config.reports[0].reportTemplate,
            points: [...config.points, responseConfig.points[2]],
        },
    });
    legacyModel = (await db`SELECT id FROM protocol_config WHERE name=${`${name}-legacy`}`)[0].id;
    await ok('PUT', `/v1/devices/${devices[0]}`, { protocol_config_id: legacyModel });
    await until(
        async () =>
            JSON.stringify((await card()).cardPointIds) ===
            JSON.stringify([point, enabledPoint, derived]),
        'legacy single-message field mappings were not included on the card'
    );
    const legacyPoints = await modbusPoints();
    assert.equal(
        legacyPoints.find((element) => element.id === enabledPoint)?.readable,
        true,
        'legacy field mapping does not require a named report'
    );
    assert(
        !legacyPoints.some((element) => element.id === requestPoint),
        'a point with no report field and no matching control is not exposed'
    );
    console.log(
        `PASS MQTT integration: two devices, telemetry, legacy PUBACK, generic parameters, matched device success/failure, timeout without replay, missed result wake recovery`
    );
    const brokerUrl = Bun.env.OPEN_MQTT_BROKER_URL ?? Bun.env.IOT_TEST_MQTT_URL;
    if (brokerUrl) await verifyOfflineQueue(brokerUrl, config);
    else
        console.log(
            'SKIP MQTT offline queue: set IOT_TEST_MQTT_URL to an anonymous Mosquitto broker'
        );
} finally {
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${viewer}`;
    await db`DELETE FROM sys_user_role WHERE user_id=${viewer}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM sys_user WHERE id=${viewer}`;
    for (const device of devices) await http('DELETE', `/v1/devices/${device}`);
    if (link) await http('DELETE', `/v1/links/${link}`);
    if (model) await http('DELETE', `/v1/protocols/${model}`);
    if (legacyModel) await http('DELETE', `/v1/protocols/${legacyModel}`);
    for (const socket of clients) socket.end();
    broker.stop(true);
    redis.close();
    await db.close();
}
