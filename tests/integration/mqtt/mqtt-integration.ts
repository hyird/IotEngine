import assert from 'node:assert/strict';
import { once } from 'node:events';
import net from 'node:net';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';

const db = new Bun.SQL(databaseUrl);
const admin = ADMIN_USER_ID;
const viewer = crypto.randomUUID(),
    role = crypto.randomUUID();
const token = (actor: string) =>
    signAccessToken(actor, { username: actor === admin ? 'admin' : actor });
const point = crypto.randomUUID(),
    enabledPoint = crypto.randomUUID(),
    target = crypto.randomUUID(),
    derived = crypto.randomUUID();
const name = `mqtt-${crypto.randomUUID()}`;
let link = '',
    model = '',
    legacyModel = '',
    acknowledgements = 0,
    commands = 0;
const commandMessageId = crypto.randomUUID();
let disconnectAfterPubcomp = false;
type Subscriber = {
    pending: Buffer;
    filters: Set<string>;
    receipts: Set<number>;
    commandId?: number;
};
let subscriber: Bun.Socket<Subscriber> | undefined;
let pendingResult:
    | {
          socket: Bun.Socket<Subscriber>;
          payload: Record<string, unknown>;
      }
    | undefined;
const devices: string[] = [];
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
function telemetry(socket: Bun.Socket<Subscriber>) {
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
    if (!socket.data.filters.has('factory/state')) return;
    socket.write(
        packet(
            0x34,
            Buffer.concat([
                text('factory/state'),
                Buffer.from([0, 8]),
                Buffer.from(JSON.stringify({ device: 'D001', state: { enabled: true }, time })),
            ])
        )
    );
}
const broker = Bun.listen<Subscriber>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(socket) {
            socket.data = { pending: Buffer.alloc(0), filters: new Set(), receipts: new Set() };
        },
        data(socket, data) {
            const buffer = Buffer.concat([socket.data.pending, data]);
            socket.data.pending = readPackets(buffer, (header, body) => {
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
                                'factory/shared/result',
                            ].includes(filter)
                        );
                        socket.data.filters.add(filter);
                        const qos =
                            filter === 'factory/state' ||
                            (filter === 'factory/telemetry' && disconnectAfterPubcomp)
                                ? 2
                                : 1;
                        assert.equal(body[offset + 2 + size], qos);
                        granted.push(qos);
                        offset += 3 + size;
                    }
                    subscriber = socket;
                    socket.write(packet(0x90, Buffer.from([body[0], body[1], ...granted])));
                    telemetry(socket);
                } else if (header === 0x50) {
                    assert.equal(body.readUInt16BE(), 8, 'unexpected PUBREC');
                    socket.write(packet(0x62, body));
                } else if (header === 0x40 || header === 0x70) {
                    const id = body.readUInt16BE();
                    assert.equal(header, id === 8 ? 0x70 : 0x40);
                    if (id === 8) assert(socket.data.receipts.has(7), 'PUBCOMP overtook PUBACK');
                    assert(!socket.data.receipts.has(id), `duplicate acknowledgement ${id}`);
                    socket.data.receipts.add(id);
                    if (id === 7 || id === 8) ++acknowledgements;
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
                    assert.equal(header, disconnectAfterPubcomp ? 0x34 : 0x32);
                    const id = body.subarray(2 + size, 4 + size);
                    if (disconnectAfterPubcomp) {
                        socket.data.commandId = id.readUInt16BE();
                        socket.write(packet(0x50, id));
                    } else socket.write(packet(0x40, id));
                } else if (header === 0x62) {
                    assert(disconnectAfterPubcomp);
                    assert.equal(body.readUInt16BE(), socket.data.commandId);
                    socket.end(packet(0x70, body));
                } else throw Error(`unexpected MQTT packet ${header}`);
            });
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
    const config = {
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
    };
    // 设备配齐后才启用链路，避免用不完整的设备范围订阅并接收同一份原文。
    await ok('POST', '/v1/links', { ...config, status: 'disabled' });
    const [{ id }] = await db`SELECT id FROM link WHERE name=${name}`;
    return { id, config };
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
        const queueLink = await createLink(clientId, targetId, proxy.port);
        linkId = queueLink.id;
        deviceId = await createDevice(clientId, code, linkId, targetId, modelId);
        await ok('PUT', `/v1/links/${linkId}`, queueLink.config);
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
                qos: 2,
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
    const batchLink = await createLink(name, target, broker.port);
    link = batchLink.id;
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
    const checkShared = async (frames: number) => {
        const packets = await db`SELECT upper(encode(p.payload, 'hex')) AS payload, p.device_ids,
            count(f.id)::int AS frames, count(DISTINCT f.device_id)::int AS devices,
            bool_and(f.raw_packets IS NULL AND f.raw_payloads IS NULL) AS normalized
            FROM telemetry_packet p LEFT JOIN telemetry_frame f ON f.packet_id=p.id
            WHERE p.device_ids ?| ARRAY[${devices[0]},${devices[1]}]::text[]
            GROUP BY p.id`;
        assert.equal(packets.length, frames ? 1 : 0, 'unexpected shared MQTT packet count');
        if (!frames) return;
        const [shared] = packets;
        assert.equal(shared.payload, originalPublish);
        assert.deepEqual(new Set(shared.device_ids), new Set(devices));
        assert.deepEqual(
            [shared.frames, shared.devices, shared.normalized],
            [frames, frames, true]
        );
    };

    // 首次插帧触发约束错误，迫使同一 PUBLISH 分批重试。序列不随事务回滚。
    const probe = `frame_retry_${devices[0].replaceAll('-', '')}`;
    try {
        await db.unsafe(`CREATE SEQUENCE ${probe}`);
        await db.unsafe(`CREATE FUNCTION ${probe}() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE attempt bigint := nextval('${probe}');
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM telemetry_packet WHERE id=NEW.packet_id) THEN
                    RAISE EXCEPTION 'missing shared packet before frame';
                END IF;
                IF attempt = 1 THEN
                    RAISE EXCEPTION 'injected frame rejection' USING ERRCODE = '23514';
                END IF;
                PERFORM pg_advisory_xact_lock(hashtextextended('${probe}', attempt));
                RETURN NEW;
            END $$`);
        await db.unsafe(`CREATE TRIGGER ${probe} BEFORE INSERT ON telemetry_frame FOR EACH ROW
            WHEN (NEW.packet_id IS NOT NULL AND NEW.device_id IN ('${devices[0]}','${devices[1]}'))
            EXECUTE FUNCTION ${probe}()`);

        await db.begin(async (tx) => {
            const waiting = async () => {
                const blocked = await tx`SELECT 1 FROM pg_locks WHERE locktype='advisory'
                    AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`;
                return blocked.length > 0;
            };
            await tx`SELECT pg_advisory_xact_lock(hashtextextended(${probe}, 3))`;
            await tx`SAVEPOINT first_frame`;
            await tx`SELECT pg_advisory_xact_lock(hashtextextended(${probe}, 2))`;
            await ok('PUT', `/v1/links/${link}`, batchLink.config);

            // 首批已回滚，重试尚未提交，不能留下游离原文或历史。
            await until(waiting, 'MQTT did not retry the failed frame transaction');
            assert.equal(acknowledgements, 0, 'MQTT acknowledged a rolled-back batch');
            await checkShared(0);
            for (const id of devices) {
                assert.deepEqual(await historyFrames(db, id), [], 'rolled-back frame was visible');
            }

            // 只放行第一台设备。原文与首帧同时可见，授权仍覆盖整包，ACK 还要等另一台。
            await tx`ROLLBACK TO SAVEPOINT first_frame`;
            await until(waiting, 'second MQTT frame did not reach storage');
            await checkShared(1);
            assert.equal(acknowledgements, 0, 'MQTT acknowledged a partial PUBLISH');
        });
        await until(() => acknowledgements === 2, 'MQTT did not acknowledge both reports');
        await checkShared(2);
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${probe} ON telemetry_frame`);
        await db.unsafe(`DROP FUNCTION IF EXISTS ${probe}()`);
        await db.unsafe(`DROP SEQUENCE IF EXISTS ${probe}`);
    }

    // 模拟 PUBACK 丢失：相同标识的 DUP 必须再次确认，但不能替换原文或重复写帧。
    const committed = await Promise.all(devices.map((id) => historyFrames(db, id)));
    const publishing = subscriber;
    assert(publishing);
    publishing.data.receipts.delete(7);
    const duplicate = Buffer.from(originalPublish, 'hex');
    duplicate[0] |= 0x08;
    publishing.write(duplicate);
    await until(() => publishing.data.receipts.has(7), 'missing PUBACK for MQTT redelivery');
    await checkShared(2);
    for (const [index, id] of devices.entries()) {
        const frames = await historyFrames(db, id);
        assert.deepEqual(frames, committed[index], 'MQTT redelivery changed committed history');
        const reported = frames.filter((frame) => point in frame.values);
        assert.equal(reported.length, 1, 'MQTT retry lost or duplicated a device report');
        const [native] = reported;
        assert.equal(native.protocol, 'MQTT');
        assert.equal(native.values[point], index === 0 ? 256 : 281);
        assert.equal(native.at, time);
        assert.deepEqual(native.rawPayloads, [originalPublish]);
        const calculated = frames.find((frame) => derived in frame.values);
        assert(calculated);
        assert(
            Math.abs(Number(calculated.values[derived]) - (index === 0 ? 24.6 : 27.1)) < 0.00001
        );
        if (index === 0) {
            assert(
                frames.some((frame) => frame.values[enabledPoint] === true),
                'second MQTT report did not use its own mapping'
            );
        }
    }
    const statePreview = await ok('POST', '/v1/protocols/preview-mqtt', {
        config,
        topic: 'factory/state',
        payload: JSON.stringify({ device: 'D001', state: { enabled: true }, time }),
        deviceCode: 'D001',
    });
    assert.equal(statePreview.records[0].points.length, 1);
    assert.equal(statePreview.records[0].points[0].id, enabledPoint);
    const previousConnection = subscriber;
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
    await until(
        async () =>
            !!subscriber &&
            subscriber !== previousConnection &&
            subscriber.data.receipts.has(7) &&
            (await card()).connected === true,
        'device did not reconnect and acknowledge telemetry after report configuration changed'
    );
    assert.deepEqual(subscriber?.data.filters, new Set(['factory/telemetry']));
    const sendControl = () =>
        ok('POST', `/v1/devices/${devices[0]}/commands`, {
            idempotency_key: crypto.randomUUID(),
            elements: [
                { elementId: point, value: '15' },
                { elementId: enabledPoint, value: '0' },
            ],
        });
    const command = await sendControl();
    assert.equal(command.command_ids.length, 1, 'one MQTT message must have one acknowledgement');
    await until(async () => commands === 1, 'MQTT command was not sent');
    await until(
        async () =>
            (await db`SELECT status FROM command_operation WHERE id=${command.command_ids[0]}`)[0]
                ?.status === 'SUCCEEDED',
        'MQTT command did not complete after PUBACK'
    );
    const qos1Connection = subscriber;
    disconnectAfterPubcomp = true;
    await ok('PUT', `/v1/protocols/${model}`, {
        config: { reports: [{ ...config.reports[0], qos: 2 }] },
    });
    await until(
        async () =>
            !!subscriber &&
            subscriber !== qos1Connection &&
            subscriber.data.receipts.has(7) &&
            (await card()).connected === true,
        'collector did not switch to the QoS 2 connection'
    );
    const confirmedConnection = subscriber;
    const qos2 = await sendControl();
    await until(
        async () =>
            (await db`SELECT status FROM command_operation WHERE id=${qos2.command_ids[0]}`)[0]
                ?.status === 'SUCCEEDED',
        'EOF during the PUBCOMP checkpoint lost a completed QoS 2 command'
    );
    await until(
        () => !!subscriber && subscriber !== confirmedConnection && subscriber.data.receipts.has(7),
        'collector did not resume delivery after PUBCOMP and EOF'
    );
    assert.equal(commands, 2, 'a completed control was replayed after EOF');
    disconnectAfterPubcomp = false;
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
    const reportConnection = subscriber;
    await ok('PUT', `/v1/protocols/${model}`, { config: responseConfig });
    await until(
        async () =>
            !!subscriber &&
            subscriber !== reportConnection &&
            subscriber.data.receipts.has(8) &&
            (await card()).connected === true,
        'result subscriptions and device connection were not projected'
    );
    assert.deepEqual(
        subscriber?.data.filters,
        new Set([
            'factory/telemetry',
            'factory/state',
            'factory/D001/result',
            'factory/D002/result',
        ])
    );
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
    const submit = (device = devices[0], requestId = ++requestNumber) =>
        ok('POST', `/v1/devices/${device}/commands`, {
            idempotency_key: crypto.randomUUID(),
            mqttMessageId: commandMessageId,
            elements: [
                { elementId: point, value: '15' },
                { elementId: requestPoint, value: String(requestId) },
            ],
        });
    const status = async (id: string) =>
        (await db`SELECT status,reason FROM command_operation WHERE id=${id}`)[0];
    let replyId = 8;
    const reply = async (body: unknown, topic = 'factory/D001/result') => {
        assert(pendingResult);
        const { socket } = pendingResult;
        const id = ++replyId;
        socket.write(
            packet(
                0x32,
                Buffer.concat([
                    text(topic),
                    Buffer.from([0, id]),
                    Buffer.from(JSON.stringify(body)),
                ])
            )
        );
        await until(() => socket.data.receipts.has(id), `missing PUBACK for device reply ${id}`);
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
    await reply({ ...sent, requestId: 1, body: { code: 0 } });
    await reply({ ...sent, body: { code: 0 } }, 'factory/D002/result');
    assert.notEqual(
        (await status(confirmed.command_ids[0])).status,
        'SUCCEEDED',
        'unmatched reply completed command'
    );
    await reply({ ...sent, body: { code: 0, response_hex: '0103020000B844' } });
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
    await reply({
        ...pendingResult!.payload,
        body: { code: 1, msg: 'timeout', response_hex: null },
    });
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
    // 设备回执超时后不重发。迟到的 PUBLISH 仍完成协议握手，但已没有在途命令可关联。
    await reply({ ...pendingResult!.payload, body: { code: 0 } });
    await Bun.sleep(1100);
    assert.equal(commands, beforeTimeout, 'control was automatically replayed');
    // 观察端错过实时通知后重连，初始快照应包含已结算的真实结果。
    const commandIds = [confirmed, rejected, expired].map((result) => result.command_ids[0]);
    const events = await openSnapshotSubscription(
        `/v1/devices/events?commandIds=${commandIds.join(',')}`,
        token(admin)
    );
    try {
        let event = await events.next();
        while (event.event !== 'commands' && event.event !== 'error') event = await events.next();
        assert.equal(event.event, 'commands', event.data);
        const snapshot = JSON.parse(event.data);
        assert.equal(snapshot.code, 0);
        assert.deepEqual(
            snapshot.data.statuses.map((row: { command_id: string; status: string }) => [
                row.command_id,
                row.status,
            ]),
            [
                [commandIds[0], 'SUCCEEDED'],
                [commandIds[1], 'FAILED'],
                [commandIds[2], 'UNKNOWN'],
            ]
        );
    } finally {
        await events.close();
    }

    // 两台设备复用回执 Topic 时，设备管理 ID 并不在回执的匹配条件内。
    const sharedTopic = 'factory/shared/result';
    const sharedControl = responseConfig.commands[0];
    await ok('PUT', `/v1/protocols/${model}`, {
        config: {
            ...responseConfig,
            commands: [
                {
                    ...sharedControl,
                    response: {
                        ...sharedControl.response,
                        topic: sharedTopic,
                        matchFields: ['/requestId'],
                        timeoutMs: 30000,
                    },
                },
            ],
        },
    });
    await until(
        async () =>
            !!subscriber &&
            subscriber.data.filters.has(sharedTopic) &&
            subscriber.data.receipts.has(8) &&
            (await ok('GET', `/v1/devices/${devices[1]}`)).connected === true,
        'shared reply subscription was not activated'
    );
    pendingResult = undefined;
    const beforeShared = commands;
    const sharedId = ++requestNumber;
    const owner = await submit(devices[0], sharedId);
    await until(() => !!pendingResult, 'shared command was not published');
    const collision = await submit(devices[1], sharedId);
    await until(
        async () => (await status(collision.command_ids[0])).status === 'REJECTED',
        'indistinguishable command for another device was not rejected'
    );
    assert.equal(commands, beforeShared + 1, 'ambiguous command reached the Broker');
    await reply({ requestId: sharedId, body: { code: 0 } }, sharedTopic);
    await until(
        async () => (await status(owner.command_ids[0])).status === 'SUCCEEDED',
        'shared reply failed to settle the original command'
    );
    assert.equal((await status(collision.command_ids[0])).status, 'REJECTED');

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
        `PASS MQTT integration: atomic shared packet and frame retries, QoS 1 redelivery, ordered PUBACK/PUBCOMP, generic parameters, matched device success/failure, timeout without replay, command snapshot recovery`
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
    broker.stop(true);
    await db.close();
}
