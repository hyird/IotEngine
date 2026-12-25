import assert from 'node:assert/strict';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';

// 只使用隔离数据库、Redis 和 API；覆盖真实 WebSocket、投影、历史写入。
const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const uuid = () => crypto.randomUUID();
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
function integer(input: number | bigint) {
    let value = BigInt(input);
    const result: number[] = [];
    do {
        let byte = Number(value & 127n);
        value >>= 7n;
        if (value) byte |= 128;
        result.push(byte);
    } while (value);
    return Buffer.from(result);
}
function field(tag: number, value: number | bigint | string | Buffer) {
    if (typeof value === 'number' || typeof value === 'bigint')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const data = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(data.length), data]);
}
function decode(data: Buffer) {
    let position = 0;
    const read = () => {
        let value = 0n,
            shift = 0n;
        for (;;) {
            const byte = data[position++];
            assert(byte !== undefined);
            value |= BigInt(byte & 127) << shift;
            if (!(byte & 128)) return value;
            shift += 7n;
        }
    };
    const fields = new Map<number, bigint | Buffer>();
    while (position < data.length) {
        const tag = Number(read());
        if ((tag & 7) === 0) fields.set(tag >> 3, read());
        else {
            assert.equal(tag & 7, 2);
            const size = Number(read());
            fields.set(tag >> 3, data.subarray(position, position + size));
            position += size;
        }
    }
    return fields;
}
const node = uuid(),
    platform = '00000000-0000-7000-8000-000000000001';
const admin = ADMIN_USER_ID;
const token = await issueAccessToken(db, admin, { username: 'debug-test' });
// Renewing a debug lease without changing the switch must not create a revision.
async function debugSwitch(scope: string, id: string, enabled: boolean, queues = true) {
    const [before] =
        await db`SELECT status->'config'->>'desiredVersion' AS revision FROM edge_node WHERE id=${node}`;
    const plural = scope === 'device' ? 'devices' : scope === 'link' ? 'links' : scope;
    const response = await fetch(`${apiBase}/v1/${plural}/${id}/debug`, {
        method: 'PUT',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled }),
    });
    const body = await response.text();
    assert.equal(response.status, 200, body);
    assert.equal(JSON.parse(body).code, 0, body);
    const [after] =
        await db`SELECT status->'config'->>'desiredVersion' AS revision FROM edge_node WHERE id=${node}`;
    if (queues)
        assert(
            BigInt(after.revision ?? 0) > BigInt(before.revision ?? 0),
            `${scope} debug switch must queue a new edge configuration, including when disabled`
        );
    else
        assert.equal(
            after.revision,
            before.revision,
            `unchanged ${scope} debug switch queued another edge configuration`
        );
}
async function queryDetails(path: string) {
    const response = await fetch(apiBase + path, {
        headers: { Authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(15000),
    });
    assert.equal(response.status, 200);
    const result = await response.json();
    assert.equal(result.code, 0);
    return result.data;
}
type DebugRound = {
    id: string;
    history_id?: unknown;
    storage_status?: unknown;
    parsed_json?: unknown;
    packets: {
        payload_hex: string;
        transport_status: string;
        edge_node_id: string;
        edge_node_name: string;
    }[];
};
async function liveSnapshot<T>(path: string, eventName: string): Promise<T> {
    const stream = await openSnapshotSubscription(path, token);
    try {
        for (;;) {
            const event = await stream.next();
            assert.notEqual(event.event, 'error', event.data);
            if (event.event !== eventName) continue;
            const reply = JSON.parse(event.data) as { code: number; data: T };
            assert.equal(reply.code, 0, event.data);
            return reply.data;
        }
    } finally {
        await stream.close();
    }
}
const baseImei = `99${String(Math.floor(Math.random() * 1e12)).padStart(12, '0')}`;
let checksum = 0;
for (let index = 0; index < 14; ++index) {
    let digit = Number(baseImei[index]) * (index % 2 ? 2 : 1);
    if (digit > 9) digit -= 9;
    checksum += digit;
}
const imei = baseImei + String((10 - (checksum % 10)) % 10);
const nodeName = `调试边缘节点-${imei}`;
let socket: WebSocket | undefined;
const devices: string[] = [];
const uploadKey = `test:telemetry-upload:${uuid()}`;
try {
    const source = await Bun.file('service/features/edge/acquisition/acquisition.entity.h').text();
    const script = source.match(/kStoreTelemetryPartScript = R"lua\(([\s\S]*?)\)lua"/)?.[1];
    assert(script, 'missing telemetry upload script');
    const store = (index: number, content: string, signature = 'metadata') =>
        redis.send('EVAL', [script, '1', uploadKey, signature, String(index), '2', content]);
    assert.equal(await store(1, 'second'), 0);
    assert.equal(await store(1, 'second'), 0);
    assert.equal(
        await redis.send('TTL', [uploadKey]),
        -1,
        'unfinished acknowledged parts must survive long outages'
    );
    assert.equal(await store(1, 'conflicting'), -1);
    assert.equal(await store(0, 'first', 'other-device'), -1);
    assert.deepEqual(await store(0, 'first'), ['first', 'second']);
    console.log(
        'PASS Redis out-of-order parts, duplicate retry, conflict rejection and durable partial state'
    );

    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${imei},'approved')`;
    await db`UPDATE edge_node SET name=${nodeName} WHERE id=${node}`;
    let epoch = 0n,
        sequence = 1n;
    const envelope = (tag: number, payload: Buffer) =>
        Buffer.concat([
            field(1, 6),
            field(2, bytes(uuid())),
            field(3, bytes(node)),
            field(4, bytes(platform)),
            field(5, epoch),
            field(6, Date.now()),
            field(8, sequence++),
            field(tag, payload),
        ]);
    const acknowledgements: string[] = [];
    const commits = new Map<bigint, Buffer>();
    let pong = 0n;
    const throughPing = async () => {
        const nonce = sequence;
        pong = 0n;
        socket!.send(envelope(80, field(1, nonce)));
        await until(
            () => pong === nonce,
            'gateway did not process the preceding records',
            5000,
            10
        );
    };
    const expectAcks = async (...ids: string[]) => {
        await until(
            () => acknowledgements.length >= ids.length,
            `missing telemetry ACK for ${ids.join(', ')}`,
            5000,
            10
        );
        assert.deepEqual(
            acknowledgements,
            ids.map((id) => bytes(id).toString('hex'))
        );
        acknowledgements.length = 0;
    };
    const connectOnce = async () => {
        socket?.close();
        epoch = 0n;
        sequence = 1n;
        acknowledgements.length = 0;
        commits.clear();
        const peer = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
        socket = peer;
        peer.binaryType = 'arraybuffer';
        await new Promise<void>((resolve, reject) => {
            const timeout = setTimeout(() => reject(Error('Hello timeout')), 10000);
            peer.onopen = () =>
                peer.send(
                    envelope(
                        20,
                        Buffer.concat([
                            field(1, imei),
                            field(2, 'fixture'),
                            field(3, '0.3.70'),
                            field(23, 1),
                        ])
                    )
                );
            peer.onerror = () => {
                clearTimeout(timeout);
                reject(Error('WebSocket failed'));
            };
            peer.onclose = () => {
                clearTimeout(timeout);
                reject(Error('WebSocket closed before Hello'));
            };
            peer.onmessage = (event) => {
                if (peer !== socket) return;
                const message = decode(Buffer.from(event.data as ArrayBuffer));
                if (message.has(21)) {
                    epoch = message.get(5) as bigint;
                    clearTimeout(timeout);
                    resolve();
                }
                if (message.has(32)) {
                    const commit = message.get(32) as Buffer;
                    commits.set(decode(commit).get(1) as bigint, commit);
                }
                if (message.has(80)) peer.send(envelope(81, message.get(80) as Buffer));
                if (message.has(81)) pong = decode(message.get(81) as Buffer).get(1) as bigint;
                if (message.has(41)) {
                    assert.equal(message.get(5), epoch, 'telemetry ACK crossed sessions');
                    const ack = message.get(41) as Buffer;
                    assert.equal(ack.length, 18, 'expected one 16-byte record ID per ACK');
                    acknowledgements.push((decode(ack).get(1) as Buffer).toString('hex'));
                }
            };
        });
        return peer;
    };
    const connect = async (protocols = [1, 2, 3, 4, 5, 6]) => {
        const deadline = Date.now() + 20000;
        for (;;) {
            try {
                const peer = await connectOnce();
                peer.send(envelope(26, field(7, Buffer.from(protocols))));
                return;
            } catch (error) {
                if (Date.now() >= deadline) throw error;
                await Bun.sleep(200);
            }
        }
    };
    await connect();
    await until(async () => {
        const [row] =
            await db`SELECT capability->>'deviceConfig' AS supported FROM edge_node WHERE id=${node}`;
        const [capability] =
            await db`SELECT jsonb_array_length(capability->'protocols') AS count FROM edge_node WHERE id=${node}`;
        return row.supported === 'true' && Number(capability.count) === 6;
    }, 'edge device configuration capability was not projected');
    // Tasks issued before the upgrade can still receive 0.3.70 replies.
    const modem = uuid();
    const platformTask = uuid();
    await db`INSERT INTO edge_task(id,node_id,task_type,status,created_by) VALUES
        (${modem},${node},'modem','running',${admin}),
        (${platformTask},${node},'platform_upsert','running',${admin})`;
    assert(socket);
    socket.send(envelope(65, Buffer.concat([field(1, bytes(modem)), field(3, 'wrong task type')])));
    for (const state of [3, 4]) {
        socket.send(
            envelope(
                67,
                Buffer.concat([field(1, bytes(modem)), field(3, state), field(5, 'test.apn')])
            )
        );
    }
    socket.send(envelope(65, Buffer.concat([field(1, bytes(platformTask)), field(3, 'rejected')])));
    await until(async () => {
        const [row] =
            await db`SELECT status, result, completed_at FROM edge_task WHERE id=${platformTask}`;
        return row.status === 'failed' && row.result.message === 'rejected' && !!row.completed_at;
    }, 'legacy platform failure was not projected');
    const [completed] =
        await db`SELECT status,result,completed_at FROM edge_task WHERE id=${modem}`;
    assert.equal(completed.status, 'succeeded');
    assert.equal(completed.result.apn, 'test.apn');
    assert(completed.completed_at);
    console.log('PASS legacy modem and platform task completion, type fencing and late replies');
    // Network changes can break the link before the final result. The same node
    // may settle that task on reconnect, but cannot resume another firmware session.
    const retiredEpoch = epoch;
    const retiredLease = await redis.get(`iot:edge:session:${node}`);
    assert(retiredLease);
    await connect();
    await throughPing();
    const currentLease = await redis.get(`iot:edge:session:${node}`);
    assert(currentLease && currentLease !== retiredLease && epoch !== retiredEpoch);
    const otherNode = uuid();
    const legacyFirmware = uuid();
    try {
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status)
            VALUES(${otherNode},${uuid()},${imei},'approved')`;
        for (const kind of ['network', 'firmware'] as const) {
            const accepted = kind === 'network' ? 'succeeded' : 'accepted';
            const cases = [
                [node, 'pending', {}, accepted],
                [node, 'pending', { delivery: uuid() }, 'pending'],
                [
                    node,
                    'running',
                    { sessionEpoch: retiredEpoch.toString() },
                    kind === 'network' ? 'succeeded' : 'running',
                ],
                [otherNode, 'running', { sessionEpoch: epoch.toString() }, 'running'],
                [node, 'running', { sessionEpoch: epoch.toString() }, accepted],
            ] as const;
            const ids = cases.map((_, i) => (kind === 'firmware' && !i ? legacyFirmware : uuid()));
            for (const [i, [owner, status, request]] of cases.entries()) {
                await db`INSERT INTO edge_task(id,node_id,task_type,status,request,created_by)
                    VALUES(${ids[i]},${owner},${kind},${status},${request}::jsonb,${admin})`;
                socket.send(
                    envelope(
                        kind === 'network' ? 61 : 63,
                        Buffer.concat([field(1, bytes(ids[i])), field(2, 1)])
                    )
                );
            }
            await throughPing();
            const rows = await db`SELECT id,status,result FROM edge_task
                WHERE node_id IN (${node},${otherNode}) AND task_type=${kind}`;
            for (const [i, [, before, , expected]] of cases.entries()) {
                const row = rows.find((entry) => entry.id === ids[i]);
                assert.equal(row?.status, expected, `${kind} receipt ${i}`);
                if (before === expected) assert.deepEqual(row.result, {});
            }
            // This marker only tests that a receipt cannot claim an unsent task.
            // It is not a sealed command for the next Hello to decrypt and send.
            await db`DELETE FROM edge_task WHERE id=${ids[1]}`;
        }
        const deadline = Date.now() + 60_000;
        const ioCases = [
            ['pending', currentLease, 'pending'],
            ['running', retiredLease, 'running'],
            ['running', currentLease, 'succeeded'],
        ] as const;
        const ids = ioCases.map(() => uuid());
        for (const [i, [status, session]] of ioCases.entries()) {
            const channel = `do${i}`;
            const request = { session, channel, value: true, startBeforeMs: deadline };
            await db`INSERT INTO edge_task(id,node_id,task_type,status,request,created_by)
                VALUES(${ids[i]},${node},'io',${status},${request}::jsonb,${admin})`;
            socket.send(
                envelope(
                    52,
                    Buffer.concat([field(1, bytes(ids[i])), field(2, 3), field(8, channel)])
                )
            );
        }
        await throughPing();
        const rows = await db`SELECT id,status,result FROM edge_task
            WHERE node_id=${node} AND task_type='io'`;
        for (const [i, [before, , expected]] of ioCases.entries()) {
            const row = rows.find((entry) => entry.id === ids[i]);
            assert.equal(row?.status, expected, `IO receipt ${i}`);
            if (before === expected) assert.deepEqual(row.result, {});
        }
        await connect();
        socket.send(envelope(63, Buffer.concat([field(1, bytes(legacyFirmware)), field(2, 5)])));
        await throughPing();
        assert.equal(
            (await db`SELECT status FROM edge_task WHERE id=${legacyFirmware}`)[0].status,
            'accepted',
            'a successor took over a legacy firmware transfer'
        );
    } finally {
        await db`DELETE FROM edge_task WHERE node_id=${node} AND task_type IN ('network','firmware','io')`;
        await db`DELETE FROM edge_node WHERE id=${otherNode}`;
    }
    for (const [protocol, protocolNumber] of [
        ['SL651', 1],
        ['Modbus', 2],
        ['S7', 3],
        ['MC', 4],
        ['FINS', 5],
        ['DLT645', 6],
    ] as const) {
        const device = uuid(),
            link = uuid(),
            model = uuid(),
            report = uuid(),
            point = uuid();
        devices.push(device);
        const endpoint = {
            transport: 'tcp',
            mode: 'TCP Client',
            interface: 'eth0',
            ip: '127.0.0.1',
            port: 55190 + protocolNumber,
        };
        await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
            VALUES(${model},${model},${protocol},'{"storagePolicy":"report"}'::jsonb,${admin})`;
        await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,edge_node_id,status)
            VALUES(${link},${link},${protocol},${endpoint}::jsonb,${admin},'edge',${node},'disabled')`;
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
            VALUES(${device},${device},${link},${model},'{"device_code":"1"}'::jsonb,${admin})`;
        let linkDebug = false;
        let deviceDebug = false;
        for (const [linkOn, deviceOn] of [
            [false, false],
            [true, false],
            [true, true],
            [false, true],
            [false, false],
        ]) {
            await debugSwitch('link', link, linkOn, linkOn !== linkDebug);
            linkDebug = linkOn;
            await debugSwitch('device', device, deviceOn, deviceOn !== deviceDebug);
            deviceDebug = deviceOn;
            const view = await queryDetails(`/v1/devices/${device}`);
            assert.equal(view.debug_enabled, deviceOn);
            assert.equal(view.link_debug_enabled, linkOn);
            // Edge links are listed by their derived "<node name> · <protocol>" name.
            const links = await liveSnapshot<{ list: { id: string; debug_enabled: boolean }[] }>(
                `/v1/links/events?keyword=${encodeURIComponent(nodeName)}&protocol=${protocol}`,
                'links'
            );
            const linkView = links.list.find((item) => item.id === link);
            assert(linkView);
            assert.equal(linkView.debug_enabled, linkOn);
            const packetId = uuid();
            const trace = Buffer.concat([
                field(1, bytes(packetId)),
                field(2, bytes(link)),
                field(3, bytes(device)),
                field(5, Date.now()),
                field(6, Buffer.from('AABBCC', 'hex')),
                field(7, 1),
                field(8, 'RX'),
                field(10, 'received'),
                field(14, bytes(packetId)),
            ]);
            const key = `iot:debug:v4:device:${device}`;
            const linkKey = `iot:debug:v4:link:${link}`;
            const before = Number(await redis.send('ZCARD', [key]));
            const linkBefore = Number(await redis.send('ZCARD', [linkKey]));
            socket!.send(envelope(42, trace));
            if (deviceOn)
                await until(
                    async () => Number(await redis.send('ZCARD', [key])) === before + 1,
                    'device debug packet was not captured'
                );
            if (linkOn)
                await until(
                    async () => Number(await redis.send('ZCARD', [linkKey])) === linkBefore + 1,
                    'link debug packet was not captured'
                );
            await Bun.sleep(150);
            assert.equal(
                Number(await redis.send('ZCARD', [key])),
                before + Number(deviceOn),
                'link switch must not enable device capture'
            );
            assert.equal(
                Number(await redis.send('ZCARD', [linkKey])),
                linkBefore + Number(linkOn),
                'device switch must not enable link capture'
            );
            const packets = await liveSnapshot<DebugRound[]>(
                `/v1/devices/events?debugDeviceId=${device}`,
                'packets'
            );
            assert.equal(packets.length, deviceOn ? before + 1 : before);
            if (packets.length) {
                assert.equal(packets[0].packets[0].payload_hex, 'AABBCC');
                assert.equal(packets[0].packets[0].transport_status, 'received');
            }
        }
        assert.equal(
            (await db`SELECT debug_enabled FROM device WHERE id=${device}`)[0].debug_enabled,
            false
        );
        console.log(
            `PASS ${protocol}: independent link/device debug switches, capture gating and separate authorized views`
        );
        const observed = Date.now();
        const temperature = (value: number) =>
            field(
                9,
                Buffer.concat([
                    field(1, point),
                    field(2, 'temperature'),
                    field(3, 'C'),
                    field(4, Buffer.concat([field(1, 3), field(4, value)])),
                ])
            );
        const values = temperature(42);
        const raw = [Buffer.from('7E7E0100FF', 'hex'), Buffer.from('7E7E020000', 'hex')];
        const packetIds = raw.map(() => uuid());
        await debugSwitch('device', device, true);
        for (let index = 0; index < raw.length; index++) {
            socket!.send(
                envelope(
                    42,
                    Buffer.concat([
                        field(1, bytes(packetIds[index])),
                        field(2, bytes(link)),
                        field(3, bytes(device)),
                        field(5, observed),
                        field(6, raw[index]),
                        field(7, 1),
                        field(8, 'RX'),
                        field(10, 'received'),
                        field(14, bytes(report)),
                    ])
                )
            );
            await until(
                async () =>
                    Number(
                        await redis.send('EXISTS', [
                            `iot:debug:v4:packet:${node}:${packetIds[index]}`,
                        ])
                    ) === 1,
                'raw packet missing'
            );
        }
        // Parse result arrives before any historical upload and carries only this response's value.
        for (let index = 0; index < packetIds.length; index++) {
            const decoded = Buffer.concat([
                field(1, point),
                field(2, 'temperature'),
                field(3, 'C'),
                field(4, Buffer.concat([field(1, 3), field(4, 42 + index)])),
            ]);
            socket!.send(
                envelope(
                    42,
                    Buffer.concat([
                        field(1, bytes(packetIds[index])),
                        field(2, bytes(link)),
                        field(3, bytes(device)),
                        field(5, observed),
                        field(7, 1),
                        field(8, 'RX'),
                        field(14, bytes(report)),
                        field(16, decoded),
                    ])
                )
            );
            await until(
                async () =>
                    !!(await redis.send('HGET', [
                        `iot:debug:v4:packet:${node}:${packetIds[index]}`,
                        'parsed_json',
                    ])),
                'standalone debug parsing missing'
            );
        }
        assert.equal(
            Number(
                (
                    await db`SELECT count(*)::int AS n FROM telemetry_frame WHERE device_id=${device}`
                )[0].n
            ),
            0,
            'debug event wrote history'
        );
        const record = (id: string, additions: Buffer[], sampledAt = observed) =>
            Buffer.concat([
                field(1, bytes(id)),
                field(2, bytes(device)),
                field(3, bytes(link)),
                field(4, protocolNumber),
                field(5, '32'),
                field(7, 'UP'),
                field(8, sampledAt),
                field(12, bytes(model)),
                ...additions,
            ]);
        const send = (data: Buffer) => socket!.send(envelope(40, field(1, data)));
        {
            const ids = [uuid(), uuid(), uuid()];
            const parts = ids.map((id, index) =>
                record(id, [
                    field(15, bytes(report)),
                    field(16, index),
                    field(17, 3),
                    ...(index === 0
                        ? [values]
                        : [field(14, raw[index - 1]), field(18, bytes(packetIds[index - 1]))]),
                ])
            );
            send(parts[2]);
            send(parts[0]);
            send(parts[2]);
            const key = `iot:edge:telemetry-upload:${node}:${device}:${report}`;
            await throughPing();
            await expectAcks(ids[2], ids[0]);
            assert.equal(await redis.send('HLEN', [key]), 4, 'parts were not staged');
            assert.equal(await redis.send('TTL', [key]), -1);
            assert.equal(
                (await db`SELECT 1 FROM telemetry_frame WHERE device_id=${device}`).length,
                0,
                'partial upload became history'
            );
            await connect();
            if (protocol === 'SL651') {
                // 挡住历史写入；Pong 表明网关已处理末片及其重传，不依赖固定等待时间。
                await db.begin(async (tx) => {
                    await tx`LOCK TABLE telemetry_frame IN SHARE MODE`;
                    const complete = async () => {
                        send(parts[1]);
                        send(parts[1]);
                        await throughPing();
                        assert.deepEqual(acknowledgements, [], 'ACK before history commit');
                        assert.equal(await redis.send('HLEN', [key]), 5);
                        assert.equal(await redis.send('HGET', [key, 'done']), null);
                    };
                    await complete();
                    await until(
                        async () =>
                            (
                                await tx`SELECT 1 FROM pg_locks WHERE NOT granted
                                    AND relation='telemetry_frame'::regclass
                                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`
                            ).length > 0,
                        'history write did not reach the blocked transaction',
                        5000,
                        10
                    );
                    // 旧会话未拿到回执就断开，新会话只重发尚未确认的那一片。
                    const previous = epoch;
                    await connect();
                    assert.notEqual(epoch, previous);
                    await complete();
                });
            } else {
                send(parts[1]);
            }
            await expectAcks(ids[1]);
            assert.equal(
                (await db`SELECT id FROM telemetry_frame WHERE device_id=${device}`)[0]?.id,
                report,
                'final part ACK did not follow the assembled report commit'
            );
            assert.equal(await redis.send('HGET', [key, 'done']), '1');
            assert(Number(await redis.send('TTL', [key])) > 0);
            assert.equal(await redis.send('HLEN', [key]), 1);
            if (protocol === 'SL651') {
                // 传输层按 record_id 缓存回执；同会话重发越过限频后应能补到末片 ACK。
                await until(
                    () => {
                        if (acknowledgements.length) return true;
                        send(parts[1]);
                        return false;
                    },
                    'completed part remained permanently in flight',
                    5000,
                    200
                );
                await expectAcks(ids[1]);
            }
            await connect();
            for (const part of parts) send(part);
            await throughPing();
            await expectAcks(...ids);
            assert.equal(await redis.send('HLEN', [key]), 1, 'replay reopened a completed upload');
            if (protocol === 'SL651') {
                const invalid = uuid();
                const invalidKey = `iot:edge:telemetry-upload:${node}:${device}:${invalid}`;
                const id = uuid();
                // 分片到齐但缺少原始报文：v6 终止重传，不得冒充已入库。
                send(record(id, [field(15, bytes(invalid)), field(17, 1), values]));
                await expectAcks(id);
                assert.equal(await redis.send('HGET', [invalidKey, 'done']), null);
                assert.equal(await redis.send('HGET', [invalidKey, 'discarded']), '1');
                assert.equal(
                    (
                        await db`SELECT 1 FROM telemetry_frame WHERE device_id=${device} AND id=${invalid}`
                    ).length,
                    0
                );

                const missing = uuid();
                const missingKey = `iot:edge:telemetry-upload:${node}:${device}:${missing}`;
                try {
                    // 快照暂不可用：不能丢弃已收齐的分片，也不能发成功回执。
                    send(
                        record(uuid(), [
                            field(15, bytes(missing)),
                            field(17, 1),
                            field(14, raw[0]),
                            field(21, Buffer.alloc(32, 1)),
                        ])
                    );
                    await until(
                        () => socket!.readyState === WebSocket.CLOSED,
                        'missing snapshot did not stop the session',
                        5000
                    );
                    assert.deepEqual(acknowledgements, []);
                    assert.equal(await redis.send('HEXISTS', [missingKey, 'part:0']), 1);
                    assert.equal(await redis.send('TTL', [missingKey]), -1);
                } finally {
                    await redis.send('DEL', [missingKey, invalidKey]);
                }
                await connect();
            }
        }
        // 后续采样作为处理屏障，确保前面的重复上传已经经过历史消费。
        const barrier = uuid();
        send(
            record(
                barrier,
                [
                    values,
                    ...raw.map((value) => field(14, value)),
                    ...raw.map(() => field(18, bytes(uuid()))),
                ],
                observed + 1
            )
        );
        await expectAcks(barrier);
        await until(
            async () =>
                (
                    await db`SELECT 1 FROM telemetry_frame WHERE device_id=${device}
            AND report_time=to_timestamp(${observed + 1}/1000.0)`
                ).length === 1,
            'history replay barrier missing'
        );
        const acquisitions = (await historyFrames(db, device)).filter(
            (frame) => frame.at === observed
        );
        assert.equal(acquisitions.length, 1);
        assert.deepEqual(
            acquisitions[0].rawPayloads,
            raw.map((value) => value.toString('hex').toUpperCase())
        );
        assert.equal(acquisitions[0].id, report);
        assert.equal(acquisitions[0].modelId, model);
        assert.equal(acquisitions[0].protocol, protocol);
        assert.equal(acquisitions[0].source, 'edge');
        assert.deepEqual(acquisitions[0].values, { [point]: 42 });
        for (const packetId of packetIds) {
            const key = `iot:debug:v4:packet:${node}:${packetId}`;
            assert.equal(await redis.send('HGET', [key, 'storage_status']), null);
            assert.equal(
                JSON.parse((await redis.send('HGET', [key, 'parsed_json'])) as string).values[point]
                    .value,
                42 + packetIds.indexOf(packetId),
                'history overwrote packet result'
            );
            assert.equal(
                await redis.send('HGET', [key, 'payload_hex']),
                raw[packetIds.indexOf(packetId)].toString('hex').toUpperCase()
            );
            assert.equal(await redis.send('HGET', [key, 'history_id']), null);
        }
        const rounds = await liveSnapshot<DebugRound[]>(
            `/v1/devices/events?debugDeviceId=${device}`,
            'packets'
        );
        const round = rounds.find((entry) => entry.id === report);
        assert(round);
        assert.equal(round.packets.length, 2, 'history updates must not duplicate packet rows');
        for (const packet of round.packets) {
            assert.equal(packet.edge_node_id, node);
            assert.equal(packet.edge_node_name, nodeName);
        }
        const linkRounds = await liveSnapshot<DebugRound[]>(
            `/v1/links/events?keyword=${encodeURIComponent(nodeName)}&protocol=${protocol}&debugLinkId=${link}`,
            'packets'
        );
        const linkRound = linkRounds.find((entry) => entry.id === report);
        assert.equal(linkRound, undefined, 'device-only debugging must not add a link acquisition');
        assert.equal(round.history_id, undefined);
        assert.equal(round.storage_status, undefined);
        assert.equal(round.parsed_json, undefined);
        socket!.send(
            envelope(
                42,
                Buffer.concat([
                    field(1, bytes(uuid())),
                    field(2, bytes(link)),
                    field(3, bytes(device)),
                    field(5, Date.now()),
                    field(7, 1),
                    field(8, 'RX'),
                    field(14, bytes(report)),
                    field(15, 'success'),
                ])
            )
        );
        await until(
            async () =>
                (await redis.send('HGET', [`iot:debug:v4:acquisition:${report}`, 'state'])) ===
                'success',
            'round completion missing'
        );
        socket!.send(
            envelope(
                42,
                Buffer.concat([
                    field(1, bytes(uuid())),
                    field(2, bytes(link)),
                    field(3, bytes(device)),
                    field(5, Date.now()),
                    field(7, 1),
                    field(8, 'RX'),
                    field(14, bytes(report)),
                    field(15, 'failed'),
                ])
            )
        );
        await Bun.sleep(100);
        assert.equal(
            await redis.send('HGET', [`iot:debug:v4:acquisition:${report}`, 'state']),
            'success',
            'late completion regressed round state'
        );
        console.log(
            `PASS ${protocol}: WebSocket → projection → one historical record, raw array and normalized values; round state and packet identities`
        );
        if (protocol === 'DLT645') {
            const details = () => queryDetails(`/v1/devices/${device}`);
            const status = (state: string) =>
                Buffer.concat([
                    field(1, bytes(device)),
                    field(2, state),
                    field(3, 'route'),
                    field(4, 1),
                    field(6, Date.now()),
                ]);
            const desired = async () => {
                const [row] =
                    await db`SELECT status->'config'->>'desiredVersion' AS revision FROM edge_node WHERE id=${node}`;
                return BigInt(row.revision);
            };
            const applied = await desired();
            await until(() => commits.has(applied), 'current snapshot was not delivered');
            const commit = commits.get(applied);
            assert(commit && socket);
            const digest = decode(commit).get(2) as Buffer;
            socket.send(envelope(33, commit));
            socket.send(envelope(27, field(1, status('connected'))));
            await throughPing();
            const [revision] =
                await db`SELECT status FROM edge_config_revision WHERE node_id=${node} AND revision=${applied.toString()}::bigint`;
            assert.equal(revision.status, 'applied');
            const previous = await details();
            assert(previous.reportTime);
            assert.equal(previous.connected, true);
            assert.equal(previous.edgeStatus.clientCount, 1);
            assert(previous.edgeStatus.lastActivityAt);

            // A 已应用，B 只下发未确认。带 A 摘要的迟到记录虽更新，但只能进入历史。
            await debugSwitch('device', device, false);
            const pending = await desired();
            await until(() => commits.has(pending), 'replacement snapshot was not delivered');
            const replay = (id: string, state: string, at: number) =>
                record(
                    id,
                    [
                        temperature(84),
                        field(11, status(state)),
                        field(14, raw[0]),
                        field(18, bytes(uuid())),
                        field(21, digest),
                    ],
                    at
                );
            const historical = uuid();
            const sampled = Date.now();
            send(replay(historical, 'disconnected', sampled));
            await expectAcks(historical);
            const afterReplay = await details();
            assert.equal(afterReplay.connected, true, 'history changed live TCP status');
            assert.equal(afterReplay.reportTime, previous.reportTime, 'history moved latest time');
            assert.deepEqual(
                afterReplay.elements,
                previous.elements,
                'history overwrote latest values'
            );
            assert.equal(
                (await historyFrames(db, device)).find((frame) => frame.id === historical)
                    ?.backfill,
                true
            );

            // 拒绝已到网关，但写回 B 要等行锁，跨过 1500ms 投递截止。仍须恢复 A 的实时解码。
            await db.begin(async (tx) => {
                await tx`SELECT revision FROM edge_config_revision WHERE node_id=${node}
                    AND revision=${pending.toString()}::bigint FOR UPDATE`;
                assert(socket);
                socket.send(envelope(34, Buffer.concat([field(1, pending), field(2, 'fixture')])));
                await until(
                    async () =>
                        (
                            await tx`SELECT 1 FROM pg_locks WHERE NOT granted
                            AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`
                        ).length > 0,
                    'configuration rejection did not wait for the locked revision'
                );
                await Bun.sleep(1700);
            });
            await throughPing();
            const [declined] = await db`SELECT status FROM edge_config_revision
                WHERE node_id=${node} AND revision=${pending.toString()}::bigint`;
            assert.equal(declined.status, 'rejected');
            const fallback = uuid();
            send(replay(fallback, 'disconnected', Date.now()));
            await expectAcks(fallback);
            assert.equal(
                (await details()).connected,
                false,
                'late rejection hid the applied decoder'
            );
            assert.equal(
                (await historyFrames(db, device)).find((frame) => frame.id === fallback)?.backfill,
                false
            );

            // 重新产生未确认的 B，保留原有重连降级场景。
            await debugSwitch('device', device, true);
            await debugSwitch('device', device, false);
            const replacement = await desired();
            assert(replacement > pending);
            await until(() => commits.has(replacement), 'new candidate was not delivered');
            // 新会话未携带本地版本，能力降级使当前候选被拒。恢复 A 而非最新的 B。
            await connect([1, 2, 3, 4, 5]);
            await throughPing();
            const [rejected] =
                await db`SELECT status->'config'->>'state' AS state FROM edge_node WHERE id=${node}`;
            assert.equal(rejected.state, 'rejected');
            const fresh = await details();
            assert.equal(fresh.connected, false, 'a new session inherited the old route');
            assert.deepEqual(fresh.edgeStatus, { state: 'connecting' });
            const restored = uuid();
            send(replay(restored, 'connected', Date.now()));
            await expectAcks(restored);
            const current = await details();
            assert.equal(
                current.connected,
                true,
                'rejected candidate hid the last applied decoder'
            );
            assert.notEqual(current.reportTime, previous.reportTime);
            assert.equal(
                (await historyFrames(db, device)).find((frame) => frame.id === restored)?.backfill,
                false
            );
        }
    }
} finally {
    socket?.close();
    await redis.send('DEL', [
        uploadKey,
        ...devices.map((id) => `iot:runtime:edge:${node}:device:${id}`),
    ]);
    await db`DELETE FROM edge_task WHERE node_id=${node} AND task_type IN ('modem','platform_upsert')`;
    for (const device of devices) await db`UPDATE device SET deleted_at=NOW() WHERE id=${device}`;
    await db.close();
    redis.close();
}
