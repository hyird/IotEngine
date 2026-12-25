import assert from 'node:assert/strict';
import { DebugOperationError, EdgeDebugConnection } from '../../../web/lib/edge_debug_connection';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl),
    redis = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001',
    admin = ADMIN_USER_ID;
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
let token = await issueAccessToken(db, admin, { sessionId: crypto.randomUUID() });
function integer(input: bigint | number) {
    let n = BigInt(input);
    const output: number[] = [];
    do {
        let byte = Number(n & 127n);
        n >>= 7n;
        if (n) byte |= 128;
        output.push(byte);
    } while (n);
    return Buffer.from(output);
}
function field(tag: number, value: bigint | number | string | Buffer) {
    if (typeof value === 'bigint' || typeof value === 'number')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const buffer = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(buffer.length), buffer]);
}
function decode(data: Buffer) {
    const result = new Map<number, bigint | Buffer>();
    let position = 0;
    const read = () => {
        let n = 0n,
            shift = 0n;
        for (;;) {
            const b = data[position++];
            assert(b !== undefined);
            n |= BigInt(b & 127) << shift;
            if (!(b & 128)) return n;
            shift += 7n;
        }
    };
    while (position < data.length) {
        const key = Number(read()),
            wire = key & 7;
        if (!wire) result.set(key >> 3, read());
        else if (wire === 2) {
            const n = Number(read());
            result.set(key >> 3, data.subarray(position, position + n));
            position += n;
        } else if (wire === 1 || wire === 5) {
            const n = wire === 1 ? 8 : 4;
            result.set(key >> 3, data.subarray(position, position + n));
            position += n;
        } else throw Error(`invalid wire ${wire}`);
    }
    return result;
}
let connections = 0;
const channel = new EdgeDebugConnection(() => {
    connections++;
    return new WebSocket(apiBase.replace('http:', 'ws:') + '/v1/edge-nodes/debug');
});
channel.configureSessionRestore(async () => {
    await channel.request('edge.debug.authenticate', { token }, { anonymous: true });
});
async function rejected(operation: Promise<unknown>, code: number) {
    await assert.rejects(
        operation,
        (error) => error instanceof DebugOperationError && error.code === code
    );
}
function imei() {
    const base = '99' + String(Math.floor(Math.random() * 1e12)).padStart(12, '0');
    let sum = 0;
    for (let i = 0; i < 14; i++) {
        let n = Number(base[i]) * (i % 2 ? 2 : 1);
        if (n > 9) n -= 9;
        sum += n;
    }
    return base + String((10 - (sum % 10)) % 10);
}
async function pubsubClients() {
    const clients = String(await redis.send('CLIENT', ['LIST', 'TYPE', 'PUBSUB']));
    return new Set(
        clients
            .trim()
            .split('\n')
            .filter(Boolean)
            .map((line) =>
                line
                    .split(' ')
                    .find((field) => field.startsWith('id='))!
                    .slice(3)
            )
    );
}
const node = crypto.randomUUID(),
    identity = imei();
let socket: WebSocket | undefined;
let release: (() => void) | undefined;
try {
    await until(
        async () => (await fetch(apiBase + '/internal/health/ready')).status === 200,
        'workers not ready'
    );
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    let sequence = 1n,
        epoch = 0n,
        eventSequence = 0;
    const commands: Map<number, bigint | Buffer>[] = [];
    const envelope = (tag: number, payload: Buffer) =>
        Buffer.concat([
            field(1, 6),
            field(2, bytes(crypto.randomUUID())),
            field(3, bytes(node)),
            field(4, bytes(platform)),
            field(5, epoch),
            field(6, Date.now()),
            field(8, sequence++),
            field(tag, payload),
        ]);
    socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('Hello timeout')), 10000);
        socket!.onopen = () =>
            socket!.send(
                envelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'fixture'),
                        field(3, 'serial-test'),
                        field(23, 1),
                    ])
                )
            );
        socket!.onerror = () => reject(Error('node WebSocket error'));
        socket!.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                epoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) socket!.send(envelope(81, message.get(80) as Buffer));
            if (message.has(86)) commands.push(decode(message.get(86) as Buffer));
        };
    });
    socket.send(envelope(26, field(8, 1)));
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->>'serialDebug'='true'`
            ).length > 0,
        'serial capability missing'
    );
    await db`INSERT INTO edge_node_resource(node_id,kind,resource_key,available)
        VALUES(${node},'serial','/dev/ttyS1',true)`;
    assert.equal(
        (await fetch(apiBase + '/v1/channel')).status,
        404,
        'universal business route remains'
    );
    for (const event of [
        'auth.login',
        'auth.refresh',
        'auth.logout',
        'auth.me.subscribe',
        'device.create',
    ]) {
        await rejected(channel.request(event, {}), 10003);
    }
    // Event table of the debug WebSocket: before authentication every edge debug
    // event exists (authentication validates its body, the others require login);
    // business events stay HTTP and are unknown here.
    const anonymous = new WebSocket(apiBase.replace('http:', 'ws:') + '/v1/edge-nodes/debug');
    const answers = new Map<string, number | undefined>();
    anonymous.onmessage = (event) => {
        const reply = JSON.parse(String(event.data)) as { id: string; error?: { code: number } };
        answers.set(reply.id, reply.error?.code);
    };
    const opened = Promise.withResolvers<void>();
    anonymous.onopen = () => opened.resolve();
    anonymous.onerror = () => opened.reject(Error('debug WebSocket failed'));
    await opened.promise;
    const expected: Record<string, number> = {
        'edge.debug.authenticate': 10001,
        'device.list': 10003,
    };
    for (const event of [
        'edge.serial.open',
        'edge.serial.command',
        'edge.serial.events.subscribe',
        'edge.serial.close',
        'edge.terminal.open',
        'edge.terminal.events.subscribe',
        'edge.terminal.write',
        'edge.terminal.resize',
        'edge.terminal.keepalive',
        'edge.terminal.output.ack',
        'edge.terminal.close',
    ])
        expected[event] = 11004;
    const sent: Record<string, string> = {};
    for (const event of Object.keys(expected)) {
        sent[event] = crypto.randomUUID();
        anonymous.send(JSON.stringify({ id: sent[event], event, data: {} }));
    }
    await until(
        async () => answers.size === Object.keys(expected).length,
        'debug events were not answered'
    );
    for (const [event, code] of Object.entries(expected))
        assert.equal(answers.get(sent[event]), code, event);
    let closeCode: number | undefined;
    anonymous.onclose = (event) => {
        closeCode = event.code;
    };
    for (let i = 0; i < 32; ++i) {
        anonymous.send(
            JSON.stringify({ id: crypto.randomUUID(), event: 'edge.serial.open', data: {} })
        );
    }
    anonymous.send(new Uint8Array([0]));
    await until(async () => closeCode !== undefined, 'debug replies blocked the close handshake');
    assert.equal(closeCode, 1002, 'a data write raced the debug protocol close');
    const sessionId = (
        await channel.request<{ id: string }>('edge.serial.open', { id: node, path: '/dev/ttyS1' })
    ).id;
    const session = { id: node, sessionId };
    const sendCommand = (command: unknown) =>
        channel.request('edge.serial.command', { ...session, command });
    const events: {
        kind: string;
        requestId?: number;
        hex?: string;
        manual?: boolean;
        sequence?: number;
    }[] = [];
    const existingSubscribers = await pubsubClients();
    release = channel.subscribe<{ events: typeof events }>(
        'edge.serial.events.subscribe',
        session,
        {
            next: (data) => {
                events.push(...data.events);
            },
            error: (error) => {
                throw error;
            },
        }
    );
    await until(async () => commands.length > 0, 'serial open not delivered');
    const open = commands[0];
    assert.equal((open.get(3) as Buffer).toString(), 'open');
    const id = open.get(1) as Buffer;
    const settings = Buffer.concat([
        field(1, '/dev/ttyS1'),
        field(2, 9600),
        field(3, 8),
        field(4, 1),
        field(5, 'none'),
    ]);
    const emit = (kind: string, requestId: number, manual: boolean, data = Buffer.alloc(0)) =>
        socket!.send(
            envelope(
                87,
                Buffer.concat([
                    field(1, id),
                    field(2, requestId),
                    field(3, kind),
                    field(4, Number(manual)),
                    field(5, data.length ? 'RX' : ''),
                    field(6, data),
                    field(7, Date.now()),
                    field(9, ++eventSequence),
                    field(11, settings),
                ])
            )
        );
    emit('state', 1, false);
    await until(async () => events.some((e) => e.kind === 'state'), 'open state not delivered');
    const outputSubscribers = [...(await pubsubClients())].filter(
        (id) => !existingSubscribers.has(id)
    );
    assert.equal(
        outputSubscribers.length,
        0,
        'serial output must multiplex onto the Worker LiveHub without opening a dedicated Redis connection'
    );
    const intruder = new EdgeDebugConnection(
        () => new WebSocket(apiBase.replace('http:', 'ws:') + '/v1/edge-nodes/debug')
    );
    intruder.configureSessionRestore(async () => {
        await intruder.request('edge.debug.authenticate', { token }, { anonymous: true });
    });
    try {
        await rejected(
            intruder.request('edge.serial.command', {
                ...session,
                command: { action: 'write', requestId: 2, hex: 'FF' },
            }),
            17028
        );
    } finally {
        intruder.reset();
    }
    await sendCommand({
        action: 'manual',
        requestId: 2,
        baudRate: 9600,
        dataBits: 8,
        stopBits: 1,
        parity: 'none',
        rs485: false,
    });
    await until(async () => commands.some((c) => c.get(2) === 2n), 'manual command not delivered');
    emit('state', 2, true);
    await until(
        async () => events.some((e) => e.requestId === 2 && e.manual),
        'manual state missing'
    );
    await sendCommand({ action: 'write', requestId: 3, hex: '00FF0A80' });
    await until(async () => commands.some((c) => c.get(2) === 3n), 'write not delivered');
    assert.equal(
        (commands.find((c) => c.get(2) === 3n)!.get(5) as Buffer).toString('hex'),
        '00ff0a80'
    );
    emit('data', 0, true, Buffer.from([0, 255, 10, 128]));
    emit('sent', 3, true);
    await until(async () => events.some((e) => e.kind === 'sent'), 'write acknowledgement missing');
    assert(events.some((e) => e.hex === '00FF0A80'));
    // Kill all Worker LiveHub Pub/Sub connections to prove multiplexed serial
    // output recovers and drains all burst data without dropping the session.
    for (const subscriberId of await pubsubClients()) {
        assert.equal(await redis.send('CLIENT', ['KILL', 'ID', subscriberId]), 1);
    }
    for (let index = 0; index < 40; index++) emit('data', 0, true, Buffer.alloc(1024, index));
    await until(
        async () => events.filter((event) => event.kind === 'data').length === 41,
        'burst serial data was lost'
    );
    await rejected(sendCommand({ action: 'write', requestId: 3, hex: '00FF0A80' }), 17028);
    assert.equal(commands.filter((command) => command.get(2) === 3n).length, 1);
    assert.equal(
        new Set(events.map((event) => event.sequence)).size,
        events.length,
        'event cursor replayed old serial data'
    );
    assert.equal(connections, 1, 'serial control and events opened more than one connection');
    // Monitor ignores parity. Pad this known field to exercise the nested
    // command limit independently of the larger request and session envelope.
    const monitor = { action: 'monitor', requestId: 4, parity: '' };
    monitor.parity = 'x'.repeat(4096 - JSON.stringify(monitor).length);
    await rejected(sendCommand({ ...monitor, parity: monitor.parity + 'x' }), 10001);
    await sendCommand(monitor);
    await until(async () => commands.some((c) => c.get(2) === 4n), 'resume not delivered');
    emit('state', 4, false);
    await until(
        async () => events.some((e) => e.requestId === 4 && !e.manual),
        'resume acknowledgement missing'
    );
    release();
    release = undefined;
    channel.reset();
    await until(
        async () => commands.some((c) => (c.get(3) as Buffer).toString() === 'close'),
        'browser disconnect did not close serial session'
    );
    await until(
        async () => !(await redis.send('EXISTS', [`iot:edge:serial:session:${node}:${sessionId}`])),
        'closed serial session kept its owner'
    );

    const closed = (sessionId: string) =>
        commands.some(
            (command) =>
                (command.get(1) as Buffer).equals(bytes(sessionId)) &&
                (command.get(3) as Buffer).toString() === 'close'
        );
    const explicit = await channel.request<{ id: string }>('edge.serial.open', {
        id: node,
        path: '/dev/ttyS1',
    });
    await until(
        async () =>
            commands.some((command) => (command.get(1) as Buffer).equals(bytes(explicit.id))),
        'second serial session did not open'
    );
    const queue = `iot:edge:serial:input:${node}`;
    await redis.send('RPUSH', [queue, ...Array(64).fill('invalid-envelope')]);
    await rejected(
        channel.request('edge.serial.command', {
            id: node,
            sessionId: explicit.id,
            command: { action: 'write', requestId: 2, hex: 'FF' },
        }),
        17028
    );
    await Promise.all([
        channel.request('edge.serial.close', { id: node, sessionId: explicit.id }),
        channel.request('edge.serial.close', { id: node, sessionId: explicit.id }),
    ]);
    await channel.request('edge.serial.close', { id: node, sessionId: explicit.id });
    await until(async () => closed(explicit.id), 'explicit close did not reach the owning node');
    const closes = commands.filter(
        (command) =>
            (command.get(1) as Buffer).equals(bytes(explicit.id)) &&
            (command.get(3) as Buffer).toString() === 'close'
    );
    assert.equal(closes.length, 1, 'concurrent cleanup duplicated the close');
    assert.equal(closes[0].get(2), 2n, 'backpressure consumed an extra request sequence');
    assert.equal(
        await redis.send('EXISTS', [
            `iot:edge:serial:session:${node}:${explicit.id}`,
            `iot:edge:serial:browser:${explicit.id}`,
            `iot:edge:serial:sequence:${explicit.id}`,
        ]),
        0,
        'backpressured cleanup retained a stopped binding'
    );
    await rejected(
        channel.request('edge.serial.command', {
            id: node,
            sessionId: explicit.id,
            command: { action: 'write', requestId: 2, hex: 'FF' },
        }),
        17028
    );

    const logoutSession = await channel.request<{ id: string }>('edge.serial.open', {
        id: node,
        path: '/dev/ttyS1',
    });
    assert.equal(
        (
            await fetch(apiBase + '/v1/auth/logout', {
                method: 'POST',
                headers: { Authorization: `Bearer ${token}` },
            })
        ).status,
        200
    );
    // Keep the authenticated socket open. The server must reject subsequent
    // commands and release the device independently of browser disconnect.
    await rejected(
        channel.request('edge.serial.command', {
            id: node,
            sessionId: logoutSession.id,
            command: { action: 'write', requestId: 2, hex: 'FF' },
        }),
        11006
    );
    await until(async () => closed(logoutSession.id), 'logout left the serial resource open');
    token = await issueAccessToken(db, admin, { sessionId: crypto.randomUUID() });
    channel.reset();
    const offline = await channel.request<{ id: string }>('edge.serial.open', {
        id: node,
        path: '/dev/ttyS1',
    });
    const offlineSession = { id: node, sessionId: offline.id };
    let subscribed = false;
    let offlineFailure: Error | undefined;
    release = channel.subscribe('edge.serial.events.subscribe', offlineSession, {
        next: () => {
            subscribed = true;
        },
        error: (error) => {
            offlineFailure = error;
        },
    });
    await until(async () => subscribed, 'serial subscription did not receive its first snapshot');
    const accepted = connections;
    socket.send(envelope(26, Buffer.alloc(0)));
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->>'serialDebug'='false'`
            ).length > 0,
        'legacy capability not reset'
    );
    await rejected(channel.request('edge.serial.open', { id: node, path: '/dev/ttyS1' }), 17004);
    assert.equal(offlineFailure, undefined, 'an unchanged lease retired the serial subscription');
    socket.close();
    await until(
        async () =>
            offlineFailure instanceof DebugOperationError &&
            offlineFailure.code === 17019 &&
            !(await redis.send('EXISTS', [
                `iot:edge:serial:session:${node}:${offline.id}`,
                `iot:edge:serial:browser:${offline.id}`,
                `iot:edge:serial:sequence:${offline.id}`,
            ])),
        'node disconnect did not interrupt the idle serial subscription and release its binding'
    );
    release();
    release = undefined;
    await rejected(
        channel.request('edge.serial.command', {
            ...offlineSession,
            command: { action: 'write', requestId: 2, hex: 'FF' },
        }),
        17028
    );
    await channel.request('edge.serial.close', offlineSession);
    assert.equal(connections, accepted, 'node disconnect closed the browser debug socket');
    const removed = await fetch(apiBase + '/edge/v1/serial?ticket=' + crypto.randomUUID());
    assert.equal(removed.status, 404, 'independent serial WebSocket route remains');
    console.log(
        'PASS dedicated WS serial: connection ownership, open/manual/binary/resume, event cursor, duplicate-write rejection, explicit/disconnect/logout close, legacy capability gate'
    );
} finally {
    release?.();
    channel.reset();
    socket?.close();
    redis.close();
    await db.close();
}
