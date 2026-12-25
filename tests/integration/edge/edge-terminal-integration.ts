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
let token = '';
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
type TerminalEvent = { kind: string; content?: string; sequence?: number; reason?: string };
try {
    await until(
        async () => (await fetch(apiBase + '/internal/health/ready')).status === 200,
        'workers not ready'
    );
    {
        const version = 6;
        token = await issueAccessToken(db, admin, { sessionId: crypto.randomUUID() });
        const node = crypto.randomUUID(),
            identity = imei();
        let socket: WebSocket | undefined, release: (() => void) | undefined;
        try {
            await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
            let sequence = 1n,
                epoch = 0n;
            const commands: { tag: number; fields: Map<number, bigint | Buffer> }[] = [];
            const envelope = (tag: number, payload: Buffer) =>
                Buffer.concat([
                    field(1, version),
                    field(2, bytes(crypto.randomUUID())),
                    field(3, bytes(node)),
                    field(4, bytes(platform)),
                    field(5, epoch),
                    field(6, Date.now()),
                    field(8, sequence++),
                    field(tag, payload),
                ]);
            const connect = async () => {
                sequence = 1n;
                epoch = 0n;
                const peer = new WebSocket(`${apiBase.replace('http:', 'ws:')}/edge/v1/connect`);
                socket = peer;
                peer.binaryType = 'arraybuffer';
                const hello = Promise.withResolvers<void>();
                const timer = setTimeout(() => hello.reject(Error('node hello timeout')), 10000);
                peer.onopen = () =>
                    peer.send(
                        envelope(
                            20,
                            Buffer.concat([
                                field(1, identity),
                                field(2, 'fixture'),
                                field(3, 'terminal-test'),
                                field(13, 1),
                            ])
                        )
                    );
                peer.onerror = () => hello.reject(Error('node connection failed'));
                peer.onmessage = (event) => {
                    if (peer !== socket) return;
                    const message = decode(Buffer.from(event.data as ArrayBuffer));
                    if (message.has(21)) {
                        epoch = message.get(5) as bigint;
                        hello.resolve();
                    }
                    if (message.has(80)) peer.send(envelope(81, message.get(80) as Buffer));
                    for (const tag of [70, 71, 72, 73, 77])
                        if (message.has(tag))
                            commands.push({ tag, fields: decode(message.get(tag) as Buffer) });
                };
                await hello.promise.finally(() => clearTimeout(timer));
                peer.send(envelope(26, field(4, 1)));
                return peer;
            };
            socket = await connect();
            await until(
                async () =>
                    (
                        await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->>'terminal'='true'`
                    ).length > 0,
                'terminal capability missing'
            );
            // A new node session must not inherit any queued terminal frame.
            // Enqueue stale bytes without notifying; the real open behind them
            // is both the wake and a barrier proving that the queue was drained.
            const retired = bytes(crypto.randomUUID());
            const stale = [70, 71, 72, 73, 77].map((tag) =>
                Buffer.concat([
                    field(1, version),
                    field(2, bytes(crypto.randomUUID())),
                    field(3, bytes(node)),
                    field(4, bytes(platform)),
                    field(5, epoch === 1n ? 2n : 1n),
                    field(6, Date.now()),
                    field(tag, field(1, retired)),
                ]).toString('hex')
            );
            await redis.send('EVAL', [
                `for _,hex in ipairs(ARGV) do
                    local wire=hex:gsub('..',function(pair) return string.char(tonumber(pair,16)) end)
                    redis.call('RPUSH',KEYS[1],wire)
                 end
                 return #ARGV`,
                '1',
                `iot:edge:terminal:in:${node}`,
                ...stale,
            ]);
            const opened = await channel.request<{ id: string }>('edge.terminal.open', {
                id: node,
                columns: 100,
                rows: 30,
            });
            const session = { id: node, sessionId: opened.id };
            await until(
                async () => commands.some((c) => c.tag === 70),
                'terminal open not delivered'
            );
            assert(!commands.some((c) => (c.fields.get(1) as Buffer).equals(retired)));
            const open = commands.find((c) => c.tag === 70)!.fields;
            assert.equal(open.get(3), 100n);
            assert.equal(open.get(4), 30n);
            assert((open.get(1) as Buffer).equals(bytes(opened.id)));
            const events: TerminalEvent[] = [];
            let subscriptionFailure: unknown;
            const existingSubscribers = await pubsubClients();
            release = channel.subscribe<{ events: TerminalEvent[] }>(
                'edge.terminal.events.subscribe',
                session,
                {
                    next: (data) => events.push(...data.events),
                    error: (error) => {
                        subscriptionFailure = error;
                    },
                }
            );
            socket.send(envelope(76, field(1, bytes(opened.id))));
            await until(async () => events.some((e) => e.kind === 'ready'), 'ready not pushed');
            const outputSubscribers = [...(await pubsubClients())].filter(
                (id) => !existingSubscribers.has(id)
            );
            assert.equal(
                outputSubscribers.length,
                0,
                'terminal output must multiplex onto the Worker LiveHub without opening a dedicated Redis connection'
            );
            const intruder = new EdgeDebugConnection(
                () => new WebSocket(apiBase.replace('http:', 'ws:') + '/v1/edge-nodes/debug')
            );
            intruder.configureSessionRestore(async () => {
                await intruder.request('edge.debug.authenticate', { token }, { anonymous: true });
            });
            try {
                await rejected(
                    intruder.request('edge.terminal.write', { ...session, content: 'AA==' }),
                    17022
                );
            } finally {
                intruder.reset();
            }
            await rejected(channel.request('edge.terminal.events.subscribe', session), 17022);
            const payload = Buffer.alloc(9000);
            for (let i = 0; i < payload.length; i++) payload[i] = i % 256;
            let writeFinished = false;
            const write = channel
                .request('edge.terminal.write', { ...session, content: payload.toString('base64') })
                .then(() => {
                    writeFinished = true;
                });
            for (let index = 0; index < 3; index++) {
                await until(
                    async () => commands.filter((c) => c.tag === 71).length > index,
                    'terminal input chunk missing'
                );
                const chunk = commands.filter((c) => c.tag === 71)[index].fields;
                assert(
                    (chunk.get(2) as Buffer).equals(
                        payload.subarray(index * 4096, (index + 1) * 4096)
                    )
                );
                assert.equal(chunk.get(3), BigInt(index + 1));
                if (index === 1) {
                    await rejected(
                        channel.request('edge.terminal.write', { ...session, content: 'AA==' }),
                        17022
                    );
                }
                assert.equal(
                    writeFinished,
                    false,
                    'write acknowledged before device accepted input'
                );
                assert.equal(
                    commands.filter((c) => c.tag === 71).length,
                    index + 1,
                    'next chunk bypassed device backpressure'
                );
                socket.send(
                    envelope(77, Buffer.concat([field(1, bytes(opened.id)), field(2, index + 1)]))
                );
            }
            await write;
            const nextWrite = channel.request('edge.terminal.write', {
                ...session,
                content: 'AA==',
            });
            await until(
                async () => commands.filter((c) => c.tag === 71).length === 4,
                'terminal input lane was not released after the last ACK'
            );
            assert.equal(commands.filter((c) => c.tag === 71)[3].fields.get(3), 4n);
            socket.send(envelope(77, Buffer.concat([field(1, bytes(opened.id)), field(2, 4)])));
            await nextWrite;
            const emit = (seq: number) =>
                socket!.send(
                    envelope(
                        71,
                        Buffer.concat([
                            field(1, bytes(opened.id)),
                            field(2, Buffer.from([0, 255, 128, 10])),
                            field(3, seq),
                        ])
                    )
                );
            emit(1);
            await until(
                async () => events.filter((e) => e.kind === 'data').length === 1,
                'terminal output missing'
            );
            assert.equal(events.find((e) => e.kind === 'data')!.content, 'AP+ACg==');
            assert.equal(
                commands.filter((c) => c.tag === 77).length,
                0,
                'server acknowledged output before browser consumption'
            );
            await channel.request('edge.terminal.output.ack', { ...session, sequence: 1 });
            await until(
                async () => commands.some((c) => c.tag === 77 && c.fields.get(2) === 1n),
                'output acknowledgement missing'
            );
            // Kill all Worker LiveHub Pub/Sub connections to prove multiplexed
            // terminal output recovers and delivers output without dropping the session.
            for (const subscriberId of await pubsubClients()) {
                assert.equal(await redis.send('CLIENT', ['KILL', 'ID', subscriberId]), 1);
            }
            emit(2);
            await until(
                async () => events.filter((e) => e.kind === 'data').length === 2,
                'terminal output after subscriber reconnect was lost'
            );
            await channel.request('edge.terminal.output.ack', { ...session, sequence: 2 });
            await channel.request('edge.terminal.resize', { ...session, columns: 132, rows: 43 });
            await channel.request('edge.terminal.keepalive', session);
            await until(
                async () =>
                    commands.some(
                        (c) => c.tag === 72 && c.fields.get(2) === 132n && c.fields.get(3) === 43n
                    ),
                'resize not delivered'
            );
            assert.equal(subscriptionFailure, undefined);
            release();
            release = undefined;
            // No queue wake is sent by this fill. A refused close must wake the
            // owner, retain its binding and admit exactly one close after drain.
            await redis.send('EVAL', [
                `for i=1,4096 do redis.call('RPUSH',KEYS[1],'invalid-envelope') end
                 return redis.call('EXPIRE',KEYS[1],120)`,
                '1',
                `iot:edge:terminal:in:${node}`,
            ]);
            await Promise.all([
                channel.request('edge.terminal.close', session),
                channel.request('edge.terminal.close', session),
            ]);
            await channel.request('edge.terminal.close', session);
            await until(
                async () =>
                    commands.some(
                        (c) => c.tag === 73 && (c.fields.get(1) as Buffer).equals(bytes(opened.id))
                    ),
                'explicit close not delivered'
            );
            assert.equal(
                commands.filter(
                    (c) => c.tag === 73 && (c.fields.get(1) as Buffer).equals(bytes(opened.id))
                ).length,
                1,
                'concurrent terminal closes sent more than one command'
            );
            assert.equal(
                await redis.send('EXISTS', [
                    `iot:edge:terminal:session:${node}:${opened.id}`,
                    `iot:edge:terminal:browser:${opened.id}`,
                    `iot:edge:terminal:out:${node}:${opened.id}`,
                    `iot:edge:terminal:in-ack:${node}:${opened.id}`,
                    `iot:edge:terminal:ready:${opened.id}`,
                ]),
                0,
                'backpressured close retained terminal state'
            );
            await rejected(
                channel.request('edge.terminal.write', { ...session, content: 'AA==' }),
                17022
            );
            const backlog = await channel.request<{ id: string }>('edge.terminal.open', {
                id: node,
                columns: 80,
                rows: 24,
            });
            socket.send(envelope(76, field(1, bytes(backlog.id))));
            for (let i = 1; i <= 40; i++)
                socket.send(
                    envelope(
                        71,
                        Buffer.concat([
                            field(1, bytes(backlog.id)),
                            field(2, Buffer.from('same')),
                            field(3, i),
                        ])
                    )
                );
            await until(
                async () =>
                    Number(
                        await redis.send('LLEN', [`iot:edge:terminal:out:${node}:${backlog.id}`])
                    ) === 41,
                'terminal backlog was not saved'
            );
            const backlogEvents: TerminalEvent[] = [];
            release = channel.subscribe<{ events: TerminalEvent[] }>(
                'edge.terminal.events.subscribe',
                { id: node, sessionId: backlog.id },
                {
                    next: (data) => backlogEvents.push(...data.events),
                    error: (error) => {
                        subscriptionFailure = error;
                    },
                }
            );
            await until(
                async () => backlogEvents.filter((e) => e.kind === 'data').length === 40,
                'known backlog stalled after first batch'
            );
            assert.equal(backlogEvents[0].kind, 'ready');
            assert.deepEqual(
                backlogEvents.filter((e) => e.kind === 'data').map((e) => e.sequence),
                Array.from({ length: 40 }, (_, i) => i + 1)
            );
            assert.equal(subscriptionFailure, undefined);
            release();
            release = undefined;
            await channel.request('edge.terminal.close', { id: node, sessionId: backlog.id });
            const replay = await channel.request<{ id: string }>('edge.terminal.open', {
                id: node,
                columns: 80,
                rows: 24,
            });
            const replaySession = { id: node, sessionId: replay.id };
            socket.send(envelope(76, field(1, bytes(replay.id))));
            socket.send(
                envelope(
                    71,
                    Buffer.concat([
                        field(1, bytes(replay.id)),
                        field(2, Buffer.from('retained')),
                        field(3, 1),
                    ])
                )
            );
            const delivered: TerminalEvent[] = [];
            release = channel.subscribe<{ events: TerminalEvent[] }>(
                'edge.terminal.events.subscribe',
                replaySession,
                {
                    next: (data) => delivered.push(...data.events),
                    error: (error) => {
                        subscriptionFailure = error;
                    },
                }
            );
            await until(
                async () => delivered.some((event) => event.kind === 'data'),
                'retained terminal data not delivered'
            );
            release();
            release = undefined;
            await channel.request('edge.terminal.keepalive', replaySession);
            assert.equal(
                Number(await redis.send('LLEN', [`iot:edge:terminal:out:${node}:${replay.id}`])),
                2,
                'unacknowledged output was consumed'
            );
            delivered.length = 0;
            release = channel.subscribe<{ events: TerminalEvent[] }>(
                'edge.terminal.events.subscribe',
                replaySession,
                {
                    next: (data) => delivered.push(...data.events),
                    error: (error) => {
                        subscriptionFailure = error;
                    },
                }
            );
            await until(
                async () =>
                    delivered.some((event) => event.kind === 'data' && event.sequence === 1),
                'unacknowledged output did not replay'
            );
            await channel.request('edge.terminal.output.ack', { ...replaySession, sequence: 1 });
            assert.equal(
                Number(await redis.send('LLEN', [`iot:edge:terminal:out:${node}:${replay.id}`])),
                1,
                'browser ACK did not release retained output'
            );
            release();
            release = undefined;
            await channel.request('edge.terminal.close', replaySession);

            // The browser stays connected through a real node takeover. Neither
            // the pending input nor the idle session gets another output event.
            const openTerminal = () =>
                channel.request<{ id: string }>('edge.terminal.open', {
                    id: node,
                    columns: 80,
                    rows: 24,
                });
            const previous = await openTerminal();
            const idle = await openTerminal();
            const retiredSession = { id: node, sessionId: previous.id };
            let subscribed = false;
            release = channel.subscribe('edge.terminal.events.subscribe', retiredSession, {
                next: () => {
                    subscribed = true;
                },
                error: (error) => {
                    subscriptionFailure = error;
                },
            });
            socket.send(envelope(76, field(1, bytes(previous.id))));
            await until(
                async () =>
                    subscribed && !!(await redis.get(`iot:edge:terminal:ready:${previous.id}`)),
                'old terminal not ready before takeover'
            );
            const waiting = channel
                .request(
                    'edge.terminal.write',
                    { ...retiredSession, content: 'AA==' },
                    { timeout: 5000 }
                )
                .catch((error: unknown) => error);
            await until(
                async () =>
                    commands.some(
                        (c) =>
                            c.tag === 71 && (c.fields.get(1) as Buffer).equals(bytes(previous.id))
                    ),
                'pending input was not delivered to the original node'
            );
            const original = socket;
            const accepted = connections;
            socket = await connect();
            const replacement = await openTerminal();
            const writeError = await waiting;
            assert(writeError instanceof DebugOperationError);
            assert.equal(writeError.code, 17019, 'node takeover did not interrupt the ACK wait');
            await until(
                async () =>
                    original.readyState === WebSocket.CLOSED &&
                    subscriptionFailure instanceof DebugOperationError &&
                    subscriptionFailure.code === 17019 &&
                    !(await redis.send('EXISTS', [
                        `iot:edge:terminal:session:${node}:${previous.id}`,
                        `iot:edge:terminal:browser:${previous.id}`,
                        `iot:edge:terminal:session:${node}:${idle.id}`,
                        `iot:edge:terminal:browser:${idle.id}`,
                    ])),
                'takeover did not terminate the subscription and both retired bindings'
            );
            release();
            release = undefined;
            assert.equal(connections, accepted, 'node takeover disconnected the browser');
            await channel.request('edge.terminal.close', retiredSession);
            await channel.request('edge.terminal.keepalive', {
                id: node,
                sessionId: replacement.id,
            });
            await until(
                async () =>
                    commands.some(
                        (c) =>
                            c.tag === 72 &&
                            (c.fields.get(1) as Buffer).equals(bytes(replacement.id))
                    ),
                'cleanup of the retired lease closed the new terminal'
            );
            assert(
                !commands.some(
                    (c) =>
                        c.tag === 73 &&
                        [previous.id, idle.id].some((id) =>
                            (c.fields.get(1) as Buffer).equals(bytes(id))
                        )
                ),
                'the new node received an old terminal close'
            );
            await channel.request('edge.terminal.close', { id: node, sessionId: replacement.id });
            const disconnected = await channel.request<{ id: string }>('edge.terminal.open', {
                id: node,
                columns: 80,
                rows: 24,
            });
            channel.reset();
            await until(
                async () =>
                    commands.some(
                        (c) =>
                            c.tag === 73 &&
                            (c.fields.get(1) as Buffer).equals(bytes(disconnected.id))
                    ),
                'disconnect did not close terminal'
            );
            const logout = await channel.request<{ id: string }>('edge.terminal.open', {
                id: node,
                columns: 80,
                rows: 24,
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
            channel.reset();
            await until(
                async () =>
                    commands.some(
                        (c) => c.tag === 73 && (c.fields.get(1) as Buffer).equals(bytes(logout.id))
                    ),
                'logout did not close terminal'
            );
            channel.reset();
            console.log(
                `PASS terminal protocol ${version}: dedicated debug connection, ownership, input chunk/device ACK, binary output/browser ACK, resize, explicit/disconnect/logout cleanup`
            );
        } finally {
            release?.();
            channel.reset();
            socket?.close();
        }
    }
    assert.equal(
        (await fetch(apiBase + '/edge/v1/terminal?ticket=' + crypto.randomUUID())).status,
        404
    );
} finally {
    channel.reset();
    redis.close();
    await db.close();
}
