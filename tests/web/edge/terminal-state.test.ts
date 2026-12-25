import { afterAll, beforeAll, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:net';

// Executes the production Lua of the edge terminal and serial debug state
// machines against a disposable redis-server. Scripts are taken by constant
// name; assertions are on the resulting Redis state only.
const terminalService = readFileSync(
    new URL('../../../service/features/edge/terminal/terminal.entity.h', import.meta.url),
    'utf8'
);
const serialService = readFileSync(
    new URL('../../../service/features/edge/serial_debug/serial_debug.entity.h', import.meta.url),
    'utf8'
);
function lua(file: string, name: string) {
    const match = file.match(new RegExp(`\\b${name} = R"lua\\(([\\s\\S]*?)\\)lua"`));
    if (!match) throw new Error(`Missing production Lua constant ${name}`);
    return match[1];
}
const refresh = lua(terminalService, 'kRefreshScript');
const failTerminal = lua(terminalService, 'kFailScript');
const inputAck = lua(terminalService, 'kSaveTerminalAckScript');
const output = lua(terminalService, 'kSaveTerminalDataScript');
const frame = lua(terminalService, 'kSaveTerminalFrameScript');
const openTerminal = lua(terminalService, 'kOpenTerminalScript');
const browserInput = lua(terminalService, 'kEnqueueBrowserInputScript');
const closeTerminal = lua(terminalService, 'kCloseTerminalScript');
const serialEvent = lua(serialService, 'kSaveSerialEventScript');
let server: ReturnType<typeof Bun.spawn> | undefined;
let redis: InstanceType<typeof Bun.RedisClient>;
let redisAddress: string;

beforeAll(async () => {
    const configuredRedis = Bun.env.IOT_TEST_REDIS_URL;
    if (configuredRedis !== undefined) {
        redisAddress = configuredRedis;
        redis = new Bun.RedisClient(redisAddress, { autoReconnect: false });
        await redis.send('PING', []);
        return;
    }

    const executable = Bun.which('redis-server');
    if (!executable)
        throw new Error('Set IOT_TEST_REDIS_URL to an isolated Redis or install redis-server');
    const listener = createServer();
    await new Promise<void>((resolve) => listener.listen(0, '127.0.0.1', resolve));
    const address = listener.address();
    if (!address || typeof address === 'string') throw new Error('No test port');
    await new Promise<void>((resolve) => listener.close(() => resolve()));
    server = Bun.spawn(
        [
            executable,
            '--bind',
            '127.0.0.1',
            '--port',
            String(address.port),
            '--save',
            '',
            '--appendonly',
            'no',
        ],
        { stdout: 'ignore', stderr: 'pipe' }
    );
    redisAddress = `redis://127.0.0.1:${address.port}`;
    for (let attempt = 0; attempt < 50; attempt++) {
        redis = new Bun.RedisClient(redisAddress, { autoReconnect: false });
        try {
            await redis.send('PING', []);
            return;
        } catch {
            redis.close();
            await Bun.sleep(50);
        }
    }
    throw new Error('Disposable Redis did not start');
});

afterAll(async () => {
    redis?.close();
    server?.kill();
    if (server) await server.exited;
});

// Session data is reliable independently of the directed Pub/Sub receivers.
type Terminal = ReturnType<typeof terminal>;
function terminal() {
    const prefix = `test:terminal:${crypto.randomUUID()}`;
    const eventTopic = `edge-terminal:${crypto.randomUUID()}:${crypto.randomUUID()}`;
    return {
        node: `${prefix}:node`,
        owner: `${prefix}:owner`,
        browser: `${prefix}:browser`,
        closed: `${prefix}:closed`,
        queue: `${prefix}:input`,
        inputSequence: `${prefix}:input-sequence`,
        ack: `${prefix}:ack`,
        out: `${prefix}:out`,
        outputAck: `${prefix}:output-ack`,
        sequence: `${prefix}:sequence`,
        ready: `${prefix}:ready`,
        remoteClosed: `${prefix}:remote-closed`,
        eventTopic,
        ackTopic: `${eventTopic}:input-ack`,
    };
}
const evalLua = (script: string, keys: string[], args: string[]) =>
    redis.send('EVAL', [script, String(keys.length), ...keys, ...args]);
const open = (t: Terminal, lease = 'epoch', binding = 'browser') =>
    evalLua(
        openTerminal,
        [t.node, t.owner, t.browser, t.closed, t.queue],
        [lease, binding, 'open']
    );
const enqueue = (t: Terminal, kind: 'input' | 'ack', sequence: number, acknowledged = '') =>
    evalLua(
        browserInput,
        [
            t.node,
            t.owner,
            t.browser,
            t.closed,
            t.queue,
            t.inputSequence,
            t.ack,
            t.outputAck,
            t.sequence,
            t.ready,
            t.out,
        ],
        ['epoch', 'browser', `${kind}-${sequence}`, kind, String(sequence), acknowledged]
    );
const close = (t: Terminal, lease = 'epoch', binding = 'browser') =>
    evalLua(
        closeTerminal,
        [
            t.node,
            t.owner,
            t.browser,
            t.closed,
            t.queue,
            t.out,
            t.ack,
            t.sequence,
            t.ready,
            t.inputSequence,
            t.outputAck,
            t.remoteClosed,
        ],
        [lease, binding, 'close']
    );
const saveAck = (t: Terminal, owner: string, sequence: number, ttl = '2') =>
    evalLua(inputAck, [t.owner, t.ack, t.node], [owner, String(sequence), ttl, t.ackTopic]);
const saveOutput = (t: Terminal, owner: string, data: string, sequence: number, ttl = '2') =>
    evalLua(
        output,
        [t.owner, t.out, t.sequence, t.node],
        [owner, data, String(sequence), ttl, t.eventTopic]
    );
const saveFrame = (t: Terminal, owner: string, data: string, kind: 'ready' | 'close' | 'data') =>
    evalLua(
        frame,
        [t.owner, t.out, t.ready, t.remoteClosed, t.node],
        [owner, data, '120', kind, t.eventTopic, t.ackTopic]
    );
const fail = (t: Terminal, owner: string, data: string) =>
    evalLua(
        failTerminal,
        [t.owner, t.out, t.ack, t.sequence, t.node, t.queue],
        [owner, data, t.eventTopic, t.ackTopic, 'close-node']
    );
const keepalive = (t: Terminal, owner: string, ttl: string) =>
    evalLua(refresh, [t.node, t.owner, t.out, t.ack, t.sequence], [owner, ttl]);
async function seed(t: Terminal) {
    await redis.send('SET', [t.node, 'epoch', 'EX', '30']);
    await redis.send('SET', [t.owner, 'epoch', 'EX', '2']);
    expect(await saveAck(t, 'epoch', 1)).toBe(1);
    expect(await saveOutput(t, 'epoch', 'first', 1)).toBe(1);
}
async function notifications(channels: string[]) {
    const client = new Bun.RedisClient(redisAddress, { autoReconnect: false });
    const received: { topic: string; payload: string }[] = [];
    let signal: (() => void) | undefined;
    for (const topic of channels) {
        await client.subscribe(topic, (payload, channel) => {
            received.push({ topic: channel, payload });
            signal?.();
        });
    }
    return {
        received,
        close: () => client.close(),
        async wait(count: number) {
            if (received.length >= count) return;
            await new Promise<void>((resolve, reject) => {
                const timer = setTimeout(
                    () => reject(new Error('Directed notification not received')),
                    3000
                );
                signal = () => {
                    if (received.length >= count) {
                        clearTimeout(timer);
                        resolve();
                    }
                };
            });
        },
    };
}

test('terminal input overflow preserves the accepted prefix, sequence and expiry', async () => {
    const t = terminal();
    await redis.send('SET', [t.node, 'epoch']);
    const prefix = Array<string>(4094).fill('queued');
    await redis.send('RPUSH', [t.queue, ...prefix]);
    expect(await open(t)).toBe(1);
    expect(await saveFrame(t, 'epoch', 'ready', 'ready')).toBe(1);
    expect(await enqueue(t, 'input', 1)).toBe(1);
    expect(await saveAck(t, 'epoch', 1)).toBe(1);
    await redis.send('EXPIRE', [t.queue, '30']);
    expect(await enqueue(t, 'input', 2)).toBe(0);
    expect(await redis.send('LRANGE', [t.queue, '0', '-1'])).toEqual([
        ...prefix,
        'open',
        'input-1',
    ]);
    expect(await redis.send('GET', [t.inputSequence])).toBe('1');
    const ttl = Number(await redis.send('TTL', [t.queue]));
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(30);
    await redis.send('LPOP', [t.queue]);
    expect(await enqueue(t, 'input', 2)).toBe(1);
    expect(await redis.send('LINDEX', [t.queue, '-1'])).toBe('input-2');
});

test('terminal open registers ownership and queues once for the current node session', async () => {
    const t = terminal();
    await redis.send('SET', [t.node, 'epoch']);
    expect(await open(t, 'stale')).toBe(0);
    expect(await redis.send('EXISTS', [t.owner, t.browser, t.queue])).toBe(0);
    await redis.send('RPUSH', [t.queue, ...Array<string>(4096).fill('blocked')]);
    expect(await open(t)).toBe(0);
    expect(await redis.send('EXISTS', [t.owner, t.browser])).toBe(0);
    expect(await redis.send('LLEN', [t.queue])).toBe(4096);
    await redis.send('DEL', [t.queue]);
    expect(await open(t)).toBe(1);
    expect(await open(t, 'epoch', 'other')).toBe(0);
    expect(await redis.send('GET', [t.owner])).toBe('epoch');
    expect(await redis.send('GET', [t.browser])).toBe('browser');
    expect(Number(await redis.send('TTL', [t.browser]))).toBeGreaterThan(100);
    expect(await redis.send('LRANGE', [t.queue, '0', '-1'])).toEqual(['open']);
    const cancelled = terminal();
    await redis.send('SET', [cancelled.node, 'epoch']);
    expect(await close(cancelled)).toBe(0);
    expect(await open(cancelled)).toBe(0);
    expect(await redis.send('EXISTS', [cancelled.owner, cancelled.browser, cancelled.queue])).toBe(
        0
    );
});

test('browser output ACK removes only its retained frame atomically with downstream enqueue', async () => {
    const t = terminal();
    await redis.send('SET', [t.node, 'epoch']);
    expect(await open(t)).toBe(1);
    expect(await saveFrame(t, 'epoch', 'ready', 'ready')).toBe(1);
    expect(await saveOutput(t, 'epoch', 'data-1', 1)).toBe(1);
    expect(await saveOutput(t, 'epoch', 'data-2', 2)).toBe(1);
    expect(await enqueue(t, 'ack', 2, 'data-2')).toBe(0);
    expect(await enqueue(t, 'ack', 1, 'missing')).toBe(0);
    expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['ready', 'data-1', 'data-2']);
    expect(await enqueue(t, 'ack', 1, 'data-1')).toBe(1);
    expect(await redis.send('GET', [t.outputAck])).toBe('1');
    expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['ready', 'data-2']);
    expect(await enqueue(t, 'ack', 1)).toBe(1);
    expect(await redis.send('LRANGE', [t.queue, '0', '-1'])).toEqual(['open', 'ack-1']);
    await redis.send('RPUSH', [t.queue, ...Array<string>(4094).fill('blocked')]);
    expect(await enqueue(t, 'ack', 2, 'data-2')).toBe(0);
    expect(await redis.send('GET', [t.outputAck])).toBe('1');
    expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['ready', 'data-2']);
    await redis.send('DEL', [t.queue]);
    await redis.send('SET', [t.node, 'replacement']);
    expect(await enqueue(t, 'ack', 2, 'data-2')).toBe(-1);
    expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['ready', 'data-2']);
    expect(await redis.send('EXISTS', [t.queue])).toBe(0);
});

test('terminal frames atomically persist and wake each direct topic subscriber', async () => {
    const t = terminal();
    const observer = await notifications([t.eventTopic, t.ackTopic]);
    const second = await notifications([t.eventTopic]);
    try {
        await redis.send('SET', [t.node, 'epoch']);
        expect(await open(t)).toBe(1);
        expect(await saveFrame(t, 'epoch', 'ready', 'ready')).toBe(1);
        expect(await saveOutput(t, 'epoch', 'data', 1)).toBe(1);
        expect(await saveOutput(t, 'epoch', 'data', 1)).toBe(2);
        expect(await saveAck(t, 'epoch', 1)).toBe(1);
        expect(await saveFrame(t, 'epoch', 'closed', 'close')).toBe(1);
        await observer.wait(5);
        await second.wait(3);
        expect(observer.received).toEqual(
            [t.eventTopic, t.eventTopic, t.ackTopic, t.ackTopic, t.eventTopic].map((topic) => ({
                topic,
                payload: '',
            }))
        );
        expect(second.received.map((event) => event.topic)).toEqual([
            t.eventTopic,
            t.eventTopic,
            t.eventTopic,
        ]);
        expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['ready', 'data', 'closed']);
        expect(await redis.send('GET', [t.ready])).toBe('1');
        expect(await redis.send('GET', [t.remoteClosed])).toBe('1');
    } finally {
        observer.close();
        second.close();
    }
});

test('terminal frames survive subscriber loss and replay before the next live wake', async () => {
    const t = terminal();
    await redis.send('SET', [t.node, 'epoch']);
    expect(await open(t)).toBe(1);
    expect(await saveFrame(t, 'epoch', 'ready', 'ready')).toBe(1);
    expect(await saveOutput(t, 'epoch', 'first', 1)).toBe(1);
    const observer = await notifications([t.eventTopic, t.ackTopic]);
    try {
        expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['ready', 'first']);
        expect(await saveOutput(t, 'other', 'stale', 2)).toBe(0);
        expect(await saveAck(t, 'other', 1)).toBe(0);
        expect(await saveOutput(t, 'epoch', 'second', 2)).toBe(1);
        await observer.wait(1);
        expect(observer.received).toEqual([{ topic: t.eventTopic, payload: '' }]);
        expect(await redis.send('GET', [t.sequence])).toBe('2');
        expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual([
            'ready',
            'first',
            'second',
        ]);
    } finally {
        observer.close();
    }
});

test('idle keepalive preserves ACK and output sequence beyond their original expiry', async () => {
    const t = terminal();
    await seed(t);
    // Scale the production 120-second TTL to two seconds, crossing its deadline.
    for (let index = 0; index < 5; index++) {
        await Bun.sleep(550);
        expect(await keepalive(t, 'epoch', '2')).toBe(1);
    }
    expect(await saveAck(t, 'epoch', 2)).toBe(1);
    expect(await saveOutput(t, 'epoch', 'second', 2)).toBe(1);
    expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['first', 'second']);
    // Keep strict ordering: genuine gaps must still fail.
    expect(await saveAck(t, 'epoch', 4)).toBe(-1);
    expect(await saveOutput(t, 'epoch', 'gap', 4)).toBe(-1);
}, 10000);

test('old owner-only keepalive reproduces failure on the next input and output', async () => {
    const t = terminal();
    await seed(t);
    await redis.send('EXPIRE', [t.owner, '30']);
    await Bun.sleep(2100);
    expect(await saveAck(t, 'epoch', 2)).toBe(-1);
    expect(await saveOutput(t, 'epoch', 'second', 2)).toBe(-1);
});

test('keepalive cannot renew a replaced node or terminal owner', async () => {
    for (const replaced of ['node', 'owner'] as const) {
        const t = terminal();
        await seed(t);
        await redis.send('SET', [t[replaced], 'replacement', 'EX', '30']);
        expect(await keepalive(t, 'epoch', '120')).toBe(replaced === 'node' ? -1 : 0);
        expect(Number(await redis.send('TTL', [t.ack]))).toBeLessThanOrEqual(2);
    }
});

test('keepalive does not create absent sequence state for unused or legacy terminals', async () => {
    const t = terminal();
    await redis.send('SET', [t.node, 'epoch']);
    await redis.send('SET', [t.owner, 'epoch']);
    expect(await keepalive(t, 'epoch', '120')).toBe(1);
    expect(await redis.send('EXISTS', [t.out, t.ack, t.sequence])).toBe(0);
});

test('terminal failure preserves node and other terminals and notifies its browser once', async () => {
    const broken = terminal(),
        other = terminal();
    await seed(broken);
    await seed(other);
    const observer = await notifications([broken.eventTopic, broken.ackTopic]);
    try {
        expect(await fail(broken, 'wrong-owner', 'close')).toBe(0);
        await redis.send('RPUSH', [broken.queue, ...Array<string>(4096).fill('blocked')]);
        expect(await fail(broken, 'epoch', 'close')).toBe(-1);
        expect(await redis.send('LRANGE', [broken.out, '0', '-1'])).toEqual(['first']);
        await redis.send('LPOP', [broken.queue]);
        expect(await fail(broken, 'epoch', 'close')).toBe(1);
        expect(await redis.send('GET', [broken.node])).toBe('epoch');
        expect(await redis.send('GET', [other.owner])).toBe('epoch');
        expect(await redis.send('GET', [other.ack])).toBe('1');
        expect(await redis.send('LRANGE', [broken.out, '0', '-1'])).toEqual(['close']);
        expect(await redis.send('EXISTS', [broken.owner, broken.ack, broken.sequence])).toBe(0);
        expect(await fail(broken, 'epoch', 'close')).toBe(0);
        expect(await redis.send('LRANGE', [broken.queue, '-2', '-1'])).toEqual([
            'blocked',
            'close-node',
        ]);
        await observer.wait(2);
        expect(observer.received).toEqual(
            [broken.eventTopic, broken.ackTopic].map((topic) => ({ topic, payload: '' }))
        );
    } finally {
        observer.close();
    }
});

test('terminal close fences input under backpressure and releases only after enqueue', async () => {
    const t = terminal();
    await redis.send('SET', [t.node, 'epoch']);
    expect(await open(t)).toBe(1);
    expect(await saveFrame(t, 'epoch', 'ready', 'ready')).toBe(1);
    expect(await close(t, 'epoch', 'other')).toBe(-2);
    expect(await redis.send('EXISTS', [t.closed])).toBe(0);
    await redis.send('RPUSH', [t.queue, ...Array<string>(4095).fill('blocked')]);
    expect(await close(t)).toBe(-1);
    expect(await redis.send('EXISTS', [t.closed, t.owner, t.browser, t.ready, t.out])).toBe(5);
    await redis.send('LPOP', [t.queue]);
    expect(await enqueue(t, 'input', 1)).toBe(0);
    expect(await close(t)).toBe(1);
    expect(await close(t)).toBe(0);
    expect(await redis.send('LRANGE', [t.queue, '-2', '-1'])).toEqual(['blocked', 'close']);
    expect(await redis.send('EXISTS', [t.owner, t.browser, t.ready, t.out])).toBe(0);
});

test('terminal close cannot release a different owner or send to a replacement node', async () => {
    const t = terminal();
    await seed(t);
    expect(await close(t, 'other')).toBe(0);
    expect(await redis.send('EXISTS', [t.owner, t.out, t.ack, t.sequence])).toBe(4);
    await redis.send('SET', [t.node, 'replacement']);
    expect(await saveOutput(t, 'epoch', 'late', 2)).toBe(0);
    expect(await saveAck(t, 'epoch', 2)).toBe(0);
    expect(await saveFrame(t, 'epoch', 'late', 'close')).toBe(0);
    expect(await fail(t, 'epoch', 'late')).toBe(0);
    expect(await redis.send('LRANGE', [t.out, '0', '-1'])).toEqual(['first']);
    expect(await close(t)).toBe(0);
    expect(await redis.send('EXISTS', [t.owner, t.out, t.ack, t.sequence, t.queue])).toBe(0);
    expect(await redis.send('GET', [t.node])).toBe('replacement');
});

test('serial output persists without subscribers and wakes only the session topic', async () => {
    const prefix = `test:serial:${crypto.randomUUID()}`;
    const [owner, out, node] = ['owner', 'out', 'node'].map((part) => `${prefix}:${part}`);
    const topic = `edge-serial:${crypto.randomUUID()}:${crypto.randomUUID()}`;
    const save = (session: string, event: string) =>
        evalLua(serialEvent, [owner, out, node], [session, event, topic]);
    await redis.send('SET', [owner, 'epoch']);
    await redis.send('SET', [node, 'epoch']);
    expect(await save('epoch', 'offline')).toBe(1);
    const observer = await notifications([topic, `${topic}:other`]);
    try {
        expect(await redis.send('LRANGE', [out, '0', '-1'])).toEqual(['offline']);
        expect(await save('epoch', 'online')).toBe(1);
        expect(await save('stale', 'ignored')).toBe(0);
        await observer.wait(1);
        expect(await redis.send('LRANGE', [out, '0', '-1'])).toEqual(['offline', 'online']);
        expect(observer.received).toEqual([{ topic, payload: '' }]);
    } finally {
        observer.close();
    }
});
