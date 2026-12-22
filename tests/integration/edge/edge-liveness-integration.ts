import { databaseUrl, redisUrl, apiBase } from '../../fixtures/integration/architecture-fixture';
// Real WebSocket probes against the disposable fixture; no firmware is changed.
import assert from 'node:assert/strict';
import WebSocket from 'ws'; // Bun's built-in client exposes native Ping and allows disabling auto-Pong.
const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001';
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
function integer(n: bigint | number) {
    let value = BigInt(n);
    const out: number[] = [];
    do {
        let byte = Number(value & 127n);
        value >>= 7n;
        if (value) byte |= 128;
        out.push(byte);
    } while (value);
    return Buffer.from(out);
}
const field = (tag: number, value: bigint | number | Buffer | string) => {
    if (typeof value === 'bigint' || typeof value === 'number')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const data = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(data.length), data]);
};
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
        const tag = Number(read()),
            wire = tag & 7;
        if (wire === 0) result.set(tag >> 3, read());
        else if (wire === 2) {
            const size = Number(read());
            result.set(tag >> 3, data.subarray(position, position + size));
            position += size;
        } else throw Error(`Unexpected probe wire type ${wire}`);
    }
    return result;
}
function imei() {
    const base = '99' + String(Math.floor(Math.random() * 1e12)).padStart(12, '0');
    let sum = 0;
    for (let i = 0; i < 14; i++) {
        let digit = Number(base[i]) * (i % 2 ? 2 : 1);
        if (digit > 9) digit -= 9;
        sum += digit;
    }
    return base + String((10 - (sum % 10)) % 10);
}
const socketUrl = apiBase.replace('http:', 'ws:') + '/edge/v1/connect';
const deadlinesKey = 'iot:edge:session-deadlines';
const authKeys: string[] = [];
type NodeIdentity = { node: string; identity: string };
type Closed = { code: number; reason: string; at: number };

async function within<T>(promise: Promise<T>, ms: number, message: string): Promise<T> {
    const timeout = Promise.withResolvers<never>();
    const timer = setTimeout(() => timeout.reject(new Error(message)), ms);
    try {
        return await Promise.race([promise, timeout.promise]);
    } finally {
        clearTimeout(timer);
    }
}

async function seedNode(): Promise<NodeIdentity> {
    const node = crypto.randomUUID(),
        identity = imei();
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    const authKey = `iot:edge:auth:${identity}`;
    authKeys.push(authKey);
    await redis.send('SET', [authKey, `${node}|approved`]);
    return { node, identity };
}

function connectProbe({ node, identity }: NodeIdentity, autoPong: boolean, version = 6) {
    const socket = new WebSocket(socketUrl, { autoPong });
    socket.binaryType = 'arraybuffer';
    const helloAck = Promise.withResolvers<void>();
    const closed = Promise.withResolvers<Closed>();
    const firstPing = Promise.withResolvers<number>();
    const thirdPing = Promise.withResolvers<void>();
    let sequence = 1n,
        epoch = 0n,
        pings = 0;
    let failure: unknown;
    let acknowledged = false;
    let pendingHeartbeat: { nonce: bigint; resolve: () => void } | undefined;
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
    socket.on('open', () => {
        const hello = [
            field(1, identity),
            field(2, 'fixture'),
            field(3, version === 6 ? '0.3.70' : '0.3.44'),
        ];
        if (version === 6) hello.push(field(35, 1), field(36, 1), field(37, 1));
        socket.send(envelope(20, Buffer.concat(hello)));
    });
    socket.on('error', (error: Error) => {
        failure ??= error;
    });
    socket.on('close', (code: number, reason: Buffer) => {
        closed.resolve({ code, reason: reason.toString(), at: performance.now() });
    });
    socket.on('ping', () => {
        if (++pings === 1) firstPing.resolve(performance.now());
        if (pings === 3) thirdPing.resolve();
    });
    socket.on('message', (data: ArrayBuffer) => {
        try {
            const message = decode(Buffer.from(data));
            assert(
                !message.has(80),
                'node-driven session received an unsolicited application Ping'
            );
            if (message.has(21)) {
                assert(!acknowledged, 'received duplicate HelloAck');
                acknowledged = true;
                assert.equal(message.get(1), 6n, 'negotiated protocol version changed');
                epoch = message.get(5) as bigint;
                assert(epoch > 0n, 'HelloAck omitted the session epoch');
                const hello = decode(message.get(21) as Buffer);
                assert.equal(hello.get(4), 900n, 'heartbeat interval negotiation changed');
                assert.equal(typeof hello.get(7), 'bigint', 'HelloAck omitted database_time_ms');
                helloAck.resolve();
            }
            if (message.has(25)) {
                assert.equal(message.get(1), 6n, 'HeartbeatAck did not use protocol v6');
                const ack = decode(message.get(25) as Buffer);
                assert(pendingHeartbeat, 'received an unsolicited HeartbeatAck');
                assert.equal(ack.get(6), pendingHeartbeat.nonce, 'HeartbeatAck nonce mismatch');
                assert.equal(typeof ack.get(7), 'bigint', 'HeartbeatAck omitted database_time_ms');
                pendingHeartbeat.resolve();
                pendingHeartbeat = undefined;
            }
        } catch (error) {
            failure = error;
            socket.terminate();
        }
    });

    function expectOpen<T>(promise: Promise<T>, message: string, ms: number) {
        return within(
            Promise.race([
                promise,
                closed.promise.then(({ code, reason }) => {
                    assert.ifError(failure);
                    throw new Error(
                        `${message}: disconnected (${code}${reason ? `: ${reason}` : ''})`
                    );
                }),
            ]),
            ms,
            `${message}: timed out`
        );
    }

    return {
        socket,
        sessionKey: `iot:edge:session:${node}`,
        helloAck: helloAck.promise,
        closed: closed.promise,
        firstPing: firstPing.promise,
        thirdPing: thirdPing.promise,
        get acknowledged() {
            return acknowledged;
        },
        get failure() {
            return failure;
        },
        get pings() {
            return pings;
        },
        expectOpen,
        async heartbeat(nonce: bigint) {
            assert.equal(socket.readyState, WebSocket.OPEN);
            const ack = Promise.withResolvers<void>();
            pendingHeartbeat = { nonce, resolve: ack.resolve };
            socket.send(envelope(24, field(26, nonce)));
            await expectOpen(ack.promise, 'waiting for correlated HeartbeatAck', 4000);
        },
    };
}

type Probe = ReturnType<typeof connectProbe>;
const probes: Probe[] = [];

async function lease(probe: Probe) {
    const [owner, ttl, score] = await Promise.all([
        redis.send('GET', [probe.sessionKey]),
        redis.send('PTTL', [probe.sessionKey]),
        redis.send('ZSCORE', [deadlinesKey, probe.sessionKey]),
    ]);
    assert.equal(typeof owner, 'string', 'routing lease is absent');
    assert(
        Number(ttl) > 900_000 && Number(ttl) <= 930_000,
        `expected a bounded 930s routing lease, got ${ttl}ms`
    );
    assert(score !== null && Number.isFinite(Number(score)), 'routing deadline is absent');
    return { owner, deadline: Number(score) };
}

async function verifySilentPeer(probe: Probe) {
    const close = await within(
        probe.closed,
        5500,
        'peer that withheld native Pong did not disconnect'
    );
    assert.ifError(probe.failure);
    assert.equal(
        probe.pings,
        1,
        `silent peer did not receive exactly one Ping before disconnect (${close.code}: ${close.reason})`
    );
    const pingAt = await probe.firstPing;
    // The fixture uses a 240ms Pong deadline and the real Ruvia scanner; allow
    // for transfer time between the server sending and the client seeing Ping.
    assert(close.at - pingAt >= 200, 'silent peer was disconnected before its Pong window');
    const cleanupDeadline = performance.now() + 3000;
    for (;;) {
        const [ttl, score] = await Promise.all([
            redis.send('PTTL', [probe.sessionKey]),
            redis.send('ZSCORE', [deadlinesKey, probe.sessionKey]),
        ]);
        if (Number(ttl) === -2 && score === null) return;
        assert(
            performance.now() < cleanupDeadline,
            'silent peer retained its routing lease after disconnect'
        );
        await Bun.sleep(25);
    }
}

try {
    for (const version of [2, 5]) {
        const probe = connectProbe(await seedNode(), true, version);
        probes.push(probe);
        const close = await within(probe.closed, 4000, `protocol ${version} Hello did not close`);
        assert.ifError(probe.failure);
        assert.equal(probe.acknowledged, false, `legacy protocol ${version} received HelloAck`);
        assert.equal(
            close.code,
            1002,
            `legacy protocol ${version} did not close with a protocol error`
        );
    }

    const nodes = await Promise.all([seedNode(), seedNode(), seedNode()]);
    const [reporting, pongOnly, silent] = nodes.map((node, index) =>
        connectProbe(node, index !== 2)
    );
    probes.push(reporting, pongOnly, silent);
    await Promise.all(
        [reporting, pongOnly, silent].map((probe) =>
            probe.expectOpen(probe.helloAck, 'waiting for v6 HelloAck', 4000)
        )
    );
    const [before] = await Promise.all([lease(pongOnly), lease(reporting), lease(silent)]);

    // Real WebSocket control frames; only the reporting client sends protobuf
    // heartbeats. Observe three native probes (the scaled 900s reporting span).
    await Promise.all([
        verifySilentPeer(silent),
        pongOnly.expectOpen(
            pongOnly.thirdPing,
            'waiting for repeated native Ping/Pong without node reports',
            9000
        ),
        (async () => {
            await reporting.heartbeat(0x20_0000_0000_0011n);
            await reporting.expectOpen(reporting.firstPing, 'waiting for first native Ping', 4000);
            await reporting.heartbeat(0x20_0000_0000_0001n);
            await reporting.expectOpen(
                reporting.thirdPing,
                'waiting for probes between node reports',
                9000
            );
            await reporting.heartbeat(0x20_0000_0000_ac51n);
        })(),
    ]);

    const [after] = await Promise.all([lease(pongOnly), lease(reporting)]);
    assert.equal(after.owner, before.owner, 'native keepalive changed the session owner');
    assert(
        after.deadline - before.deadline >= 2400,
        'native keepalive did not renew the quiet session lease'
    );
    for (const probe of [reporting, pongOnly]) {
        assert.ifError(probe.failure);
        assert.equal(
            probe.socket.readyState,
            WebSocket.OPEN,
            'responsive session disconnected despite native Pong'
        );
    }
    console.log(
        'PASS protocol v6 status reports, correlated HeartbeatAck, native Ping/Pong lease renewal and silent-peer expiry'
    );
} finally {
    for (const probe of probes) {
        if (probe.socket.readyState !== WebSocket.CLOSED) probe.socket.terminate();
    }
    await Promise.all(probes.map((probe) => probe.closed));
    if (authKeys.length) await redis.send('DEL', authKeys);
    await db.close();
    redis.close();
}
