import assert from 'node:assert/strict';
import WebSocket from 'ws';
import { apiBase } from '../integration/architecture-fixture';

export const platform = '00000000-0000-7000-8000-000000000001';
export const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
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
export const field = (tag: number, value: bigint | number | Buffer | string) => {
    if (typeof value === 'bigint' || typeof value === 'number')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const data = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(data.length), data]);
};
export function decode(data: Buffer) {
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
export function imei() {
    const base = `99${String(Math.floor(Math.random() * 1e12)).padStart(12, '0')}`;
    let sum = 0;
    for (let i = 0; i < 14; i++) {
        let digit = Number(base[i]) * (i % 2 ? 2 : 1);
        if (digit > 9) digit -= 9;
        sum += digit;
    }
    return base + String((10 - (sum % 10)) % 10);
}
const socketUrl = `${apiBase.replace('http:', 'ws:')}/edge/v1/connect`;
type NodeIdentity = { node: string; identity: string };
type Closed = { code: number; reason: string; at: number };

export async function within<T>(promise: Promise<T>, ms: number, message: string): Promise<T> {
    const timeout = Promise.withResolvers<never>();
    const timer = setTimeout(() => timeout.reject(new Error(message)), ms);
    try {
        return await Promise.race([promise, timeout.promise]);
    } finally {
        clearTimeout(timer);
    }
}

export async function seedNode(db: Bun.SQL): Promise<NodeIdentity> {
    const node = crypto.randomUUID(),
        identity = imei();
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    return { node, identity };
}

export function connectProbe(
    { node, identity }: NodeIdentity,
    autoPong: boolean,
    version = 6,
    helloFields?: readonly Buffer[]
) {
    const socket = new WebSocket(socketUrl, { autoPong });
    socket.binaryType = 'arraybuffer';
    const helloAck = Promise.withResolvers<void>();
    const pending = Promise.withResolvers<void>();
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
            field(3, tag === 24 && !acknowledged ? Buffer.alloc(0) : bytes(node)),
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
        if (helloFields) hello.push(...helloFields);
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
            if (message.has(22)) pending.resolve();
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
        pending: pending.promise,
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
        send(tag: number, payload: Buffer) {
            socket.send(envelope(tag, payload));
        },
        async heartbeat(nonce: bigint, activeVersion = 0n) {
            assert.equal(socket.readyState, WebSocket.OPEN);
            const ack = Promise.withResolvers<void>();
            pendingHeartbeat = { nonce, resolve: ack.resolve };
            socket.send(envelope(24, Buffer.concat([field(2, activeVersion), field(26, nonce)])));
            await expectOpen(ack.promise, 'waiting for correlated HeartbeatAck', 4000);
        },
    };
}
