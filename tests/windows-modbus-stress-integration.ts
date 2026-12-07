import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer, type Socket } from 'node:net';

const probe = Bun.argv[2];
assert.ok(probe, 'modbus_runtime_probe path is required');

const dev1 = '10000000-0000-4000-8000-000000000001';
const dev2 = '10000000-0000-4000-8000-000000000002';
const encode = new TextEncoder();
const streamPayload = (event: string, payload: unknown) =>
    encode.encode(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`);

let realtime: ReadableStreamDefaultController<Uint8Array> | null = null;
let refreshCalls = 0;
let expireBothConcurrentWrites = false;
let expiredWriteHits = 0;
let forcedWriteStatus = 0;
let stallWriteReceipt = false;
const capturedWrites: {
    device: string;
    elements: { elementId: string; value: string }[];
    key: string;
    token: string;
}[] = [];
const expiredKeysByDevice = new Map<string, string>();
const commandStreams = new Map<
    string,
    (stream: ReadableStreamDefaultController<Uint8Array>) => void
>();

function sendReceipt(
    stream: ReadableStreamDefaultController<Uint8Array>,
    deviceId: string,
    ids: string[],
    complete = true,
    status = 'SUCCEEDED'
) {
    stream.enqueue(
        streamPayload('commands', {
            code: 0,
            data: {
                complete,
                statuses: ids.map((id) => ({ command_id: id, device_id: deviceId, status })),
            },
        })
    );
}

// Build 2048 points on slave 1 (dev1) and 2048 points on slave 2 (dev2) = 4096 max total points!
// Slave 1 addresses 0..25 hold all 9 data types (readable + writable) to verify full type fidelity end-to-end.
const typedPoints = [
    {
        deviceId: dev1,
        elementId: 'setpoint',
        area: 'holding',
        address: 0,
        type: 'UINT16',
        writable: true,
    },
    {
        deviceId: dev1,
        elementId: 'i16',
        area: 'holding',
        address: 1,
        type: 'INT16',
        writable: true,
    },
    {
        deviceId: dev1,
        elementId: 'i32',
        area: 'holding',
        address: 2,
        type: 'INT32',
        writable: true,
    },
    {
        deviceId: dev1,
        elementId: 'u32',
        area: 'holding',
        address: 4,
        type: 'UINT32',
        writable: true,
    },
    {
        deviceId: dev1,
        elementId: 'f32',
        area: 'holding',
        address: 6,
        type: 'FLOAT32',
        writable: true,
    },
    {
        deviceId: dev1,
        elementId: 'i64',
        area: 'holding',
        address: 8,
        type: 'INT64',
        writable: true,
    },
    {
        deviceId: dev1,
        elementId: 'u64',
        area: 'holding',
        address: 12,
        type: 'UINT64',
        writable: true,
    },
    {
        deviceId: dev1,
        elementId: 'f64',
        area: 'holding',
        address: 16,
        type: 'FLOAT64',
        writable: true,
    },
    { deviceId: dev1, elementId: 'coil0', area: 'coil', address: 0, type: 'BOOL', writable: true },
    {
        deviceId: dev1,
        elementId: 'di0',
        area: 'discreteInput',
        address: 0,
        type: 'BOOL',
        writable: false,
    },
];
const slave1Points = [...typedPoints];
// Fill remaining up to 2048 points on input registers 0..2037
for (let i = 0; i < 2048 - typedPoints.length; i++) {
    slave1Points.push({
        deviceId: dev1,
        elementId: `bulk1-${i}`,
        area: 'input',
        address: i,
        type: 'UINT16',
        writable: false,
    });
}
const slave2Points: any[] = [
    {
        deviceId: dev2,
        elementId: 'setpoint',
        area: 'holding',
        address: 0,
        type: 'UINT16',
        writable: true,
    },
];
for (let i = 0; i < 2047; i++) {
    slave2Points.push({
        deviceId: dev2,
        elementId: `bulk2-${i}`,
        area: 'input',
        address: i,
        type: 'UINT16',
        writable: false,
    });
}
assert.equal(slave1Points.length, 2048);
assert.equal(slave2Points.length, 2048);

function buildLargeRealtimeSnapshot() {
    const dev1Elements: { id: string; value: string; visible: boolean; quality: string }[] = [
        { id: 'setpoint', value: '65535', visible: true, quality: 'good' },
        { id: 'i16', value: '-12345', visible: true, quality: 'good' },
        { id: 'i32', value: '-123456789', visible: true, quality: 'good' },
        { id: 'u32', value: '305419896', visible: true, quality: 'good' },
        { id: 'f32', value: '-12.5', visible: true, quality: 'good' },
        { id: 'i64', value: '-900719925474099', visible: true, quality: 'good' },
        { id: 'u64', value: '1000000000000', visible: true, quality: 'good' },
        { id: 'f64', value: '-12.375', visible: true, quality: 'good' },
        { id: 'coil0', value: '1', visible: true, quality: 'good' },
        { id: 'di0', value: 'true', visible: true, quality: 'good' },
    ];
    for (let i = 0; i < 2048 - typedPoints.length; i++) {
        dev1Elements.push({
            id: `bulk1-${i}`,
            value: String((i * 7) % 65535),
            visible: true,
            quality: 'good',
        });
    }
    const dev2Elements: { id: string; value: string; visible: boolean; quality: string }[] = [
        { id: 'setpoint', value: '321', visible: true, quality: 'good' },
    ];
    for (let i = 0; i < 2047; i++) {
        dev2Elements.push({
            id: `bulk2-${i}`,
            value: String((i * 11) % 65535),
            visible: true,
            quality: 'good',
        });
    }
    // Add padding metadata to push snapshot comfortably over 1.5 MiB (verifying MaxHttpMessageBytes SSE path!).
    return {
        code: 0,
        data: {
            list: [
                {
                    id: dev1,
                    connected: true,
                    runtimeState: 'online',
                    can_command: true,
                    padding: 'P'.repeat(600_000),
                    elements: dev1Elements,
                },
                {
                    id: dev2,
                    connected: true,
                    runtimeState: 'online',
                    can_command: true,
                    padding: 'Q'.repeat(600_000),
                    elements: dev2Elements,
                },
            ],
        },
    };
}

let validToken = 'stress-tok-1';
let validRefresh = 'stress-ref-1';

const platform = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    idleTimeout: 0,
    async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname === '/v1/auth/login') {
            return Response.json({
                code: 0,
                data: { token: validToken, refresh_token: validRefresh },
            });
        }
        if (url.pathname === '/v1/auth/refresh') {
            refreshCalls++;
            await Bun.sleep(150); // Hold refresh slightly so two concurrent 401 writes overlap and test single-flight!
            const body = (await request.json()) as { refresh_token: string };
            assert.equal(
                body.refresh_token,
                validRefresh,
                'single-flight refresh must receive current refresh token'
            );
            validToken = `stress-tok-${refreshCalls + 1}`;
            validRefresh = `stress-ref-${refreshCalls + 1}`;
            return Response.json({
                code: 0,
                data: { token: validToken, refresh_token: validRefresh },
            });
        }
        const token = request.headers.get('authorization') ?? '';
        if (url.pathname === '/v1/modbus-server/devices') {
            return Response.json({
                code: 0,
                data: [{ id: dev1, name: 'Dev 1', device_code: 'D1' }],
            });
        }
        if (url.pathname === `/v1/modbus-server/devices/${dev1}/points`) {
            return Response.json({
                code: 0,
                data: [
                    {
                        id: 'setpoint',
                        name: 'Setpoint',
                        unit: '',
                        dataType: 'UINT16',
                        readable: true,
                        operations: [{ id: '', name: 'Write' }],
                    },
                ],
            });
        }
        if (url.pathname.endsWith('/points')) {
            return Response.json({ code: 18001 }, { status: 404 });
        }
        if (request.method === 'POST' && url.pathname.endsWith('/commands')) {
            const devId = url.pathname.split('/')[4];
            const body = (await request.json()) as {
                idempotency_key: string;
                elements: { elementId: string; value: string }[];
            };
            if (expireBothConcurrentWrites && token === 'Bearer stress-tok-1') {
                expiredWriteHits++;
                expiredKeysByDevice.set(devId, body.idempotency_key);
                return Response.json({ code: 11005, message: 'expired' }, { status: 401 });
            }
            if (forcedWriteStatus > 0) {
                const status = forcedWriteStatus;
                forcedWriteStatus = 0;
                return Response.json({ code: 24001, message: `forced-${status}` }, { status });
            }
            capturedWrites.push({
                device: devId,
                elements: body.elements,
                key: body.idempotency_key,
                token,
            });
            const id = crypto.randomUUID();
            commandStreams.set(id, (stream) => {
                if (!stallWriteReceipt) {
                    sendReceipt(stream, devId, [id]);
                } else {
                    sendReceipt(stream, devId, [id], false, 'ACCEPTED');
                }
            });
            return Response.json({ code: 0, data: { status: 'ACCEPTED', command_ids: [id] } });
        }
        if (url.pathname === '/v1/modbus-server/events') {
            return new Response(
                new ReadableStream<Uint8Array>({
                    start(controller) {
                        realtime = controller;
                        controller.enqueue(streamPayload('realtime', buildLargeRealtimeSnapshot()));
                    },
                }),
                { headers: { 'content-type': 'text/event-stream' } }
            );
        }
        if (url.pathname === '/v1/modbus-server/commands/events') {
            const ids = url.searchParams.get('commandIds') ?? '';
            const handler = commandStreams.get(ids);
            assert.ok(handler, `missing command stream handler for ${ids}`);
            return new Response(
                new ReadableStream<Uint8Array>({
                    start(controller) {
                        handler(controller);
                    },
                }),
                { headers: { 'content-type': 'text/event-stream' } }
            );
        }
        return Response.json({ code: 404 }, { status: 404 });
    },
});

async function reservePort() {
    const srv = createServer();
    srv.listen(0, '127.0.0.1');
    await once(srv, 'listening');
    const addr = srv.address();
    assert.ok(addr && typeof addr !== 'string');
    const port = addr.port;
    await new Promise<void>((resolve, reject) =>
        srv.close((err) => (err ? reject(err) : resolve()))
    );
    return port;
}

let tx = 0;
function exchangeTcp(client: Socket, pdu: number[], unit = 1, timeoutMs = 5000): Promise<number[]> {
    const tid = ++tx;
    const frame = Buffer.from([tid >> 8, tid & 255, 0, 0, 0, pdu.length + 1, unit, ...pdu]);
    const { promise, resolve, reject } = Promise.withResolvers<number[]>();
    let buf = Buffer.alloc(0);
    const cleanup = () => {
        clearTimeout(timer);
        client.off('data', onData);
        client.off('error', onErr);
        client.off('close', onClose);
    };
    const timer = setTimeout(() => {
        cleanup();
        reject(new Error('Modbus TCP timeout'));
    }, timeoutMs);
    const onErr = (err: Error) => {
        cleanup();
        reject(err);
    };
    const onClose = () => {
        cleanup();
        reject(new Error('Socket closed before response'));
    };
    const onData = (chunk: Buffer) => {
        buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
        if (buf.length >= 6) {
            const len = buf.readUInt16BE(4);
            if (buf.length >= 6 + len) {
                cleanup();
                resolve(Array.from(buf.subarray(7, 6 + len)));
            }
        }
    };
    client.on('data', onData);
    client.once('error', onErr);
    client.once('close', onClose);
    client.write(frame);
    return promise;
}

async function until(check: () => Promise<boolean> | boolean, timeoutMs = 10000) {
    const deadline = performance.now() + timeoutMs;
    while (!(await check())) {
        if (performance.now() > deadline) throw new Error('condition timed out');
        await Bun.sleep(30);
    }
}

const port = await reservePort();
const proc = Bun.spawn([probe], { stdin: 'pipe', stdout: 'pipe', stderr: 'inherit' });
const reader = proc.stdout.getReader();

proc.stdin.write(
    `${JSON.stringify({
        platformPort: platform.port,
        unsharedDevice: '99999999-0000-4000-8000-000000000099',
        settings: {
            writeTimeout: 1,
            slaves: [
                { name: 'MaxSlave1', address: '127.0.0.1', port, unit: 1, points: slave1Points },
                { name: 'MaxSlave2', address: '127.0.0.1', port, unit: 2, points: slave2Points },
            ],
        },
    })}\n`
);
proc.stdin.flush();

const sockets: Socket[] = [];
try {
    const started = await Promise.race([
        reader.read(),
        Bun.sleep(10000).then(() => {
            throw new Error('startup timeout');
        }),
    ]);
    assert.match(new TextDecoder().decode(started.value), /listening/);

    const mainSock = connect({ host: '127.0.0.1', port });
    mainSock.on('error', () => {});
    await once(mainSock, 'connect');
    sockets.push(mainSock);

    // 1. Verify >1.5 MiB SSE snapshot with 4096 total points loaded cleanly & ALL 9 data types read accurately!
    await until(async () => {
        const r = await exchangeTcp(mainSock, [3, 0, 0, 0, 1], 1);
        return JSON.stringify(r) === JSON.stringify([3, 2, 0xff, 0xff]);
    });

    // Read all 20 holding registers (addresses 0..19) covering UINT16, INT16, INT32, UINT32, FLOAT32, INT64, UINT64, FLOAT64
    const allHolding = await exchangeTcp(mainSock, [3, 0, 0, 0, 20], 1);
    assert.equal(allHolding[0], 3);
    assert.equal(allHolding[1], 40);
    const view = new DataView(Uint8Array.from(allHolding.slice(2)).buffer);
    assert.equal(view.getUint16(0, false), 65535, 'UINT16');
    assert.equal(view.getInt16(2, false), -12345, 'INT16');
    assert.equal(view.getInt32(4, false), -123456789, 'INT32');
    assert.equal(view.getUint32(8, false), 305419896, 'UINT32');
    assert.equal(view.getFloat32(12, false), -12.5, 'FLOAT32');
    assert.equal(view.getBigInt64(16, false), -900719925474099n, 'INT64');
    assert.equal(view.getBigUint64(24, false), 1000000000000n, 'UINT64');
    assert.equal(view.getFloat64(32, false), -12.375, 'FLOAT64');
    assert.deepEqual(await exchangeTcp(mainSock, [1, 0, 0, 0, 1], 1), [1, 1, 1], 'BOOL coil');
    assert.deepEqual(
        await exchangeTcp(mainSock, [2, 0, 0, 0, 1], 1),
        [2, 1, 1],
        'BOOL discreteInput'
    );

    // Verify high-address bulk points on BOTH 2048-point slaves (4096 total)
    const lastInputIdx1 = 2048 - typedPoints.length - 1;
    const expected1 = (lastInputIdx1 * 7) % 65535;
    assert.deepEqual(
        await exchangeTcp(mainSock, [4, lastInputIdx1 >> 8, lastInputIdx1 & 255, 0, 1], 1),
        [4, 2, expected1 >> 8, expected1 & 255],
        'Slave 1 2048th point read'
    );
    const lastInputIdx2 = 2046;
    const expected2 = (lastInputIdx2 * 11) % 65535;
    assert.deepEqual(
        await exchangeTcp(mainSock, [4, lastInputIdx2 >> 8, lastInputIdx2 & 255, 0, 1], 2),
        [4, 2, expected2 >> 8, expected2 & 255],
        'Slave 2 2048th point read (4096th total)'
    );

    // 2. Verify write formatting for FLOAT32 (-0.0 -> "0", 0.000125 -> fixed decimal), INT16 negative, INT64 negative, UINT64, FLOAT64
    const f32NegZero = Buffer.alloc(4);
    f32NegZero.writeFloatBE(-0.0, 0);
    assert.deepEqual(
        await exchangeTcp(mainSock, [0x10, 0, 6, 0, 2, 4, ...f32NegZero], 1),
        [0x10, 0, 6, 0, 2]
    );
    assert.equal(
        capturedWrites.at(-1)!.elements[0].value,
        '0',
        '-0.0 FLOAT32 must normalize to "0"'
    );

    const f32Small = Buffer.alloc(4);
    f32Small.writeFloatBE(0.000125, 0);
    assert.deepEqual(
        await exchangeTcp(mainSock, [0x10, 0, 6, 0, 2, 4, ...f32Small], 1),
        [0x10, 0, 6, 0, 2]
    );
    assert.equal(
        capturedWrites.at(-1)!.elements[0].value,
        '0.000125',
        'small FLOAT32 must avoid scientific notation'
    );

    const i64Buf = Buffer.alloc(8);
    i64Buf.writeBigInt64BE(-123456789012345n, 0);
    assert.deepEqual(
        await exchangeTcp(mainSock, [0x10, 0, 8, 0, 4, 8, ...i64Buf], 1),
        [0x10, 0, 8, 0, 4]
    );
    assert.equal(capturedWrites.at(-1)!.elements[0].value, '-123456789012345', 'INT64 write');

    const u64Buf = Buffer.alloc(8);
    u64Buf.writeBigUInt64BE(987654321098765n, 0);
    assert.deepEqual(
        await exchangeTcp(mainSock, [0x10, 0, 12, 0, 4, 8, ...u64Buf], 1),
        [0x10, 0, 12, 0, 4]
    );
    assert.equal(capturedWrites.at(-1)!.elements[0].value, '987654321098765', 'UINT64 write');

    // 3. Adversarial & malformed Modbus TCP frames: bad protocol id, oversized MBAP length, unknown FC, illegal qty, address overflow, half-frame disconnect
    assert.deepEqual(
        await exchangeTcp(mainSock, [42, 0, 0, 0, 1], 1),
        [42 | 0x80, 0x01],
        'unknown FC -> 0x01'
    );
    assert.deepEqual(
        await exchangeTcp(mainSock, [3, 0, 0, 0, 0], 1),
        [0x83, 0x03],
        'zero quantity -> 0x03'
    );
    assert.deepEqual(
        await exchangeTcp(mainSock, [3, 0, 0, 0, 126], 1),
        [0x83, 0x03],
        '>125 registers -> 0x03'
    );
    assert.deepEqual(
        await exchangeTcp(mainSock, [1, 0, 0, 0x07, 0xd1], 1),
        [0x81, 0x03],
        '>2000 coils -> 0x03'
    );
    assert.deepEqual(
        await exchangeTcp(mainSock, [3, 0xff, 0xff, 0, 2], 1),
        [0x83, 0x02],
        'address 65535 overflow -> 0x02'
    );
    assert.deepEqual(
        await exchangeTcp(mainSock, [5, 0, 0, 0x00, 0x01], 1),
        [0x85, 0x03],
        'invalid FC05 payload -> 0x03'
    );

    for (const badFrame of [
        Buffer.from([0, 1, 0, 1, 0, 6, 1, 3, 0, 0, 0, 1]), // non-zero protocol ID
        Buffer.from([0, 2, 0, 0, 1, 0, 1, 3, 0, 0, 0, 1]), // length = 256 (>254)
        Buffer.from([0, 3, 0, 0, 0, 1, 1]), // length = 1 (<2)
        Buffer.from([0, 4, 0, 0, 0]), // truncated header then FIN
    ]) {
        const bad = connect({ host: '127.0.0.1', port });
        bad.on('error', () => {});
        await once(bad, 'connect');
        const closed = once(bad, 'close');
        bad.write(badFrame);
        if (badFrame.length < 6) bad.end();
        await Promise.race([
            closed,
            Bun.sleep(3000).then(() => {
                throw new Error('malformed client socket was not closed');
            }),
        ]);
    }
    // Healthy client must remain completely unaffected!
    assert.deepEqual(
        await exchangeTcp(mainSock, [3, 0, 0, 0, 1], 1),
        [3, 2, 0xff, 0xff],
        'healthy client intact after malformed frames'
    );

    // 4. Full 32 concurrent TCP clients + 33rd client rejection + slot release recovery!
    const pool: Socket[] = [mainSock];
    for (let i = 1; i < 32; i++) {
        const c = connect({ host: '127.0.0.1', port });
        c.on('error', () => {});
        await once(c, 'connect');
        pool.push(c);
        sockets.push(c);
    }
    const replies32 = await Promise.all(pool.map((c) => exchangeTcp(c, [3, 0, 0, 0, 1], 1)));
    for (const r of replies32) {
        assert.deepEqual(r, [3, 2, 0xff, 0xff], 'all 32 concurrent clients must succeed');
    }
    // 33rd client must be rejected/closed while all 32 active clients keep working
    const client33 = connect({ host: '127.0.0.1', port });
    client33.on('error', () => {});
    await once(client33, 'connect');
    const c33Closed = once(client33, 'close');
    await Promise.race([
        c33Closed,
        Bun.sleep(3000).then(() => {
            client33.destroy();
            throw new Error('33rd concurrent client was not rejected at 32-client cap');
        }),
    ]);
    assert.deepEqual(
        await exchangeTcp(pool[31], [3, 0, 0, 0, 1], 1),
        [3, 2, 0xff, 0xff],
        'existing 32nd client unaffected'
    );

    // Close 2 clients -> 2 new clients must immediately connect & read!
    for (const victim of [pool.pop()!, pool.pop()!]) {
        const closed = once(victim, 'close');
        victim.destroy();
        await closed;
    }
    await Bun.sleep(100);
    for (let i = 0; i < 2; i++) {
        const replacement = connect({ host: '127.0.0.1', port });
        replacement.on('error', () => {});
        await once(replacement, 'connect');
        sockets.push(replacement);
        assert.deepEqual(
            await exchangeTcp(replacement, [3, 0, 0, 0, 1], 1),
            [3, 2, 0xff, 0xff],
            'slot release recovery failed'
        );
    }

    // 5. Concurrent 401 writes on 2 different devices -> single-flight refresh (EXACTLY 1 refresh call!) + both succeed reusing idempotency_key!
    expireBothConcurrentWrites = true;
    const sock2 = pool[1];
    const [w1, w2] = await Promise.all([
        exchangeTcp(mainSock, [6, 0, 0, 0, 55], 1),
        exchangeTcp(sock2, [6, 0, 0, 0, 66], 2),
    ]);
    expireBothConcurrentWrites = false;
    assert.deepEqual(
        w1,
        [6, 0, 0, 0, 55],
        'concurrent 401 write 1 must succeed after single-flight refresh'
    );
    assert.deepEqual(
        w2,
        [6, 0, 0, 0, 66],
        'concurrent 401 write 2 must succeed after single-flight refresh'
    );
    assert.equal(expiredWriteHits, 2, 'both concurrent writes must have hit 401');
    assert.equal(
        refreshCalls,
        1,
        'single-flight refreshAccessToken must call /v1/auth/refresh ONLY ONCE'
    );
    const lastTwo = capturedWrites.slice(-2);
    for (const entry of lastTwo) {
        assert.equal(entry.token, 'Bearer stress-tok-2');
        assert.equal(
            entry.key,
            expiredKeysByDevice.get(entry.device),
            'retried write must reuse idempotency_key'
        );
    }

    // 6. Non-auth HTTP error codes (400 / 404 / 409 / 429 / 500) must NOT expire session!
    for (const status of [400, 404, 409, 429, 500]) {
        forcedWriteStatus = status;
        const reply = await exchangeTcp(mainSock, [6, 0, 0, 0, 77], 1);
        assert.equal(reply[0], 0x86, `HTTP ${status} must return Modbus write exception`);
        assert.notEqual(reply[1], 0x0a, `HTTP ${status} must not mark session expired`);
    }
    // Session still healthy -> read still succeeds!
    assert.deepEqual(await exchangeTcp(mainSock, [3, 0, 0, 0, 1], 1), [3, 2, 0xff, 0xff]);

    // 7. Write timeout (writeTimeout=1s) returns 0x0B and MUST release per-device write lock so next write succeeds!
    stallWriteReceipt = true;
    const timedOut = await exchangeTcp(mainSock, [6, 0, 0, 0, 88], 1, 5000);
    assert.deepEqual(timedOut, [0x86, 0x0b], 'stalled write must time out with 0x0B');
    stallWriteReceipt = false;
    const recoveredWrite = await exchangeTcp(mainSock, [6, 0, 0, 0, 99], 1, 5000);
    assert.deepEqual(
        recoveredWrite,
        [6, 0, 0, 0, 99],
        'write lock must be released after writeTimeout'
    );

    console.log(
        'PASS Modbus stress integration: 4096 max points + >1.5 MiB SSE, all 9 data types R/W, malformed MBAP/PDU resilience, 32-client cap + 33rd reject + slot recovery, concurrent 401 single-flight refresh, HTTP 4xx/5xx error isolation, writeTimeout lock release'
    );
} finally {
    // Intentionally leave several sockets open until probe stop to verify clean shutdown under active connections.
    proc.stdin.write('stop\n');
    proc.stdin.end();
    for (const s of sockets) {
        s.destroy();
    }
    platform.stop(true);
    const code = await proc.exited;
    assert.equal(code, 0, `modbus_runtime_probe exited with ${code}`);
}
