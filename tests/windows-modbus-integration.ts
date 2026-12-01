import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer } from 'node:net';

const probe = Bun.argv[2];
const device = '10000000-0000-4000-8000-000000000001';
const unsharedDevice = '10000000-0000-4000-8000-000000000002';
const commandIds = [
    '20000000-0000-4000-8000-000000000001',
    '20000000-0000-4000-8000-000000000002',
    '20000000-0000-4000-8000-000000000003',
    '20000000-0000-4000-8000-000000000004',
];
const encode = new TextEncoder();
const streamPayload = (event: string, payload: unknown) =>
    encode.encode('event: ' + event + '\ndata: ' + JSON.stringify(payload) + '\n\n');
const deviceRow = (value: string, canCommand = true) => ({
    id: device,
    connected: true,
    can_command: canCommand,
    elements: [{ id: 'setpoint', value, visible: true, quality: 'good' }],
});
let realtime: ReadableStreamDefaultController<Uint8Array> | null = null;
let writes = 0;
let reads = 0;
let reconnects = 0;
let refreshed = false;
let sessionRevoked = false;
let refreshDenied = false;
let commandDenied = false;
let rejectedPosts = 0;
let releaseFirstCommand: (() => void) | undefined;
let releaseLateCommand: (() => void) | undefined;
const requests: unknown[] = [];

const platform = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    idleTimeout: 0,
    async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname === '/v1/auth/login') {
            assert.deepEqual(await request.json(), { username: 'fixture', password: 'fixture-only' });
            return Response.json({ code: 0, data: { token: 'test-first', refresh_token: 'test-refresh' } });
        }
        if (url.pathname === '/v1/auth/refresh') {
            if (sessionRevoked) {
                refreshDenied = true;
                return Response.json({ code: 11006 }, { status: 401 });
            }
            assert.deepEqual(await request.json(), { refresh_token: 'test-refresh' });
            refreshed = true;
            return Response.json({ code: 0, data: { token: 'test-next', refresh_token: 'test-next-refresh' } });
        }
        const token = request.headers.get('authorization');
        assert.ok(token === 'Bearer test-first' || token === 'Bearer test-next');
        if (url.pathname === '/v1/modbus-server/devices') {
            return Response.json({ code: 0, data: [{ id: device, name: 'Authorized device', device_code: 'fixture' }] });
        }
        if (url.pathname === '/v1/modbus-server/devices/' + device + '/points') {
            return Response.json({ code: 0, data: [{ id: 'setpoint', name: 'Setpoint', unit: 'V', dataType: 'UINT16', operations: [{ id: '', name: 'Write' }] }] });
        }
        if (url.pathname === '/v1/modbus-server/devices/' + unsharedDevice + '/points') {
            return Response.json({ code: 18001 }, { status: 404 });
        }
        if (request.method === 'POST' && url.pathname.endsWith('/commands')) {
            assert.equal(url.pathname, '/v1/modbus-server/devices/' + device + '/commands');
            if (commandDenied) {
                rejectedPosts++;
                return Response.json({ code: 11007 }, { status: 403 });
            }
            const body = await request.json();
            assert.match(body.idempotency_key, /^[0-9a-f-]{36}$/i);
            requests.push(body.elements);
            return Response.json({ code: 0, data: { status: 'ACCEPTED', command_ids: [commandIds[writes++]] } });
        }
        assert.equal(request.headers.get('accept'), 'text/event-stream');
        const id = url.searchParams.get('commandIds');
        assert.equal(url.pathname, id ? '/v1/modbus-server/commands/events' : '/v1/modbus-server/events');
        if (!id) assert.deepEqual(url.searchParams.get('deviceIds')?.split(','), [device, unsharedDevice]);
        if (!id && reads && token === 'Bearer test-first') return Response.json({ code: 11006 }, { status: 401 });
        return new Response(new ReadableStream<Uint8Array>({
            start(controller) {
                if (!id) {
                    reads++;
                    realtime = controller;
                    controller.enqueue(streamPayload('realtime', {
                        code: 0, data: { list: reads === 1 ? [] : [deviceRow('15')] },
                    }));
                    return;
                }
                if (id === commandIds[0] && reconnects++ === 0) {
                    controller.enqueue(streamPayload('commands', {
                        code: 0, data: { complete: false, statuses: [{ command_id: id, device_id: device, status: 'ACCEPTED' }] },
                    }));
                    releaseFirstCommand = () => controller.close();
                    return;
                }
                if (id === commandIds[2]) return;
                if (id === commandIds[3]) {
                    releaseLateCommand = () => controller.enqueue(streamPayload('commands', {
                        code: 0, data: { complete: true, statuses: [{ command_id: id, device_id: device, status: 'SUCCEEDED' }] },
                    }));
                    return;
                }
                controller.enqueue(streamPayload('commands', {
                    code: 0, data: { complete: true, statuses: [
                        { command_id: id, device_id: device, status: id === commandIds[0] ? 'SUCCEEDED' : 'READBACK_MISMATCH' },
                    ] },
                }));
            },
        }), { headers: { 'content-type': 'text/event-stream' } });
    },
});

async function reservePort() {
    const reservation = createServer();
    reservation.listen(0, '127.0.0.1');
    await once(reservation, 'listening');
    const address = reservation.address();
    assert.ok(address && typeof address !== 'string');
    const reserved = address.port;
    await new Promise<void>((resolve, reject) => reservation.close((error) => error ? reject(error) : resolve()));
    return reserved;
}
const port = await reservePort();
const secondPort = await reservePort();
const process = Bun.spawn([probe], { stdin: 'pipe', stdout: 'pipe', stderr: 'inherit' });
process.stdin.write(JSON.stringify({
    platformPort: platform.port,
    unsharedDevice,
    settings: {
        writeTimeout: 2,
        slaves: [
            {
                name: '从站 1',
                address: '127.0.0.1',
                port,
                unit: 1,
                points: [
                    { deviceId: device, elementId: 'setpoint', area: 'holding', address: 0, type: 'UINT16', writable: true },
                    { deviceId: device, elementId: 'setpoint', area: 'input', address: 0, type: 'UINT16', writable: false },
                    { deviceId: unsharedDevice, elementId: 'setpoint', area: 'holding', address: 2, type: 'UINT16', writable: true },
                ],
            },
            {
                name: '从站 2',
                address: '127.0.0.1',
                port: secondPort,
                unit: 2,
                points: [
                    { deviceId: device, elementId: 'setpoint', area: 'holding', address: 0, type: 'UINT16', writable: false },
                ],
            },
            {
                name: '从站 3',
                address: '127.0.0.1',
                port,
                unit: 3,
                points: [
                    { deviceId: device, elementId: 'setpoint', area: 'holding', address: 0, type: 'UINT16', writable: false },
                ],
            },
        ],
    },
}) + '\n');
process.stdin.flush();

async function until(check: () => boolean | Promise<boolean>) {
    const deadline = performance.now() + 8000;
    while (!(await check())) {
        if (performance.now() > deadline) throw new Error('operation timed out');
        await Bun.sleep(25);
    }
}
const reader = process.stdout.getReader();
let socket: ReturnType<typeof connect> | undefined;
let observer: ReturnType<typeof connect> | undefined;
let secondSocket: ReturnType<typeof connect> | undefined;
try {
    const started = await Promise.race([reader.read(), Bun.sleep(10000).then(() => { throw new Error('gateway startup timed out'); })]);
    assert.match(new TextDecoder().decode(started.value), /listening/);
    await until(() => reads === 1);
    socket = connect({ host: '127.0.0.1', port });
    await once(socket, 'connect');
    observer = connect({ host: '127.0.0.1', port });
    await once(observer, 'connect');
    secondSocket = connect({ host: '127.0.0.1', port: secondPort });
    await once(secondSocket, 'connect');
    let transaction = 0;
    function exchange(pdu: number[], unit = 1) {
        assert.ok(socket);
        return exchangeTcp(socket, pdu, unit);
    }
    function exchangeTcp(client: ReturnType<typeof connect>, pdu: number[], unit = 1) {
        const tid = ++transaction;
        const size = pdu.length + 1;
        client.write(Buffer.from([tid >> 8, tid & 255, 0, 0, 0, size, unit, ...pdu]));
        return new Promise<number[]>((resolve, reject) => {
            let pending = Buffer.alloc(0);
            const timeout = setTimeout(() => {
                client.off('data', data);
                reject(new Error('missing Modbus response'));
            }, 5000);
            function data(chunk: Buffer) {
                pending = Buffer.concat([pending, chunk]);
                if (pending.length < 6 || pending.length < pending.readUInt16BE(4) + 6) return;
                clearTimeout(timeout);
                client.off('data', data);
                assert.equal(pending.readUInt16BE(0), tid);
                assert.equal(pending[6], unit);
                resolve(Array.from(pending.subarray(7)));
            }
            client.on('data', data);
        });
    }
    const read = [3, 0, 0, 0, 1];
    const write = [6, 0, 0, 0, 21];
    async function waitForRead(expected: number[], connection?: ReturnType<typeof connect>) {
        await until(async () => {
            const reply = await (connection ? exchangeTcp(connection, read) : exchange(read));
            return JSON.stringify(reply) === JSON.stringify(expected);
        });
    }
    await waitForRead([0x83, 11]);
    assert.deepEqual(await exchange(write), [0x86, 11], 'a logged-in account without a share cannot write');
    assert.equal(writes, 0);
    const authorized = realtime as ReadableStreamDefaultController<Uint8Array> | null;
    assert.ok(authorized);
    authorized.enqueue(streamPayload('realtime', { code: 0, delta: { upsert: [deviceRow('12')], remove: [] } }));
    await waitForRead([3, 2, 0, 12]);
    assert.deepEqual(await exchange([4, 0, 0, 0, 1]), [4, 2, 0, 12]);
    assert.deepEqual(await exchange(read, 2), [0x83, 10]);
    assert.deepEqual(await exchange(read, 3), [3, 2, 0, 12], 'same port responds independently on unit 3');
    assert.deepEqual(await exchangeTcp(secondSocket, read, 2), [3, 2, 0, 12], 'second port slave responds on its own unit');
    assert.deepEqual(await exchangeTcp(secondSocket, read, 1), [0x83, 10], 'second port rejects unconfigured unit');
    assert.deepEqual(await exchange([3, 0, 1, 0, 1]), [0x83, 2]);
    assert.deepEqual(await exchange([3, 0, 2, 0, 1]), [0x83, 11], 'an unshared device cannot be read through a stale mapping');
    assert.deepEqual(await exchange([6, 0, 2, 0, 21]), [0x86, 11], 'an unshared device cannot be written through a stale mapping');
    commandDenied = true;
    assert.deepEqual(await exchange(write), [0x86, 4], 'the server can deny a write before the SSE permission update arrives');
    assert.equal(rejectedPosts, 1);
    assert.equal(writes, 0);
    commandDenied = false;
    let replied = false;
    const first = exchange(write).then((reply) => { replied = true; return reply; });
    await until(() => !!releaseFirstCommand);
    assert.equal(replied, false);
    const closeFirst = releaseFirstCommand!;
    closeFirst();
    assert.deepEqual(await first, write);
    assert.equal(reconnects, 2);
    assert.deepEqual(requests[0], [{ elementId: 'setpoint', value: '21' }]);
    assert.deepEqual(await exchange(read), [3, 2, 0, 12], 'write target must not replace telemetry');
    assert.deepEqual(await exchange(write), [0x86, 4]);
    assert.deepEqual(await exchange(write), [0x86, 11]);
    assert.equal(writes, 3);
    const stream = realtime as ReadableStreamDefaultController<Uint8Array> | null;
    assert.ok(stream);
    // Observe the permission update on a separate connection while a write is in flight.
    const late = exchange(write);
    await until(() => !!releaseLateCommand);
    stream.enqueue(streamPayload('realtime', { code: 0, delta: { upsert: [deviceRow('13', false)], remove: [] } }));
    await waitForRead([3, 2, 0, 13], observer);
    releaseLateCommand!();
    assert.deepEqual(await late, [0x86, 4], 'a success event arriving after revocation must not acknowledge a write');
    assert.deepEqual(await exchange(read), [3, 2, 0, 13]);
    assert.deepEqual(await exchange(write), [0x86, 2]);
    assert.equal(writes, 4, 'revoked command permission must not submit a new write');
    stream.close();
    await waitForRead([0x83, 10]);
    await until(() => reads === 2);
    assert.equal(refreshed, true);
    await waitForRead([3, 2, 0, 15]);
    const recovered = realtime as ReadableStreamDefaultController<Uint8Array> | null;
    assert.ok(recovered);
    recovered.enqueue(streamPayload('realtime', { code: 0, delta: { upsert: [], remove: [device] } }));
    await waitForRead([0x83, 11]);
    assert.deepEqual(await exchange(write), [0x86, 11], 'removed device must not accept a new write');
    assert.equal(writes, 4);
    sessionRevoked = true;
    recovered.enqueue(streamPayload('error', { code: 11006, message: 'session revoked' }));
    await until(() => refreshDenied);
    assert.deepEqual(await exchange(read), [0x83, 10], 'revoked session cannot read');
    assert.deepEqual(await exchange(write), [0x86, 10], 'revoked session cannot write');
    assert.equal(writes, 4);
    console.log(`PASS TCP and WinHTTP: unshared devices, server-side denial, operation revocation, device scope revocation and session revocation`);
} finally {
    socket?.destroy();
    observer?.destroy();
    secondSocket?.destroy();
    process.stdin.write('stop\n');
    process.stdin.end();
    platform.stop(true);
    const exit = await process.exited;
    assert.equal(exit, 0);
}
