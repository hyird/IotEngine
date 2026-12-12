import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer, type Socket } from 'node:net';

const probe = Bun.argv[2];
const device = '10000000-0000-4000-8000-000000000001';
const unsharedDevice = '10000000-0000-4000-8000-000000000002';
const otherUnit = 3;
const otherAddress = 1;
const commandAddress = 6;
const mqttMessageId = '20000000-0000-4000-8000-000000000001';
const extraMappings = [
    { elementId: 'coil-a', area: 'coil', address: 0, type: 'BOOL', writable: true },
    { elementId: 'coil-b', area: 'coil', address: 1, type: 'BOOL', writable: true },
    { elementId: 'coil-c', area: 'coil', address: 2, type: 'BOOL', writable: true },
    { elementId: 'contact-a', area: 'discreteInput', address: 0, type: 'BOOL', writable: false },
    { elementId: 'contact-b', area: 'discreteInput', address: 1, type: 'BOOL', writable: false },
    { elementId: 'wide', area: 'holding', address: 3, type: 'UINT32', writable: true },
    { elementId: 'trim', area: 'holding', address: 5, type: 'UINT16', writable: true },
];
const commandMappings = [
    { elementId: 'request-number', address: commandAddress },
    { elementId: 'command-setpoint', address: commandAddress + 1 },
].map((point) => ({
    ...point,
    area: 'holding',
    type: 'UINT16',
    readable: false,
    writable: true,
    mqttMessageId,
}));
type CatalogPoint = {
    id: string;
    name: string;
    unit: string;
    dataType: string;
    readable?: boolean;
    operations: { id: string; name: string }[];
};
const catalog: CatalogPoint[] = [
    // Older platforms omitted readable.
    {
        id: 'setpoint',
        name: 'Setpoint',
        unit: 'V',
        dataType: 'UINT16',
        operations: [{ id: '', name: 'Write' }],
    },
    {
        id: 'signed-reading',
        name: 'Signed reading',
        unit: '',
        dataType: 'BCD_SIGNED',
        operations: [],
    },
    ...extraMappings.map((point) => ({
        id: point.elementId,
        name: point.elementId,
        unit: '',
        dataType: point.type,
        readable: true,
        operations: point.writable ? [{ id: '', name: 'Write' }] : [],
    })),
    ...commandMappings.map((point) => ({
        id: point.elementId,
        name: point.elementId,
        unit: '',
        dataType: point.type,
        readable: point.readable,
        operations: [{ id: point.mqttMessageId, name: 'Set target' }],
    })),
];
const encode = new TextEncoder();
const streamPayload = (event: string, payload: unknown) =>
    encode.encode('event: ' + event + '\ndata: ' + JSON.stringify(payload) + '\n\n');
const realtimeRow = (id: string, values: Record<string, string>, canCommand = true) => ({
    id,
    connected: true,
    runtimeState: 'online',
    can_command: canCommand,
    elements: Object.entries(values).map(([id, value]) => ({
        id,
        value,
        visible: true,
        quality: 'good',
    })),
});
const deviceRow = (value: string, canCommand = true) =>
    realtimeRow(
        device,
        {
            setpoint: value,
            'coil-a': 'true',
            'coil-b': 'false',
            'coil-c': 'true',
            'contact-a': 'false',
            'contact-b': 'true',
            wide: '305419896',
            trim: '9',
            'signed-reading': '-12.375',
        },
        canCommand
    );
type EventStream = ReadableStreamDefaultController<Uint8Array>;
type CommandElement = { elementId: string; value: string };
type CommandReceipt = (stream: EventStream, ids: string[]) => void;
function sendReceipt(stream: EventStream, ids: string[], complete = true, status = 'SUCCEEDED') {
    stream.enqueue(
        streamPayload('commands', {
            code: 0,
            data: {
                complete,
                statuses: ids.map((id) => ({ command_id: id, device_id: device, status })),
            },
        })
    );
}
let expectedWrite:
    | {
          elements: CommandElement[];
          receipt: CommandReceipt;
          commandCount: number;
          mqttMessageId?: string;
      }
    | undefined;
function expectWrite(
    elements: CommandElement[],
    receipt: CommandReceipt = sendReceipt,
    commandCount = 1,
    mqttMessageId?: string
) {
    assert.equal(
        expectedWrite,
        undefined,
        'the previous expected write must have submitted its command'
    );
    expectedWrite = { elements, receipt, commandCount, mqttMessageId };
}
let realtime: EventStream | null = null;
let reads = 0;
let refreshed = false;
let refreshCount = 0;
let sessionRevoked = false;
let refreshDenied = false;
let commandRejection: { status: number; code: number } | undefined;
let expireNextCommandPost = false;
let expiredCommandPosts = 0;
let lastExpiredCommandKey = '';
let rejectedPosts = 0;
const commandStreams = new Map<string, (stream: EventStream) => void>();
const requests: unknown[] = [];

const platform = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    idleTimeout: 0,
    async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname === '/v1/auth/login') {
            assert.deepEqual(await request.json(), {
                username: 'fixture',
                password: 'fixture-only',
            });
            return Response.json({
                code: 0,
                data: { token: 'test-first', refresh_token: 'test-refresh' },
            });
        }
        if (url.pathname === '/v1/auth/refresh') {
            if (sessionRevoked) {
                refreshDenied = true;
                return Response.json({ code: 11006 }, { status: 401 });
            }
            const body = await request.json();
            refreshCount++;
            if (refreshCount === 1) {
                assert.deepEqual(body, { refresh_token: 'test-refresh' });
                refreshed = true;
                return Response.json({
                    code: 0,
                    data: { token: 'test-next', refresh_token: 'test-next-refresh' },
                });
            }
            assert.deepEqual(body, { refresh_token: 'test-next-refresh' });
            return Response.json({
                code: 0,
                data: { token: 'test-third', refresh_token: 'test-third-refresh' },
            });
        }
        const token = request.headers.get('authorization');
        assert.ok(
            token === 'Bearer test-first' ||
                token === 'Bearer test-next' ||
                token === 'Bearer test-third'
        );
        if (url.pathname === '/v1/modbus-server/devices') {
            return Response.json({
                code: 0,
                data: [{ id: device, name: 'Authorized device', device_code: 'fixture' }],
            });
        }
        if (url.pathname === '/v1/modbus-server/devices/' + device + '/points') {
            return Response.json({ code: 0, data: catalog });
        }
        if (url.pathname === '/v1/modbus-server/devices/' + unsharedDevice + '/points') {
            return Response.json({ code: 18001 }, { status: 404 });
        }
        if (request.method === 'POST' && url.pathname.endsWith('/commands')) {
            const body = await request.json();
            assert.equal(url.pathname, '/v1/modbus-server/devices/' + device + '/commands');
            if (expireNextCommandPost) {
                expireNextCommandPost = false;
                expiredCommandPosts++;
                lastExpiredCommandKey = body.idempotency_key;
                return Response.json({ code: 11005, message: 'token expired' }, { status: 401 });
            }
            if (commandRejection) {
                rejectedPosts++;
                const { status, code } = commandRejection;
                return Response.json({ code }, { status });
            }
            requests.push(body.elements);
            assert.match(body.idempotency_key, /^[0-9a-f-]{36}$/i);
            if (lastExpiredCommandKey) {
                assert.equal(
                    body.idempotency_key,
                    lastExpiredCommandKey,
                    'retried POST after 401 refresh must reuse idempotency_key'
                );
                assert.equal(
                    token,
                    'Bearer test-third',
                    'retried POST must use refreshed access token'
                );
                lastExpiredCommandKey = '';
            }
            assert.ok(expectedWrite, 'unexpected platform command');
            const { elements, receipt, commandCount, mqttMessageId } = expectedWrite;
            assert.deepEqual(body.elements, elements);
            assert.equal(body.mqttMessageId, mqttMessageId);
            expectedWrite = undefined;
            const ids = Array.from({ length: commandCount }, () => crypto.randomUUID());
            commandStreams.set(ids.slice().sort().join(','), (stream) => receipt(stream, ids));
            return Response.json({ code: 0, data: { status: 'ACCEPTED', command_ids: ids } });
        }
        assert.equal(request.headers.get('accept'), 'text/event-stream');
        const id = url.searchParams.get('commandIds');
        assert.equal(
            url.pathname,
            id ? '/v1/modbus-server/commands/events' : '/v1/modbus-server/events'
        );
        if (!id)
            assert.deepEqual(url.searchParams.get('deviceIds')?.split(','), [
                device,
                unsharedDevice,
            ]);
        if (!id && sessionRevoked) return Response.json({ code: 11006 }, { status: 401 });
        if (!id && reads && token === 'Bearer test-first')
            return Response.json({ code: 11006 }, { status: 401 });
        const commandStream = id ? commandStreams.get(id.split(',').sort().join(',')) : undefined;
        if (id)
            assert.ok(
                commandStream,
                'command SSE must subscribe to exactly the accepted command IDs'
            );
        return new Response(
            new ReadableStream<Uint8Array>({
                start(controller) {
                    if (!id) {
                        reads++;
                        realtime = controller;
                        controller.enqueue(
                            streamPayload('realtime', {
                                code: 0,
                                data: { list: reads === 1 ? [] : [deviceRow('15')] },
                            })
                        );
                        return;
                    }
                    commandStream!(controller);
                },
            }),
            { headers: { 'content-type': 'text/event-stream' } }
        );
    },
});

async function reservePort() {
    const reservation = createServer();
    reservation.listen(0, '127.0.0.1');
    await once(reservation, 'listening');
    const address = reservation.address();
    assert.ok(address && typeof address !== 'string');
    const reserved = address.port;
    await new Promise<void>((resolve, reject) =>
        reservation.close((error) => (error ? reject(error) : resolve()))
    );
    return reserved;
}
const port = await reservePort();
const secondPort = await reservePort();
const process = Bun.spawn([probe], { stdin: 'pipe', stdout: 'pipe', stderr: 'inherit' });
process.stdin.write(
    JSON.stringify({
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
                        {
                            deviceId: device,
                            elementId: 'setpoint',
                            area: 'holding',
                            address: 0,
                            type: 'UINT16',
                            writable: true,
                        },
                        {
                            deviceId: device,
                            elementId: 'setpoint',
                            area: 'input',
                            address: 0,
                            type: 'UINT16',
                            writable: false,
                        },
                        {
                            deviceId: device,
                            elementId: 'signed-reading',
                            area: 'input',
                            address: 1,
                            type: 'FLOAT64',
                            writable: false,
                        },
                        ...extraMappings.map((point) => ({ deviceId: device, ...point })),
                        ...commandMappings.map((point) => ({ deviceId: device, ...point })),
                    ],
                },
                {
                    name: '从站 2',
                    address: '127.0.0.1',
                    port: secondPort,
                    unit: 2,
                    points: [
                        {
                            deviceId: device,
                            elementId: 'setpoint',
                            area: 'holding',
                            address: 0,
                            type: 'UINT16',
                            writable: true,
                        },
                    ],
                },
                {
                    name: '从站 3',
                    address: '127.0.0.1',
                    port,
                    unit: otherUnit,
                    points: [
                        {
                            deviceId: unsharedDevice,
                            elementId: 'setpoint',
                            area: 'holding',
                            address: otherAddress,
                            type: 'UINT16',
                            writable: true,
                        },
                    ],
                },
            ],
        },
    }) + '\n'
);
process.stdin.flush();

async function until(check: () => boolean | Promise<boolean>) {
    const deadline = performance.now() + 8000;
    while (!(await check())) {
        if (performance.now() > deadline) throw new Error('operation timed out');
        await Bun.sleep(25);
    }
}
const reader = process.stdout.getReader();
let socket: Socket | undefined;
let observer: Socket | undefined;
let secondSocket: Socket | undefined;
try {
    const started = await Promise.race([
        reader.read(),
        Bun.sleep(10000).then(() => {
            throw new Error('gateway startup timed out');
        }),
    ]);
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
    function exchangeTcp(client: Socket, pdu: number[], unit = 1) {
        return exchangeFrames(client, [{ pdu, unit }]).then(([reply]) => reply);
    }
    function exchangeFrames(
        client: Socket,
        requests: { pdu: number[]; unit: number }[],
        splitSecondFrame = false
    ) {
        const frames = requests.map(({ pdu, unit }) => {
            const tid = ++transaction;
            return Buffer.from([tid >> 8, tid & 255, 0, 0, 0, pdu.length + 1, unit, ...pdu]);
        });
        const outgoing = frames.length === 1 ? frames[0] : Buffer.concat(frames);
        // Send part of the second MBAP header with the first frame. Complete it
        // only after the first response, followed by any other pipelined frames.
        const split = splitSecondFrame ? frames[0].length + 5 : outgoing.length;
        const { promise, resolve, reject } = Promise.withResolvers<number[][]>();
        let pending: Buffer = Buffer.alloc(0);
        const replies: number[][] = [];
        const timeout = setTimeout(() => fail(new Error('missing Modbus response')), 5000);
        function cleanup() {
            clearTimeout(timeout);
            client.off('data', data);
            client.off('error', fail);
            client.off('close', closed);
        }
        function fail(error: unknown) {
            cleanup();
            reject(error);
        }
        function closed() {
            fail(new Error('Modbus connection closed before all responses arrived'));
        }
        function data(chunk: Buffer) {
            try {
                pending = pending.length ? Buffer.concat([pending, chunk]) : chunk;
                while (pending.length >= 6) {
                    const size = pending.readUInt16BE(4);
                    assert.ok(size >= 2 && size <= 254, 'invalid Modbus response length');
                    if (pending.length < 6 + size) return;
                    const request = frames[replies.length];
                    assert.ok(request, 'unexpected extra Modbus response');
                    assert.equal(pending.readUInt16BE(0), request.readUInt16BE(0));
                    assert.equal(pending.readUInt16BE(2), 0);
                    assert.equal(pending[6], request[6]);
                    replies.push(Array.from(pending.subarray(7, 6 + size)));
                    pending = pending.subarray(6 + size);
                    if (splitSecondFrame && replies.length === 1)
                        client.write(outgoing.subarray(split));
                }
                if (replies.length === frames.length) {
                    assert.equal(
                        pending.length,
                        0,
                        'unexpected trailing bytes after Modbus replies'
                    );
                    cleanup();
                    resolve(replies);
                }
            } catch (error) {
                fail(error);
            }
        }
        client.on('data', data);
        client.once('error', fail);
        client.once('close', closed);
        client.write(outgoing.subarray(0, split));
        return promise;
    }
    const read = [3, 0, 0, 0, 1];
    const write = [6, 0, 0, 0, 21];
    const readOther = [3, 0, otherAddress, 0, 1];
    const writeOther = [6, 0, otherAddress, 0, 21];
    const readRegisters = [0x03, 0, 3, 0, 3];
    const readAcrossCommandBoundary = [0x03, 0, 3, 0, 5];
    const writeCommand = [0x10, 0, commandAddress, 0, 2, 4, 0, 42, 0x01, 0x2c];
    async function assertCommandReadsRejected(state: string) {
        for (const { address, elementId } of commandMappings) {
            assert.deepEqual(
                await exchange([0x03, 0, address, 0, 1]),
                [0x83, 0x02],
                `${elementId} must not be readable ${state}`
            );
        }
        assert.deepEqual(
            await exchange(readAcrossCommandBoundary),
            [0x83, 0x02],
            `a read crossing into the command area must fail as a whole ${state}`
        );
    }
    async function waitForRead(expected: number[], connection?: Socket, pdu = read, unit = 1) {
        await until(async () => {
            const reply = await (connection
                ? exchangeTcp(connection, pdu, unit)
                : exchange(pdu, unit));
            return JSON.stringify(reply) === JSON.stringify(expected);
        });
    }
    await waitForRead([0x83, 11]);
    await assertCommandReadsRejected('before the device reports');
    assert.deepEqual(
        await exchange(write),
        [0x86, 11],
        'a logged-in account without a share cannot write'
    );
    assert.equal(requests.length, 0);
    const authorized = realtime as ReadableStreamDefaultController<Uint8Array> | null;
    assert.ok(authorized);
    const serial = deviceRow('12');
    authorized.enqueue(
        streamPayload('realtime', {
            code: 0,
            delta: {
                upsert: [
                    {
                        ...serial,
                        connected: false,
                        runtimeState: 'online',
                        elements: serial.elements.filter(({ id }) => id !== 'trim'),
                    },
                ],
                remove: [],
            },
        })
    );
    await waitForRead([3, 2, 0, 12]);
    assert.deepEqual(
        await exchange([4, 0, 0, 0, 1]),
        [4, 2, 0, 12],
        'online serial telemetry does not require MQTT connectivity'
    );
    assert.deepEqual(
        await exchange([4, 0, 0, 0, 5]),
        [4, 10, 0, 12, 0xc0, 0x28, 0xc0, 0, 0, 0, 0, 0],
        'signed BCD telemetry must follow the adjacent UINT16 as an IEEE-754 double, retaining sign and fraction'
    );
    assert.deepEqual(
        await exchange(readRegisters),
        [0x83, 0x0b],
        'an online device with a missing value cannot return a partial read'
    );
    await assertCommandReadsRejected('when the preceding readable area has a missing sample');
    assert.deepEqual(await exchange(read, 2), [0x83, 10]);
    assert.deepEqual(
        await exchangeTcp(secondSocket, read, 2),
        [3, 2, 0, 12],
        'second port slave responds on its own unit'
    );
    assert.deepEqual(
        await exchangeTcp(secondSocket, read, 1),
        [0x83, 10],
        'second port rejects unconfigured unit'
    );
    assert.deepEqual(await exchange([3, 0, 2, 0, 1]), [0x83, 2]);
    assert.deepEqual(
        await exchange(readOther, otherUnit),
        [0x83, 0x0b],
        'an unshared device cannot be read through a stale mapping'
    );
    assert.deepEqual(
        await exchange(writeOther, otherUnit),
        [0x86, 0x0b],
        'an unshared device cannot be written through a stale mapping'
    );
    // Command admission can change before an online SSE snapshot is updated.
    for (const [status, code, exception] of [
        [403, 11007, 4], // permission denied
        [409, 24003, 0x0b], // unavailable target
        [409, 24004, 4], // idempotency conflict
        [409, 24005, 4], // unsupported capability
    ] as const) {
        commandRejection = { status, code };
        const before = rejectedPosts;
        assert.deepEqual(await exchange(write), [0x86, exception], `HTTP ${status}/${code}`);
        assert.equal(rejectedPosts, before + 1, `must not retry rejected command ${code}`);
    }
    assert.equal(requests.length, 0);
    commandRejection = undefined;
    const setpoint = [{ elementId: 'setpoint', value: '21' }];
    let reconnects = 0;
    let releaseFirstCommand: (() => void) | undefined;
    expectWrite(setpoint, (controller, ids) => {
        if (reconnects++ === 0) {
            sendReceipt(controller, ids, false, 'ACCEPTED');
            releaseFirstCommand = () => controller.close();
        } else {
            sendReceipt(controller, ids);
        }
    });
    let replied = false;
    const first = exchange(write).then((reply) => {
        replied = true;
        return reply;
    });
    await until(() => !!releaseFirstCommand);
    assert.equal(replied, false);
    const closeFirst = releaseFirstCommand!;
    closeFirst();
    assert.deepEqual(await first, write);
    assert.equal(reconnects, 2);
    assert.deepEqual(requests[0], [{ elementId: 'setpoint', value: '21' }]);
    assert.deepEqual(
        await exchange(read),
        [3, 2, 0, 12],
        'write target must not replace telemetry'
    );
    expectWrite(setpoint, (controller, ids) =>
        sendReceipt(controller, ids, true, 'READBACK_MISMATCH')
    );
    assert.deepEqual(await exchange(write), [0x86, 4]);
    expectWrite(setpoint, (controller, ids) => sendReceipt(controller, ids, false, 'ACCEPTED'));
    assert.deepEqual(await exchange(write), [0x86, 11]);
    assert.equal(requests.length, 3);
    const stream = realtime as ReadableStreamDefaultController<Uint8Array> | null;
    assert.ok(stream);
    // Observe the permission update on a separate connection while a write is in flight.
    let releaseLateCommand: (() => void) | undefined;
    expectWrite(setpoint, (controller, ids) => {
        sendReceipt(controller, ids, false, 'ACCEPTED');
        releaseLateCommand = () => sendReceipt(controller, ids);
    });
    const late = exchange(write);
    await until(() => !!releaseLateCommand);
    stream.enqueue(
        streamPayload('realtime', {
            code: 0,
            delta: { upsert: [deviceRow('13', false)], remove: [] },
        })
    );
    await waitForRead([3, 2, 0, 13], observer);
    releaseLateCommand!();
    assert.deepEqual(
        await late,
        [0x86, 4],
        'a success event arriving after revocation must not acknowledge a write'
    );
    assert.deepEqual(await exchange(read), [3, 2, 0, 13]);
    assert.deepEqual(await exchange(write), [0x86, 2]);
    assert.equal(requests.length, 4, 'revoked command permission must not submit a new write');
    stream.close();
    await waitForRead([0x83, 10]);
    await until(() => reads === 2);
    assert.equal(refreshed, true);
    await waitForRead([3, 2, 0, 15]);
    const recovered = realtime as ReadableStreamDefaultController<Uint8Array> | null;
    assert.ok(recovered);
    const other = realtimeRow(unsharedDevice, { setpoint: '17' });
    const otherTelemetry = [3, 2, 0, 17];
    recovered.enqueue(
        streamPayload('realtime', { code: 0, delta: { upsert: [other], remove: [] } })
    );
    await waitForRead(otherTelemetry, undefined, readOther, otherUnit);
    const readCoils = [0x01, 0, 0, 0, 3];
    assert.deepEqual(
        await exchangeFrames(
            socket,
            [
                { pdu: readCoils, unit: 1 },
                { pdu: [0x02, 0, 0, 0, 2], unit: 1 },
                { pdu: readOther, unit: otherUnit },
            ],
            true
        ),
        [[0x01, 1, 0b101], [0x02, 1, 0b10], otherTelemetry],
        'fragmented and pipelined requests must return each frame with its own transaction and unit'
    );

    const forceCoil = [0x05, 0, 1, 0xff, 0];
    expectWrite([{ elementId: 'coil-b', value: '1' }]);
    assert.deepEqual(await exchange(forceCoil), forceCoil);
    expectWrite([
        { elementId: 'coil-a', value: '0' },
        { elementId: 'coil-b', value: '1' },
        { elementId: 'coil-c', value: '0' },
    ]);
    assert.deepEqual(await exchange([0x0f, 0, 0, 0, 3, 1, 0b010]), [0x0f, 0, 0, 0, 3]);
    assert.deepEqual(
        await exchange(readCoils),
        [0x01, 1, 0b101],
        'coil writes must not replace telemetry'
    );

    const registerTelemetry = [0x03, 6, 0x12, 0x34, 0x56, 0x78, 0, 9];
    assert.deepEqual(
        await exchange(readRegisters),
        registerTelemetry,
        'missing samples in the command area must not affect a readable frame'
    );
    await assertCommandReadsRejected('when only the readable area has samples');
    const beforeRejectedWrites = requests.length;
    assert.deepEqual(
        await exchange([0x03, 0, 0, 0, 2]),
        [0x83, 0x02],
        'a read ending at a register mapped only on another unit must fail as a whole'
    );
    assert.deepEqual(
        await exchange([0x10, 0, 0, 0, 2, 4, 0, 19, 0, 21]),
        [0x90, 0x02],
        'a write ending at a register mapped only on another unit must not submit a command'
    );
    assert.deepEqual(
        await exchange([0x06, 0, 3, 0x89, 0xab]),
        [0x86, 0x02],
        'a single-register write cannot replace the first word of a UINT32 point'
    );
    assert.deepEqual(
        await exchange([0x10, 0, 3, 0, 1, 2, 0x89, 0xab]),
        [0x90, 0x02],
        'a multi-register write cannot end midway through a UINT32 point'
    );
    assert.deepEqual(
        await exchange([0x10, 0, 4, 0, 2, 4, 0xcd, 0xef, 0x24, 0x68]),
        [0x90, 0x02],
        'a multi-register write cannot start midway through a UINT32 point'
    );
    assert.equal(
        requests.length,
        beforeRejectedWrites,
        'invalid ranges must not submit any command'
    );
    assert.deepEqual(await exchange(readOther, otherUnit), otherTelemetry);

    recovered.enqueue(
        streamPayload('realtime', {
            code: 0,
            delta: { upsert: [{ ...other, connected: true, runtimeState: 'offline' }], remove: [] },
        })
    );
    await waitForRead([0x83, 0x0b], undefined, readOther, otherUnit);
    assert.deepEqual(
        await exchange(writeOther, otherUnit),
        [0x86, 0x0b],
        'an MQTT-connected but offline device cannot accept writes'
    );
    assert.deepEqual(
        await exchange([0x03, 0, otherAddress, 0, 2], otherUnit),
        [0x83, 0x02],
        'a range ending at an unmapped address is invalid even when the target device is offline'
    );
    assert.equal(
        requests.length,
        beforeRejectedWrites,
        'an offline write must not reach the platform'
    );
    assert.deepEqual(
        await exchange(readRegisters),
        registerTelemetry,
        'an offline device does not prevent reads from another unit'
    );

    let registerSubscriptions = 0;
    let releaseRegisters: (() => void) | undefined;
    expectWrite(
        [
            { elementId: 'wide', value: '2309737967' },
            { elementId: 'trim', value: '9320' },
        ],
        (controller, ids) => {
            if (registerSubscriptions++ === 0) {
                // Neither an unfinished snapshot nor an incomplete set of IDs
                // (even one marked complete) proves that the entire write succeeded.
                sendReceipt(controller, ids, false);
                sendReceipt(controller, ids.slice(0, 1));
                controller.close();
            } else {
                sendReceipt(controller, ids, false, 'ACCEPTED');
                releaseRegisters = () => sendReceipt(controller, ids.slice().reverse());
            }
        },
        2
    );
    let registerReply: number[] | undefined;
    const registerWrite = exchange([0x10, 0, 3, 0, 3, 6, 0x89, 0xab, 0xcd, 0xef, 0x24, 0x68]).then(
        (reply) => (registerReply = reply)
    );
    // Re-subscription establishes that the runtime consumed both insufficient snapshots.
    await until(() => !!releaseRegisters || !!registerReply);
    assert.equal(
        registerReply,
        undefined,
        '0x10 must wait for complete success for every command ID'
    );
    assert.equal(registerSubscriptions, 2);
    const [[busy, offlineRead, offlineWrite], busyAlias] = await Promise.all([
        exchangeFrames(observer, [
            { pdu: write, unit: 1 },
            { pdu: readOther, unit: otherUnit },
            { pdu: writeOther, unit: otherUnit },
        ]),
        exchangeTcp(secondSocket, write, 2),
    ]);
    assert.deepEqual(
        busy,
        [0x86, 0x06],
        'a concurrent write to the same online device gets Server Device Busy'
    );
    assert.deepEqual(
        busyAlias,
        [0x86, 0x06],
        'a different unit for the same device shares the busy response'
    );
    assert.deepEqual(
        offlineRead,
        [0x83, 0x0b],
        'an offline unit returns 0B while another device waits for a write receipt'
    );
    assert.deepEqual(
        offlineWrite,
        [0x86, 0x0b],
        'an offline write gets Gateway Target Failed to Respond, not Server Device Busy'
    );
    assert.equal(
        requests.length,
        beforeRejectedWrites + 1,
        'offline and busy writes and command SSE reconnects must not POST again'
    );
    assert.equal(registerReply, undefined);
    releaseRegisters!();
    assert.deepEqual(await registerWrite, [0x10, 0, 3, 0, 3]);
    assert.deepEqual(
        await exchange(readRegisters),
        registerTelemetry,
        'register writes must not replace telemetry'
    );
    recovered.enqueue(
        streamPayload('realtime', { code: 0, delta: { upsert: [other], remove: [] } })
    );
    await waitForRead(otherTelemetry, undefined, readOther, otherUnit);

    const beforeCommandWrite = requests.length;
    expectWrite(
        [
            { elementId: 'request-number', value: '42' },
            { elementId: 'command-setpoint', value: '300' },
        ],
        sendReceipt,
        1,
        mqttMessageId
    );
    assert.deepEqual(await exchange(writeCommand), [0x10, 0, commandAddress, 0, 2]);
    assert.equal(
        requests.length,
        beforeCommandWrite + 1,
        'one FC16 must submit both arguments in a single MQTT command POST'
    );
    assert.deepEqual(
        await exchange(readRegisters),
        registerTelemetry,
        'a successful command must not change the readable cache'
    );

    const reported = deviceRow('16');
    recovered.enqueue(
        streamPayload('realtime', {
            code: 0,
            delta: {
                upsert: [
                    {
                        ...reported,
                        elements: [
                            ...reported.elements,
                            ...realtimeRow(device, {
                                'request-number': '41',
                                'command-setpoint': '250',
                            }).elements,
                        ],
                    },
                ],
                remove: [],
            },
        })
    );
    await waitForRead([3, 2, 0, 16]);
    await assertCommandReadsRejected('even if SSE reports good values for command points');

    recovered.enqueue(
        streamPayload('realtime', {
            code: 0,
            delta: { upsert: [{ ...reported, runtimeState: 'offline' }], remove: [] },
        })
    );
    await waitForRead([0x83, 0x0b]);
    assert.deepEqual(
        await exchange(writeCommand),
        [0x90, 0x0b],
        'a valid command range cannot be written while the device is offline'
    );
    await assertCommandReadsRejected('while the device is offline');
    assert.equal(
        requests.length,
        beforeCommandWrite + 1,
        'offline commands must not reach the platform'
    );
    recovered.enqueue(
        streamPayload('realtime', { code: 0, delta: { upsert: [reported], remove: [] } })
    );
    await waitForRead([3, 2, 0, 16]);

    // Verify concurrent TCP clients beyond the legacy 8-connection limit (12 concurrent clients).
    const concurrentClients: Socket[] = [];
    try {
        for (let i = 0; i < 12; i++) {
            const client = connect({ host: '127.0.0.1', port });
            await once(client, 'connect');
            concurrentClients.push(client);
        }
        const concurrentReplies = await Promise.all(
            concurrentClients.map((client) => exchangeTcp(client, read, 1))
        );
        for (const reply of concurrentReplies) {
            assert.deepEqual(
                reply,
                [3, 2, 0, 16],
                'all 12 concurrent Modbus TCP clients must succeed'
            );
        }
    } finally {
        for (const client of concurrentClients) {
            client.destroy();
        }
    }

    // Verify a write hitting a 401 token-expired window automatically refreshes and retries once with the same idempotency_key.
    expireNextCommandPost = true;
    expectWrite(setpoint);
    assert.deepEqual(
        await exchange(write),
        write,
        'write must auto-refresh token on 401 and succeed'
    );
    assert.equal(expiredCommandPosts, 1);
    assert.equal(refreshCount, 2);

    recovered.enqueue(
        streamPayload('realtime', {
            code: 0,
            delta: { upsert: [], remove: [device, unsharedDevice] },
        })
    );
    await waitForRead([0x83, 11]);
    assert.deepEqual(
        await exchange(write),
        [0x86, 11],
        'removed device must not accept a new write'
    );
    assert.equal(requests.length, 9);
    sessionRevoked = true;
    recovered.enqueue(streamPayload('error', { code: 11006, message: 'session revoked' }));
    await until(() => refreshDenied);
    assert.deepEqual(await exchange(read), [0x83, 10], 'revoked session cannot read');
    assert.deepEqual(await exchange(write), [0x86, 10], 'revoked session cannot write');
    assert.equal(requests.length, 9);
    console.log(
        'PASS TCP and WinHTTP: coils, discrete inputs, single and multiple writes, write-only MQTT commands, TCP framing, unit isolation, offline and busy responses, command receipts, access control and recovery'
    );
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
