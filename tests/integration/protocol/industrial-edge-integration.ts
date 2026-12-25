import assert from 'node:assert/strict';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';

const db = new Bun.SQL(databaseUrl),
    redis = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001',
    admin = ADMIN_USER_ID;
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
const token = await issueAccessToken(db, admin);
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
async function request(path: string, body: unknown, method = 'POST') {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
    });
    const text = await response.text();
    assert.equal(response.status, 200, `${path}: ${text}`);
    return JSON.parse(text);
}
async function databaseClockMilliseconds() {
    const [row] =
        await db`SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint::text AS value`;
    return BigInt(row.value);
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
async function enqueueDatabaseCommand(deviceId: string, protocol: string, nodeId: string) {
    const commandId = crypto.randomUUID(),
        requestId = crypto.randomUUID();
    const deadlineMs = Date.now() + 45000;
    const deadline = new Date(deadlineMs).toISOString().replace(/Z$/, '987+00:00');
    await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload)
        VALUES(${requestId},${admin},${crypto.randomUUID()},${deviceId},'[]'::jsonb)`;
    const request = Buffer.concat([
        field(1, bytes(commandId)),
        field(2, bytes(deviceId)),
        field(4, 5000),
    ]);
    const wire = field(50, request);
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            queue_key,queue_kind,payload,node_id,max_length,claimed_at,dispatched_at,deadline)
        VALUES(${commandId},${requestId},0,${deviceId},'000000123456',${protocol},'AWAITING_RESULT',
            ${`iot:v2:edge:commands:${nodeId}`},'list',jsonb_build_array(${wire.toString('hex')}::text),
            ${nodeId},1024,now(),now(),${deadline}::timestamptz)`;
    const pushBinary = `local wire=ARGV[1]:gsub('..',function(pair) return string.char(tonumber(pair,16)) end); return redis.call('RPUSH',KEYS[1],wire)`;
    await redis.send('EVAL', [
        pushBinary,
        '1',
        `iot:v2:edge:commands:${nodeId}`,
        wire.toString('hex'),
    ]);
    return { commandId, deadlineMs, wire };
}
const node = crypto.randomUUID(),
    identity = imei();
let socket: WebSocket | undefined;
const subscriptions: SnapshotSubscription[] = [];
try {
    await until(
        async () => (await fetch(apiBase + '/internal/health/ready')).status === 200,
        'fixture workers are not ready'
    );
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    const helloDatabaseClockBefore = await databaseClockMilliseconds();
    let helloDatabaseTimeMs: bigint | undefined;
    let sequence = 1n,
        epoch = 0n;
    const received = new Map<number, Buffer[]>();
    const envelope = (tag: number, payload: Buffer, messageId = crypto.randomUUID()) =>
        Buffer.concat([
            field(1, 6),
            field(2, bytes(messageId)),
            field(3, bytes(node)),
            field(4, bytes(platform)),
            field(5, epoch),
            field(6, Date.now()),
            field(8, sequence++),
            field(tag, payload),
        ]);
    let nextHeartbeatNonce = BigInt(Date.now()) + 17n;
    const sendHeartbeat = () => socket!.send(envelope(24, field(26, nextHeartbeatNonce++)));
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
                        field(3, '0.3.70'),
                        field(23, 1),
                        field(36, 1),
                    ])
                )
            );
        socket!.onerror = () => reject(Error('WebSocket error'));
        socket!.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                const helloAck = decode(message.get(21) as Buffer);
                helloDatabaseTimeMs = helloAck.get(7) as bigint | undefined;
                epoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) socket!.send(envelope(81, message.get(80) as Buffer));
            for (const tag of [30, 31, 32, 50, 41, 25])
                if (message.has(tag)) {
                    const queue = received.get(tag) ?? [];
                    queue.push(message.get(tag) as Buffer);
                    received.set(tag, queue);
                }
        };
    });
    assert(
        helloDatabaseTimeMs !== undefined,
        'capable HelloAck omitted its PostgreSQL time sample'
    );
    const helloDatabaseClockAfter = await databaseClockMilliseconds();
    assert(
        helloDatabaseTimeMs >= helloDatabaseClockBefore &&
            helloDatabaseTimeMs <= helloDatabaseClockAfter,
        'HelloAck database_time_ms was not sampled from the configured PostgreSQL clock'
    );
    const heartbeatNonce = nextHeartbeatNonce;
    const heartbeatDatabaseClockBefore = await databaseClockMilliseconds();
    sendHeartbeat();
    await until(
        async () =>
            (received.get(25) ?? []).some((payload) => decode(payload).get(6) === heartbeatNonce),
        'HeartbeatAck did not echo its request nonce'
    );
    const correlatedHeartbeatAck = decode(
        (received.get(25) ?? []).find((payload) => decode(payload).get(6) === heartbeatNonce)!
    );
    assert.equal(
        typeof correlatedHeartbeatAck.get(7),
        'bigint',
        'correlated HeartbeatAck omitted its PostgreSQL sample'
    );
    const heartbeatDatabaseTimeMs = correlatedHeartbeatAck.get(7) as bigint;
    const heartbeatDatabaseClockAfter = await databaseClockMilliseconds();
    assert(
        heartbeatDatabaseTimeMs >= heartbeatDatabaseClockBefore &&
            heartbeatDatabaseTimeMs <= heartbeatDatabaseClockAfter,
        'HeartbeatAck database_time_ms was not sampled from the configured PostgreSQL clock'
    );
    socket.send(envelope(26, field(7, Buffer.from([1, 2, 3, 4, 5, 6]))));
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->'protocols' ? 'FINS' AND capability->>'commandStartBefore'='true'`
            ).length > 0,
        'capabilities not persisted'
    );
    let mcFixture: { device: string; link: string } | undefined;
    for (const [protocol, number] of [
        ['MC', 4],
        ['FINS', 5],
        ['DLT645', 6],
    ] as const) {
        received.clear();
        const link = crypto.randomUUID(),
            device = crypto.randomUUID(),
            point = crypto.randomUUID(),
            name = crypto.randomUUID();
        const config = {
            storagePolicy: 'report',
            readInterval: 1,
            connection:
                protocol === 'MC'
                    ? { frame: '4E', network: 2 }
                    : protocol === 'FINS'
                      ? { sourceNode: 10, destinationNode: 20 }
                      : {
                            version: '2007',
                            wakeupBytes: 2,
                            writePassword: '00123456',
                            operatorCode: '00000001',
                        },
            points: [
                {
                    id: point,
                    name: 'edge point',
                    unit: 'kWh',
                    writable: true,
                    dataType: protocol === 'DLT645' ? 'BCD' : 'UINT16',
                    ...(protocol === 'DLT645'
                        ? { identifier: '00000000', length: 4, digits: 2 }
                        : {
                              area: 'D',
                              address: 100,
                              bit: 0,
                              byteOrder: protocol === 'MC' ? 'LITTLE_ENDIAN' : 'BIG_ENDIAN',
                          }),
                },
            ],
        };
        await request('/v1/protocols', { name, protocol, config });
        const [model] = await db`SELECT id FROM protocol_config WHERE name=${name}`;
        const endpoint = {
            transport: 'tcp',
            interface: 'lo',
            mode: 'TCP Client',
            ip: '127.0.0.1',
            port: 5001 + (number - 4),
        };
        await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,edge_node_id,created_by) VALUES(${link},${name},${protocol},${endpoint}::jsonb,'enabled','edge',${node},${admin})`;
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by) VALUES(${device},${name},${link},${model.id},${{ device_code: '000000123456', remote_control: true }}::jsonb,${admin})`;
        // SQL fixtures bypass device APIs; a protocol save is the real latest-projection trigger
        // for the device whose realtime SSE is asserted below.
        if (protocol === 'MC') await request(`/v1/protocols/${model.id}`, { config }, 'PUT');
        await request(`/v1/devices/${device}/debug`, { enabled: true }, 'PUT');
        const [{ desired }] =
            await db`SELECT status->'config'->>'desiredVersion' AS desired FROM edge_node WHERE id=${node}`;
        let deviceConfig: Map<number, bigint | Buffer> | undefined,
            pointConfig: Map<number, bigint | Buffer> | undefined;
        let deviceRevision: bigint | undefined,
            pointRevision: bigint | undefined,
            commit: Map<number, bigint | Buffer> | undefined;
        await until(async () => {
            for (const payload of received.get(31) ?? []) {
                const item = decode(payload);
                if (item.has(11)) {
                    const value = decode(item.get(11) as Buffer);
                    if ((value.get(1) as Buffer)?.equals(bytes(device))) {
                        deviceConfig = value;
                        deviceRevision = item.get(1) as bigint;
                    }
                }
                if (item.has(17)) {
                    const value = decode(item.get(17) as Buffer);
                    if ((value.get(1) as Buffer)?.equals(bytes(device))) {
                        pointConfig = value;
                        pointRevision = item.get(1) as bigint;
                    }
                }
            }
            if (
                !deviceConfig ||
                !pointConfig ||
                deviceRevision !== BigInt(desired) ||
                deviceRevision !== pointRevision
            )
                return false;
            commit = (received.get(32) ?? [])
                .map(decode)
                .find((value) => value.get(1) === deviceRevision);
            return !!commit;
        }, `${protocol} configuration commit not delivered`);
        assert.equal(Number(deviceConfig!.get(5)), number);
        assert.equal((pointConfig!.get(2) as Buffer).toString(), point);
        const connection = decode(deviceConfig!.get(27) as Buffer);
        if (protocol === 'MC') {
            assert.equal(connection.get(1), 1n);
            assert.equal(connection.get(2), 2n);
        }
        if (protocol === 'FINS') {
            assert.equal(connection.get(8), 10n);
            assert.equal(connection.get(11), 20n);
        }
        if (protocol === 'DLT645') {
            assert.equal(connection.get(13), 2007n);
            assert.equal((connection.get(15) as Buffer).toString('hex'), '00123456');
        }
        socket.send(
            envelope(
                33,
                Buffer.concat([
                    field(1, commit!.get(1) as bigint),
                    field(2, commit!.get(2) as Buffer),
                ])
            )
        );
        const report = crypto.randomUUID();
        const scalar =
            protocol === 'DLT645'
                ? Buffer.concat([field(1, 7), field(8, '12345678901234.56')])
                : Buffer.concat([field(1, 3), field(4, 42)]);
        const record = Buffer.concat([
            field(1, bytes(report)),
            field(2, bytes(device)),
            field(3, bytes(link)),
            field(4, number),
            field(5, 'POLL'),
            field(7, 'UP'),
            field(8, Date.now()),
            field(
                9,
                Buffer.concat([
                    field(1, point),
                    field(2, 'edge point'),
                    field(3, 'kWh'),
                    field(4, scalar),
                ])
            ),
            field(14, Buffer.from([1, 2])),
            field(15, bytes(report)),
            field(17, 1),
            field(18, bytes(crypto.randomUUID())),
        ]);
        socket.send(envelope(40, field(1, record)));
        await until(
            async () =>
                (await db`SELECT 1 FROM telemetry_frame WHERE device_id=${device}`).length > 0,
            `${protocol} edge telemetry not persisted`
        );
        const persisted = (await historyFrames(db, device)).find((frame) => frame.id === report);
        assert.equal(persisted?.values[point], protocol === 'DLT645' ? 12345678901234.56 : 42);
        const latestValue = async () => {
            const { data } = await request(`/v1/devices/${device}`, undefined, 'GET');
            return data.elements.find((item: { id: string }) => item.id === point)?.value;
        };
        const readbackStored = async (value: number, id?: string) =>
            (await historyFrames(db, device)).some(
                (frame) => frame.values[point] === value && (!id || frame.id === id)
            );
        const accepted = await request(`/v1/devices/${device}/commands`, {
            idempotency_key: crypto.randomUUID(),
            elements: [{ elementId: point, value: protocol === 'DLT645' ? '13.25' : '13' }],
        });
        await until(
            async () => (received.get(50)?.length ?? 0) > 0,
            `${protocol} edge command not delivered`
        );
        const command = decode(received.get(50)![0]);
        assert((command.get(2) as Buffer).equals(bytes(device)));
        assert.equal((decode(command.get(3) as Buffer).get(1) as Buffer).toString(), point);
        assert.equal(command.get(4), 5000n, 'command timeout_ms changed');
        assert.equal(typeof command.get(8), 'bigint', 'negotiated command omitted start_before_ms');
        const operationId = accepted.data.command_ids[0];
        const [persistedDeadline] =
            await db`SELECT floor(extract(epoch FROM deadline)*1000)::bigint::text AS deadline_ms
            FROM command_operation WHERE id=${operationId}`;
        assert.equal(
            command.get(8),
            BigInt(persistedDeadline.deadline_ms),
            'wire deadline must equal the persisted operation deadline'
        );
        if (protocol === 'MC') {
            const stream = await openSnapshotSubscription(
                `/v1/devices/events?commandIds=${operationId}`,
                token
            );
            subscriptions.push(stream);
            const nextRealtime = async (value: string) => {
                for (;;) {
                    const event = await stream.next();
                    assert.notEqual(event.event, 'error', event.data);
                    if (event.event !== 'realtime') continue;
                    const payload = JSON.parse(event.data);
                    const rows = payload.data?.list ?? payload.delta?.upsert ?? [];
                    const row = rows.find((item: { id: string }) => item.id === device);
                    if (
                        row?.elements?.some(
                            (item: { id: string; value: string }) =>
                                item.id === point && item.value === value
                        )
                    )
                        return;
                }
            };
            await nextRealtime('42');
            const commandResult = (
                state: number,
                ackMissing: boolean,
                message: string,
                actual?: number,
                completedAt = Date.now(),
                id = operationId
            ) =>
                Buffer.concat([
                    field(1, bytes(id)),
                    field(2, state),
                    field(3, message),
                    ...(actual === undefined
                        ? []
                        : [
                              field(
                                  4,
                                  Buffer.concat([
                                      field(1, point),
                                      field(2, 'edge point'),
                                      field(3, 'kWh'),
                                      field(4, Buffer.concat([field(1, 3), field(4, actual)])),
                                  ])
                              ),
                          ]),
                    field(5, ackMissing ? 1 : 0),
                    field(6, completedAt),
                    field(7, bytes(device)),
                ]);
            socket.send(envelope(52, commandResult(5, true, 'write response was lost')));
            await until(
                async () =>
                    (await db`SELECT status FROM command_operation WHERE id=${operationId}`)[0]
                        ?.status === 'UNKNOWN',
                'lost write ACK was persisted as definite rejection instead of UNKNOWN'
            );
            socket.send(envelope(52, commandResult(3, false, 'readback verified', 13)));
            await until(
                async () =>
                    (await db`SELECT status FROM command_operation WHERE id=${operationId}`)[0]
                        ?.status === 'SUCCEEDED',
                'late verified success failed to resolve UNKNOWN'
            );
            await nextRealtime('13');
            await until(
                () => readbackStored(13),
                'successful actual readback was not persisted as telemetry'
            );
            socket.send(envelope(52, commandResult(5, true, 'late ambiguous disconnect')));
            await Bun.sleep(100);
            assert.equal(
                (await db`SELECT status FROM command_operation WHERE id=${operationId}`)[0]?.status,
                'SUCCEEDED',
                'late ambiguous result overwrote verified success'
            );
            assert.equal(
                await latestValue(),
                '13',
                'a result without an actual reading erased the last readback'
            );
            for (const [state, expectedStatus, actual] of [
                [4, 'READBACK_MISMATCH', 7],
                [8, 'FAILED', 9],
            ] as const) {
                const response = await request(`/v1/devices/${device}/commands`, {
                    idempotency_key: crypto.randomUUID(),
                    elements: [{ elementId: point, value: '13' }],
                });
                const id = response.data.command_ids[0];
                await until(
                    async () =>
                        (received.get(50) ?? []).some((payload) =>
                            (decode(payload).get(1) as Buffer)?.equals(bytes(id))
                        ),
                    `${expectedStatus} command was not delivered`
                );
                socket.send(
                    envelope(
                        52,
                        commandResult(state, false, 'device outcome', actual, Date.now(), id)
                    )
                );
                await nextRealtime(String(actual));
                await until(
                    async () =>
                        (await db`SELECT status FROM command_operation WHERE id=${id}`)[0]
                            ?.status === expectedStatus,
                    `${expectedStatus} was not persisted`
                );
                await until(
                    () => readbackStored(actual),
                    `${expectedStatus} actual readback did not reach history`
                );
            }
            // A replay carries its original observation time, not its later arrival time.
            const oldResult = commandResult(
                3,
                false,
                'late readback',
                5,
                Number(helloDatabaseTimeMs)
            );
            const oldId = crypto.randomUUID();
            socket.send(envelope(52, oldResult, oldId));
            await until(
                () => readbackStored(5, oldId),
                'late actual readback was not retained in history'
            );
            assert.equal(await latestValue(), '9', 'late readback overwrote a newer actual value');
            socket.send(envelope(52, oldResult, oldId));
            await Bun.sleep(100);
            assert.equal(
                (
                    await db`SELECT count(*)::int AS count FROM telemetry_frame WHERE device_id=${device} AND id=${oldId}`
                )[0].count,
                1,
                'replayed command envelope duplicated readback history'
            );
            const unrelated = crypto.randomUUID(),
                filteredId = crypto.randomUUID();
            socket.send(
                envelope(
                    52,
                    Buffer.concat([
                        commandResult(3, false, 'verified command with an unrelated value', 11),
                        field(
                            4,
                            Buffer.concat([
                                field(1, unrelated),
                                field(4, Buffer.concat([field(1, 3), field(4, 999)])),
                            ])
                        ),
                    ]),
                    filteredId
                )
            );
            await nextRealtime('11');
            await until(
                () => readbackStored(11, filteredId),
                'filtered readback did not reach history'
            );
            assert.equal(
                (await historyFrames(db, device)).some((frame) => unrelated in frame.values),
                false,
                'unrelated actual point polluted command readback history'
            );
            const latest = await request(`/v1/devices/${device}`, undefined, 'GET');
            assert.equal(
                latest.data.elements.some((item: { id: string }) => item.id === unrelated),
                false,
                'unrelated actual point polluted latest'
            );
            await stream.close();
            console.log(
                'PASS COMMAND_RESULT actual readings reach history and realtime SSE for success, mismatch and failure; absent/late/replayed results preserve latest'
            );
            // SQL + RPUSH bypass the in-process signal. Follow the test frame with a real
            // submission so only the command queue wakes, exactly as for a connected gateway.
            const deliverNext = async () => {
                const response = await request(`/v1/devices/${device}/commands`, {
                    idempotency_key: crypto.randomUUID(),
                    elements: [{ elementId: point, value: '13' }],
                });
                const next = bytes(response.data.command_ids[0]);
                await until(
                    async () =>
                        (received.get(50) ?? []).some((payload) =>
                            (decode(payload).get(1) as Buffer).equals(next)
                        ),
                    'the submission did not activate its connected gateway'
                );
            };
            received.clear();
            const persisted = await enqueueDatabaseCommand(device, protocol, node);
            await deliverNext();
            const head = received.get(50)?.[0];
            assert(head);
            const exact = decode(head);
            assert(
                (exact.get(1) as Buffer).equals(bytes(persisted.commandId)),
                'queue head was bypassed'
            );
            assert.equal(
                exact.get(8),
                BigInt(persisted.deadlineMs),
                'sub-millisecond database deadline was not rounded down to its stored millisecond'
            );
            assert.equal(exact.get(4), 5000n, 'database-backed command timeout_ms changed');
            const [claim] = await db`SELECT sent_at IS NOT NULL AS sent,
                floor(extract(epoch FROM deadline)*1000)::bigint::text AS deadline_ms
                FROM command_operation WHERE id=${persisted.commandId}`;
            assert.equal(claim.sent, true, 'gateway did not persist its one-time send claim');
            assert.equal(
                exact.get(8),
                BigInt(claim.deadline_ms),
                'gateway recomputed its deadline instead of using the stored value'
            );
            const commandQueue = `iot:v2:edge:commands:${node}`;
            const observedCount = received.get(50)?.length ?? 0;
            const pushBinary = `local wire=ARGV[1]:gsub('..',function(pair) return string.char(tonumber(pair,16)) end); return redis.call('RPUSH',KEYS[1],wire)`;
            await redis.send('EVAL', [
                pushBinary,
                '1',
                commandQueue,
                persisted.wire.toString('hex'),
            ]);
            await deliverNext();
            await until(
                async () => Number(await redis.send('LLEN', [commandQueue])) === 0,
                'duplicate command was not consumed'
            );
            await Bun.sleep(100);
            assert.equal(
                received.get(50)?.length ?? 0,
                observedCount + 1,
                'claimed command was resent'
            );
            assert.equal(
                (received.get(50) ?? []).filter((payload) =>
                    (decode(payload).get(1) as Buffer).equals(bytes(persisted.commandId))
                ).length,
                1,
                'a duplicate frame repeated the physical command'
            );
            mcFixture = { device, link };
        }
        if (protocol !== 'MC') {
            await db`UPDATE device SET deleted_at=NOW() WHERE id=${device}`;
            await db`UPDATE link SET deleted_at=NOW(),status='disabled' WHERE id=${link}`;
        }
        console.log(
            `PASS ${protocol} edge capability, configuration, precise telemetry and command dispatch`
        );
    }
    assert(mcFixture, 'MC fixture was not retained for the command probe test');
    const closed = new Promise<void>((resolve) =>
        socket!.addEventListener('close', () => resolve(), { once: true })
    );
    socket.close();
    await closed;
    await until(
        async () => Number(await redis.send('EXISTS', [`iot:edge:session:${node}`])) === 0,
        'closed edge session retained its lease'
    );
    const expired = await enqueueDatabaseCommand(mcFixture.device, 'MC', node);
    await db`UPDATE command_operation SET deadline=clock_timestamp()-interval '1 second'
             WHERE id=${expired.commandId}`;
    const recovery = await enqueueDatabaseCommand(mcFixture.device, 'MC', node);
    let recoverySequence = 1n,
        recoveryEpoch = 0n,
        probe: Buffer | undefined;
    const attempted: Buffer[] = [];
    const recoveryEnvelope = (tag: number, payload: Buffer) =>
        Buffer.concat([
            field(1, 6),
            field(2, bytes(crypto.randomUUID())),
            field(3, bytes(node)),
            field(4, bytes(platform)),
            field(5, recoveryEpoch),
            field(6, Date.now()),
            field(8, recoverySequence++),
            field(tag, payload),
        ]);
    socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    const unresponsiveClosed = new Promise<void>((resolve) =>
        socket!.addEventListener('close', () => resolve(), { once: true })
    );
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('unresponsive Hello timeout')), 10000);
        socket!.onopen = () =>
            socket!.send(
                recoveryEnvelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'fixture'),
                        field(3, '0.3.79'),
                        field(23, 1),
                        field(36, 1),
                    ])
                )
            );
        socket!.onerror = () => reject(Error('unresponsive WebSocket error'));
        socket!.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                recoveryEpoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) probe = message.get(80) as Buffer;
            if (message.has(50)) attempted.push(message.get(50) as Buffer);
        };
    });
    await until(
        async () => probe !== undefined,
        'pending command did not trigger a connection probe'
    );
    assert.equal(
        Number(await redis.send('LLEN', [`iot:v2:edge:commands:${node}`])),
        1,
        'the gateway probed before discarding the expired queue head'
    );
    assert.equal(
        (
            await db`SELECT sent_at IS NULL AS unsent FROM command_operation WHERE id=${expired.commandId}`
        )[0].unsent,
        true,
        'an expired frame took a send claim'
    );
    const nonce = decode(probe!).get(1) as bigint;
    socket.send(recoveryEnvelope(81, field(1, nonce + 1n)));
    await Bun.sleep(250);
    assert.equal(attempted.length, 0, 'an unrelated Pong released the physical command');
    let [unsent] =
        await db`SELECT sent_at IS NULL AS unsent FROM command_operation WHERE id=${recovery.commandId}`;
    assert.equal(unsent.unsent, true, 'the gateway claimed an unconfirmed connection');
    assert.equal(
        Number(await redis.send('LLEN', [`iot:v2:edge:commands:${node}`])),
        1,
        'probe removed the pending command'
    );
    await Promise.race([
        unresponsiveClosed,
        Bun.sleep(12000).then(() => {
            throw Error('unresponsive command probe did not close the connection');
        }),
    ]);
    assert.equal(attempted.length, 0, 'an unresponsive connection received the physical command');
    [unsent] =
        await db`SELECT sent_at IS NULL AS unsent FROM command_operation WHERE id=${recovery.commandId}`;
    assert.equal(unsent.unsent, true, 'probe timeout marked the command as sent');
    await until(
        async () => Number(await redis.send('EXISTS', [`iot:edge:session:${node}`])) === 0,
        'unresponsive session retained its lease'
    );
    await redis.send('LPUSH', [`iot:v2:edge:commands:${node}`, 'invalid-envelope']);
    let recoveryProbe: Buffer | undefined;

    recoverySequence = 1n;
    recoveryEpoch = 0n;
    socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('recovery Hello timeout')), 10000);
        socket!.onopen = () =>
            socket!.send(
                recoveryEnvelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'fixture'),
                        field(3, '0.3.79'),
                        field(23, 1),
                        field(36, 1),
                    ])
                )
            );
        socket!.onerror = () => reject(Error('recovery WebSocket error'));
        socket!.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                recoveryEpoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) recoveryProbe = message.get(80) as Buffer;
            if (message.has(50)) attempted.push(message.get(50) as Buffer);
        };
    });
    await until(
        async () => recoveryProbe !== undefined,
        'a discarded invalid entry blocked the queued command after reconnect'
    );
    await db.begin(async (tx) => {
        await tx`SELECT id FROM edge_node WHERE id=${node} FOR UPDATE`;
        assert(socket && recoveryProbe);
        socket.send(recoveryEnvelope(24, field(26, 71)));
        await until(
            async () =>
                (
                    await tx`SELECT 1 FROM pg_locks WHERE NOT granted
                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`
                ).length > 0,
            'heartbeat did not reach the locked node'
        );
        socket.send(recoveryEnvelope(81, recoveryProbe));
        await until(
            async () => attempted.length === 1,
            'matching Pong waited behind the blocked heartbeat projection'
        );
    });
    assert(
        (decode(attempted[0]).get(1) as Buffer).equals(bytes(recovery.commandId)),
        'reconnect changed the command identity'
    );
    const sentClosed = new Promise<void>((resolve) =>
        socket!.addEventListener('close', () => resolve(), { once: true })
    );
    socket.close();
    await sentClosed;
    await until(
        async () => Number(await redis.send('EXISTS', [`iot:edge:session:${node}`])) === 0,
        'sent session retained its lease'
    );

    recoverySequence = 1n;
    recoveryEpoch = 0n;
    socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('result replay Hello timeout')), 10000);
        socket!.onopen = () =>
            socket!.send(
                recoveryEnvelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'fixture'),
                        field(3, '0.3.79'),
                        field(23, 1),
                        field(36, 1),
                    ])
                )
            );
        socket!.onerror = () => reject(Error('result replay WebSocket error'));
        socket!.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                recoveryEpoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) socket!.send(recoveryEnvelope(81, message.get(80) as Buffer));
            if (message.has(50)) attempted.push(message.get(50) as Buffer);
        };
    });
    const replayedResult = Buffer.concat([
        field(1, bytes(recovery.commandId)),
        field(2, 3),
        field(3, 'readback verified'),
        field(6, Date.now()),
        field(7, bytes(mcFixture.device)),
    ]);
    socket.send(recoveryEnvelope(52, replayedResult));
    await until(
        async () =>
            (await db`SELECT status FROM command_operation WHERE id=${recovery.commandId}`)[0]
                ?.status === 'SUCCEEDED',
        'replayed command result was not persisted after reconnect'
    );
    socket.send(recoveryEnvelope(52, replayedResult));
    await Bun.sleep(250);
    assert.equal(attempted.length, 1, 'a claimed physical command was resent after reconnect');
    assert.equal(
        (await db`SELECT status FROM command_operation WHERE id=${recovery.commandId}`)[0]?.status,
        'SUCCEEDED'
    );
    console.log(
        'PASS command waits for the matching Pong, survives an unresponsive connection and accepts a replayed result without resending the physical command'
    );

    await db`UPDATE device SET deleted_at=NOW() WHERE id=${mcFixture.device}`;
    await db`UPDATE link SET deleted_at=NOW(),status='disabled' WHERE id=${mcFixture.link}`;
    console.log('PASS persisted command deadline milliseconds and one-time send claim');
    socket.send(recoveryEnvelope(26, Buffer.alloc(0)));
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->'protocols'='[]'::jsonb`
            ).length > 0,
        'legacy capability did not clear new protocols'
    );
} finally {
    for (const stream of subscriptions) await stream.close();
    socket?.close();
    redis.close();
    await db.close();
}
