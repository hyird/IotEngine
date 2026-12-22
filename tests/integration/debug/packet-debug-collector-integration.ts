import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl),
    redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const uuid = () => crypto.randomUUID();
const token = await issueAccessToken(db, admin, { username: 'debug-test' });
async function toggle(scope: string, id: string, enabled: boolean) {
    const plural = scope === 'device' ? 'devices' : scope === 'link' ? 'links' : scope;
    const response = await fetch(`${apiBase}/v1/${plural}/${id}/debug`, {
        method: 'PUT',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled }),
    });
    const body = await response.text();
    assert.equal(response.status, 200, body);
}
async function snapshot(path: string, eventName?: string) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 15000);
    try {
        const response = await fetch(apiBase + path, {
            headers: { Authorization: `Bearer ${token}`, Accept: 'text/event-stream' },
            signal: controller.signal,
        });
        assert.equal(response.status, 200);
        assert(response.headers.get('content-type')?.includes('text/event-stream'));
        const reader = response.body!.getReader(),
            decoder = new TextDecoder();
        let pending = '';
        for (;;) {
            const part = await reader.read();
            assert(!part.done);
            pending += decoder.decode(part.value, { stream: true });
            let end = pending.indexOf('\n\n');
            while (end >= 0) {
                const lines = pending.slice(0, end).split('\n');
                const data = lines.find((line) => line.startsWith('data:'));
                const event = lines
                    .find((line) => line.startsWith('event:'))
                    ?.slice(6)
                    .trim();
                pending = pending.slice(end + 2);
                if (data && (eventName === undefined || event === eventName))
                    return JSON.parse(data.slice(5)).data;
                end = pending.indexOf('\n\n');
            }
        }
    } finally {
        clearTimeout(timeout);
        controller.abort();
    }
}
let connections = 0,
    requests = 0;
let responseMode: 'normal' | 'exception' | 'silent' = 'normal';
const server = Bun.listen<{ buffer: Buffer }>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(socket) {
            ++connections;
            socket.data = { buffer: Buffer.alloc(0) };
        },
        data(socket, input) {
            socket.data.buffer = Buffer.concat([socket.data.buffer, Buffer.from(input)]);
            while (socket.data.buffer.length >= 12) {
                const request = socket.data.buffer.subarray(0, 12);
                socket.data.buffer = socket.data.buffer.subarray(12);
                assert.equal(request[7], 3);
                ++requests;
                if (responseMode === 'silent') continue;
                if (responseMode === 'exception') {
                    socket.write(
                        Buffer.from([request[0], request[1], 0, 0, 0, 3, request[6], 0x83, 2])
                    );
                    continue;
                }
                const reply = Buffer.from([
                    request[0],
                    request[1],
                    0,
                    0,
                    0,
                    5,
                    request[6],
                    3,
                    2,
                    0,
                    request[6] * 10,
                ]);
                socket.write(reply);
            }
        },
        error(_socket, error) {
            throw error;
        },
        close() {},
    },
});
const link = uuid(),
    target = uuid(),
    model = uuid(),
    device1 = uuid(),
    device2 = uuid(),
    point = uuid(),
    secondPoint = uuid();
const length = (scope: string, id: string) =>
    redis.send('ZCARD', [`iot:debug:v4:${scope}:${id}`]).then(Number);
try {
    const config = {
        storagePolicy: 'report',
        readInterval: 1,
        byteOrder: 'BIG_ENDIAN',
        registers: [
            {
                id: point,
                name: 'value',
                registerType: 'HOLDING_REGISTER',
                dataType: 'UINT16',
                address: 0,
                quantity: 1,
            },
            {
                id: secondPoint,
                name: 'second',
                registerType: 'HOLDING_REGISTER',
                dataType: 'UINT16',
                address: 200,
                quantity: 1,
            },
        ],
    };
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${model},'Modbus',${config}::jsonb,${admin})`;
    const endpoint = {
        transport: 'tcp',
        mode: 'TCP Client',
        ip: '',
        port: 0,
        targets: [
            { id: target, name: 'local', ip: '127.0.0.1', port: server.port, status: 'enabled' },
        ],
    };
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by) VALUES(${link},${link},'Modbus',${endpoint}::jsonb,'enabled','collector',${admin})`;
    for (const [device, slave] of [
        [device1, 1],
        [device2, 2],
    ] as const) {
        const params = {
            device_code: String(slave),
            target_id: target,
            modbus_mode: 'TCP',
            slave_id: slave,
        };
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by) VALUES(${device},${device},${link},${model},${params}::jsonb,${admin})`;
    }
    await toggle('device', device1, true);
    await until(
        async () => (await length('device', device1)) >= 2,
        'device debug did not capture direct TX/RX'
    );
    assert.equal(await length('device', device2), 0, 'device debug leaked sibling traffic');
    const rounds = (scope: string, id: string) =>
        redis.send('ZRANGE', [`iot:debug:v4:${scope}:${id}`, '0', '-1']) as Promise<string[]>;
    const roundsSince = (scope: string, id: string, since: number) =>
        redis.send('ZCOUNT', [`iot:debug:v4:${scope}:${id}`, `(${since}`, '+inf']).then(Number);
    const readRows = async (scope = 'device', id: string = device1) => {
        const ids = (
            await Promise.all(
                (
                    await rounds(scope, id)
                ).map((round) =>
                    redis.send('ZRANGE', [`iot:debug:v4:acquisition:${round}:packets`, '0', '-1'])
                )
            )
        ).flat() as string[];
        return await Promise.all(
            ids.map(
                async (packetId) =>
                    [
                        packetId,
                        await redis.send('HGETALL', ['iot:debug:v4:packet:' + packetId]),
                    ] as const
            )
        );
    };
    const rows = await readRows();
    assert(rows.some(([, fields]) => fields.direction === 'RX'));
    assert(rows.some(([, fields]) => fields.direction === 'TX'));
    for (const [, fields] of rows) assert.equal(fields.payload_hex.slice(12, 14), '01');
    const events = async (scope = 'device', id: string = device1) =>
        (await readRows(scope, id)).map(([, fields]) => fields);
    await until(
        async () => (await events()).some((row) => row.response_status === 'success'),
        'matched response did not finalize TX'
    );
    await until(
        async () =>
            (await events()).filter((row) => row.direction === 'RX' && row.parsed_json).length >= 2,
        'response parsing missing'
    );
    const parsed = (await events()).find((row) => row.direction === 'RX' && row.parsed_json)!;
    const parsedEvents = await events();
    assert.equal(
        new Set(parsedEvents.map((row) => row.event_id)).size,
        parsedEvents.length,
        'duplicate status events'
    );
    await until(
        async () =>
            (await db`SELECT id FROM device_data_acquisition WHERE id=${parsed.acquisition_id}`)
                .length === 1,
        'history missing'
    );
    const history =
        await db`SELECT raw_payload_hex FROM device_data_acquisition WHERE id=${parsed.acquisition_id}`;
    const historyPoints =
        await db`SELECT point_id FROM device_data WHERE acquisition_id=${parsed.acquisition_id}`;
    assert.equal(history[0].raw_payload_hex.length, 2);
    assert.equal(historyPoints.length, 2);
    const responses = parsedEvents.filter(
        (row) => row.direction === 'RX' && row.acquisition_id === parsed.acquisition_id
    );
    assert.equal(responses.length, 2);
    for (const response of responses) {
        assert.equal(
            response.address,
            `127.0.0.1:${server.port}`,
            'parsed receive packet lost its actual peer'
        );
        assert.equal(
            Object.keys(JSON.parse(response.parsed_json).values).length,
            1,
            'round result overwrote response parsing'
        );
        assert.equal(response.storage_status, undefined);
        assert.equal(response.history_id, undefined);
    }
    const pointKey = `iot:debug:v4:packet:${responses[0].event_id}`;
    await redis.send('HSET', [pointKey, 'parsed_value:extra"point', '18446744073709551615']);
    const packets = await snapshot(`/v1/devices/events?debugDeviceId=${device1}`, 'packets');
    const round = packets.find((entry: { id: string }) => entry.id === parsed.acquisition_id);
    assert(round);
    assert.equal(round.state, 'success');
    const merged = round.packets.find(
        (packet: { id: string }) => packet.id === responses[0].event_id
    );
    assert.match(merged.parsed_json, /18446744073709551615/);
    assert.deepEqual(JSON.parse(merged.parsed_json), {
        ...JSON.parse(responses[0].parsed_json),
        values: {
            ...JSON.parse(responses[0].parsed_json).values,
            'extra"point': Number(18446744073709551615n),
        },
    });
    for (const packet of round.packets) assert.equal(packet.address, `127.0.0.1:${server.port}`);
    assert.equal(
        round.packets.filter((packet: { direction: string }) => packet.direction === 'RX').length,
        2
    );
    const range = new URLSearchParams({
        page: '1',
        pageSize: '20',
        startTime: new Date(Date.now() - 3600000).toISOString(),
        endTime: new Date(Date.now() + 60000).toISOString(),
    });
    const historyResponse = await fetch(`${apiBase}/v1/devices/${device1}/history?${range}`, {
        headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
        signal: AbortSignal.timeout(15000),
    });
    const historyBody = await historyResponse.json();
    assert.equal(historyResponse.status, 200, JSON.stringify(historyBody));
    assert.equal(historyBody.code, 0, JSON.stringify(historyBody));
    const historyPage = historyBody.data;
    assert(
        historyPage.list.length &&
            historyPage.list.every((record: { rawPayloadHex: unknown }) =>
                Array.isArray(record.rawPayloadHex)
            ),
        'history API omitted raw payload arrays'
    );
    responseMode = 'exception';
    await until(
        async () =>
            (await events()).some(
                (row) =>
                    row.response_status === 'failed' && row.reason === 'modbus_exception_response'
            ),
        'exception response was not failure'
    );
    responseMode = 'normal';
    const opened = connections;
    await toggle('link', link, true);
    // Link and device switches are independent (88858f3): link debug indexes every device's rounds under the link only.
    const linkDevices = async () =>
        new Set(
            await Promise.all(
                (await rounds('link', link)).map((round) =>
                    redis.send('HGET', [`iot:debug:v4:acquisition:${round}`, 'device_id'])
                )
            )
        );
    await until(async () => {
        const devices = await linkDevices();
        return devices.has(device1) && devices.has(device2);
    }, 'link debug did not cover sibling');
    assert.equal(await length('device', device2), 0, 'link debug created sibling device rounds');
    await toggle('device', device1, false);
    const settle = requests + 8;
    await until(
        async () => requests >= settle,
        'collection stopped after device debug was disabled'
    );
    const deviceClosed = Date.now();
    await until(
        async () => (await roundsSince('link', link, deviceClosed)) >= 4,
        'closing device suppressed active link debug'
    );
    assert.equal(
        await roundsSince('device', device1, deviceClosed),
        0,
        'closed device debug kept recording device rounds'
    );
    assert.equal(connections, opened, 'debug toggle reopened TCP connection');
    responseMode = 'silent';
    await until(
        async () =>
            (await events('link', link)).some(
                (row) => row.response_status === 'failed' && /timeout/.test(row.reason)
            ),
        'response timeout did not become failure'
    );
    responseMode = 'normal';
    await toggle('link', link, false);
    const requestBarrier = requests + 8;
    await until(
        async () => requests >= requestBarrier,
        'collection stopped after debug was disabled'
    );
    const stopped = Date.now(),
        secondBarrier = requests + 4;
    await until(async () => requests >= secondBarrier, 'normal sampling stopped');
    assert.equal(
        await roundsSince('link', link, stopped),
        0,
        'packets continued after both switches closed'
    );
    assert(
        (await db`SELECT 1 FROM device_data_acquisition WHERE device_id=${device1} LIMIT 1`).length,
        'debug switch broke history persistence'
    );
    const denied = await fetch(`${apiBase}/v1/devices/events?debugDeviceId=${device1}`, {
        headers: { Accept: 'text/event-stream' },
    });
    assert.equal(denied.status, 401);
    console.log(
        'PASS direct Modbus: TX/RX, sibling isolation, independent link/device switches, manual close, connection continuity and unchanged history'
    );
} finally {
    server.stop(true);
    await db`UPDATE device SET deleted_at=NOW() WHERE id IN (${device1},${device2})`;
    await db`UPDATE link SET status='disabled',deleted_at=NOW() WHERE id=${link}`;
    await db.close();
    redis.close();
}
