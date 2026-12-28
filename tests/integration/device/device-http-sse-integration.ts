import assert from 'node:assert/strict';
import { insertFrame } from '../../fixtures/database/telemetry_frame.fixture';
import { openTelemetrySource, type TelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
} from '../../fixtures/integration/integration-helpers-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const user = crypto.randomUUID(),
    role = crypto.randomUUID();
const tag = `device_http_${crypto.randomUUID()}`;
const commandRequest = crypto.randomUUID();
const modbusPointId = crypto.randomUUID();
const acquisition = crypto.randomUUID(),
    packet = crypto.randomUUID();
let link = '',
    model = '',
    group = '',
    device = '';
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];
const token = (userId) => signAccessToken(userId);
async function request(
    method: string,
    path: string,
    data?: unknown,
    code = 0,
    actor: string | null = admin
) {
    const headers = new Headers({ Accept: 'application/json', 'Content-Type': 'application/json' });
    if (actor) headers.set('Authorization', `Bearer ${token(actor)}`);
    const response = await fetch(apiBase + path, {
        method,
        headers,
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const result = await response.json();
    assert.equal(result.code, code, `${method} ${path}: ${JSON.stringify(result)}`);
    assert.equal(response.ok, code === 0);
    return result.data;
}
async function subscribe(path: string, actor = admin) {
    const stream = await openSnapshotSubscription(path, token(actor));
    streams.push(stream);
    return stream;
}
async function snapshot(stream: Awaited<ReturnType<typeof subscribe>>, eventName = 'snapshot') {
    let event = await stream.next();
    while (event.event !== eventName && event.event !== 'error') event = await stream.next();
    assert.equal(event.event, eventName);
    assert.equal(JSON.parse(event.data).code, 0);
    return JSON.parse(event.data).data;
}
type Row = {
    id: string;
    name?: string;
    deviceCount?: number;
    reportTime?: string;
    elements?: { id: string; value: string; quality: string }[];
};
type ChannelData = { list: Row[] } | Row[];
type ChannelPayload = {
    code: number;
    data?: ChannelData;
    delta?: { upsert: Row[]; remove: string[] };
};
type View = Map<string, ChannelData>;
function rowsOf(view: View, name: string): Row[] {
    const data = view.get(name);
    assert(data, `${name} has no snapshot`);
    return Array.isArray(data) ? data : data.list;
}
// Client view of one page connection: snapshots replace a channel, entity
// deltas merge rows by id exactly as the web cache does.
function apply(view: View, name: string, payload: ChannelPayload) {
    assert.equal(payload.code, 0, `${name}: ${JSON.stringify(payload)}`);
    if (!payload.delta) {
        assert(payload.data !== undefined, `${name}: ${JSON.stringify(payload)}`);
        view.set(name, payload.data);
        return;
    }
    const rows = new Map(rowsOf(view, name).map((row) => [row.id, row]));
    for (const id of payload.delta.remove) rows.delete(id);
    for (const row of payload.delta.upsert) rows.set(row.id, row);
    view.set(name, { list: [...rows.values()] });
}
async function until(stream: SnapshotSubscription, view: View, reached: () => boolean) {
    while (!reached()) {
        const event = await stream.next();
        apply(view, event.event, JSON.parse(event.data));
    }
}
// Applies trailing notifications of a write (e.g. telemetry initialization)
// until the connection has been idle for two seconds.
async function settle(stream: SnapshotSubscription, view: View) {
    for (;;) {
        let event: Awaited<ReturnType<SnapshotSubscription['next']>>;
        try {
            event = await stream.next(2000);
        } catch (error) {
            if ((error as Error).message === 'SSE event timeout') return;
            throw error;
        }
        apply(view, event.event, JSON.parse(event.data));
    }
}
async function nextPayload(
    stream: SnapshotSubscription,
    eventName: string
): Promise<ChannelPayload> {
    let event = await stream.next();
    while (event.event !== eventName && event.event !== 'error') event = await stream.next();
    assert.equal(event.event, eventName);
    const payload: ChannelPayload = JSON.parse(event.data);
    assert.equal(payload.code, 0, event.data);
    return payload;
}
function change(topic: string, ...ids: string[]) {
    return redis.send('PUBLISH', [sharedChannel(redisUrl, `live:topic:${topic}`), ids.join(',')]);
}

async function checkInheritedSubscriptions(parentId: string, commandId: string) {
    const lease = `iot:debug:lease:device:${device}`;
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
        VALUES(gen_random_uuid(),'user',${user},'device_group',${parentId},'["manage"]'::jsonb,${admin})`;
    const path = `/v1/devices/events?debugDeviceId=${device}&commandIds=${commandId}`;
    const stream = await subscribe(path, user);
    const dedicated = await subscribe(
        `/v1/modbus-server/commands/events?commandIds=${commandId}`,
        user
    );
    const expectAccess = async (code: number) => {
        const remaining = new Set(['packets', 'commands']);
        while (remaining.size) {
            const event = await stream.next(5000);
            assert.notEqual(event.event, 'error', event.data);
            if (!remaining.delete(event.event)) continue;
            const payload = JSON.parse(event.data);
            assert.equal(payload.code, code, `${event.event}: ${event.data}`);
            if (code !== 0) assert(payload.data == null, 'denial leaked the previous snapshot');
            else if (event.event === 'commands')
                assert.equal(payload.data.statuses[0].command_id, commandId);
            else assert.equal(payload.data[0].id, acquisition);
        }
    };
    try {
        await expectAccess(0);
        assert.equal((await snapshot(dedicated, 'commands')).statuses[0].command_id, commandId);
        assert.equal(Number(await redis.send('PEXPIRE', [lease, '60000'])), 1);
        // The remaining direct group share grants read access, not control.
        await request('PUT', `/v1/devices/groups/${group}`, { parent_id: '' });
        await expectAccess(18005);
        const terminal = await dedicated.next();
        assert.equal(terminal.event, 'commands');
        assert.equal(JSON.parse(terminal.data).code, 18005);
        await change('packet-debug', device);
        await change('command', commandId);
        await stream.expectQuiet(300);
        const remaining = Number(await redis.send('PTTL', [lease]));
        assert(remaining > 0 && remaining <= 60000, 'an unauthorized stream renewed debug capture');
        await request('PUT', `/v1/devices/groups/${group}`, { parent_id: parentId });
        await expectAccess(0);
        assert(Number(await redis.send('PTTL', [lease])) > 60000);
        await request('PUT', '/v1/devices/order', { device_ids: [device], group_id: null });
        await expectAccess(18001);
        await request('PUT', '/v1/devices/order', { device_ids: [device], group_id: group });
        await expectAccess(0);
    } finally {
        await dedicated.close();
        await stream.close();
        await db`DELETE FROM sys_resource_grant WHERE resource_type='device_group' AND resource_id=${parentId}`;
    }
}

let source: TelemetrySource | undefined;
try {
    await ensureAuthSession(db, admin);
    await request('GET', '/v1/devices', undefined, 11004, null);
    await request('POST', '/v1/protocols', {
        protocol: 'Modbus',
        name: tag,
        config: {
            storagePolicy: 'report',
            readInterval: 10,
            byteOrder: 'BIG_ENDIAN',
            registers: [
                {
                    id: modbusPointId,
                    name: 'Modbus setpoint',
                    registerType: 'HOLDING_REGISTER',
                    dataType: 'UINT16',
                    address: 0,
                    quantity: 1,
                    writable: true,
                    unit: 'V',
                },
            ],
            parameters: [
                { name: 'address', dataType: 'STRING' },
                { name: 'channel', dataType: 'DOUBLE' },
                { name: 'enabled', dataType: 'BOOL' },
                { name: 'empty', dataType: 'JSON' },
                { name: 'nested', dataType: 'JSON' },
            ],
        },
    });
    model = (await db`SELECT id FROM protocol_config WHERE name=${tag}`)[0].id;
    await request('POST', '/v1/links', {
        execution: 'collector',
        name: tag,
        protocol: 'Modbus',
        endpoint: { transport: 'tcp', mode: 'TCP Server', ip: '0.0.0.0', port: 59961, targets: [] },
        status: 'disabled',
    });
    link = (await db`SELECT id FROM link WHERE name=${tag}`)[0].id;
    await request('POST', '/v1/devices/groups', { name: tag, status: 'enabled', sort_order: 1 });
    group = (await db`SELECT id FROM device_group WHERE name=${tag}`)[0].id;
    const list = await subscribe('/v1/devices/events');
    const view: View = new Map();
    await until(list, view, () =>
        ['devices', 'groups', 'realtime'].every((name) => view.has(name))
    );
    await request('POST', '/v1/devices', {
        name: tag,
        device_code: `MB-${tag}`,
        link_id: link,
        protocol_config_id: model,
        group_id: group,
        status: 'disabled',
        online_timeout: 120,
        remote_control: true,
        modbus_mode: 'TCP',
        slave_id: 1,
        timezone: '+08:00',
        heartbeat: { mode: 'OFF' },
        registration: { mode: 'ASCII', content: tag },
        parameters: {
            address: 'A001',
            channel: 2,
            enabled: true,
            empty: null,
            nested: { empty: null },
        },
        remark: 'retained',
    });
    // A created device is a new visible row: devices and realtime resend their
    // snapshot, and the group tree recounts.
    await until(list, view, () => {
        const created = rowsOf(view, 'devices').find((row) => row.name === tag);
        return (
            created !== undefined &&
            rowsOf(view, 'groups').find((row) => row.id === group)?.deviceCount === 1 &&
            rowsOf(view, 'realtime').some((row) => row.id === created.id)
        );
    });
    device = rowsOf(view, 'devices').find((row) => row.name === tag)!.id;
    await request('POST', `/v1/devices/${device}/commands`, { elements: [] }, 10001);
    const detail = () => request('GET', `/v1/devices/${device}`);
    assert.equal((await detail()).created_by, admin);
    assert.equal((await detail()).online_timeout, 120);
    assert.equal((await detail()).parameterDefinitions.length, 5);
    const modelOptions = await request('GET', '/v1/protocols/options?protocol=Modbus');
    assert.equal(
        modelOptions.list.find((row: { id: string }) => row.id === model).parameters.length,
        5
    );
    assert.deepEqual((await detail()).parameters, {
        address: 'A001',
        channel: 2,
        enabled: true,
        empty: null,
        nested: { empty: null },
    });
    assert(rowsOf(view, 'realtime').some((row) => row.id === device));
    source = await openTelemetrySource(db);
    await source.attach(device);
    // Apply trailing create notifications before isolating a telemetry-only change.
    await settle(list, view);
    await list.expectQuiet();
    assert(list.commentCount > 0, 'idle connection must use comment-only keepalive');
    const reported = Date.now();
    await source.report([{ device, at: reported, values: { [modbusPointId]: 21 } }]);
    const telemetryEvent = await list.next();
    assert.equal(telemetryEvent.event, 'realtime', 'telemetry must not rebuild metadata or groups');
    const telemetry: ChannelPayload = JSON.parse(telemetryEvent.data);
    assert.equal(telemetry.code, 0);
    assert(telemetry.delta, 'telemetry must answer with an entity delta, not a snapshot');
    assert.deepEqual(telemetry.delta.remove, []);
    assert.deepEqual(
        telemetry.delta.upsert.map((row) => row.id),
        [device],
        'the delta must contain only the reporting device'
    );
    assert.equal(
        Date.parse(telemetry.delta.upsert[0].reportTime ?? ''),
        Math.floor(reported / 1000) * 1000
    );
    const reading = telemetry.delta.upsert[0].elements?.[0];
    assert.equal(reading?.id, modbusPointId);
    assert.equal(reading?.value, '21');
    assert.equal(reading?.quality, 'good');
    assert.deepEqual((await detail()).elements, telemetry.delta.upsert[0].elements);
    // Exactly one event: a mistaken metadata or group query would emit here.
    await list.expectQuiet();
    const commentsBeforeDuplicate = list.commentCount;
    await change('device.realtime', device);
    await list.expectQuiet(1000);
    assert.equal(
        list.commentCount,
        commentsBeforeDuplicate,
        'duplicate notification must not trigger a heartbeat'
    );
    // Telemetry of a device outside the user's scope reaches nobody.
    await change('device.realtime', crypto.randomUUID());
    await list.expectQuiet();
    assert(Array.isArray(await request('GET', '/v1/devices/options')));
    await request('PUT', `/v1/devices/${device}`, {
        name: `${tag}_updated`,
        remote_control: false,
    });
    assert.equal((await detail()).name, `${tag}_updated`);
    assert.equal((await detail()).remark, 'retained');
    assert.equal(
        (await detail()).parameters.address,
        'A001',
        'an omitted field must retain device parameters'
    );
    await request('PUT', `/v1/devices/${device}`, {
        parameters: { address: 'A002', nested: { enabled: false }, empty: null },
    });
    assert.deepEqual((await detail()).parameters, {
        address: 'A002',
        nested: { enabled: false },
        empty: null,
    });
    for (const parameters of [null, [], 'string'])
        await request('PUT', `/v1/devices/${device}`, { parameters }, 10001);
    await request('PUT', `/v1/devices/${device}`, { parameters: { ' bad': 1 } }, 18002);
    for (const parameters of [{ address: 123 }, { channel: 'wrong' }, { enabled: 1 }])
        await request('PUT', `/v1/devices/${device}`, { parameters }, 18002);
    await request('PUT', `/v1/devices/${device}`, { parameters: {} });
    assert.deepEqual((await detail()).parameters, {});

    await request('PUT', `/v1/devices/${device}`, {
        device_code: `MB-${tag}`,
        remark: 'unchanged legacy code saves',
    });
    await request('PUT', `/v1/devices/${device}`, { device_code: 'invalid/code' }, 18002);
    assert.equal((await detail()).device_code, `MB-${tag}`);
    await request('PUT', `/v1/devices/${device}`, { online_timeout: 0 }, 10001);
    const history = await request(
        'GET',
        `/v1/devices/${device}/history?startTime=2026-01-01T00%3A00%3A00Z&endTime=2026-01-02T00%3A00%3A00Z`
    );
    assert.deepEqual(
        history,
        { list: [], total: 0, page: 1, pageSize: 0, totalPages: 0 },
        'an empty unpaged range is one empty page'
    );
    console.log('device integration: history range and pagination');
    const historyAt = (minute: number) => new Date(Date.UTC(2026, 1, 1, 0, minute)).toISOString();
    type HistoryPoint = {
        name: string;
        unit: string;
        value_type: 'number' | 'boolean' | 'null' | 'string' | 'json' | 'media';
        quality: string;
        value: unknown;
    };
    const historyPoint = (
        name: string,
        value_type: HistoryPoint['value_type'],
        value: unknown,
        unit = ''
    ): HistoryPoint => ({ name, unit, value_type, quality: 'good', value });
    const insertHistory = (
        reportTime: string,
        points: Record<string, HistoryPoint>,
        options: Parameters<typeof insertFrame>[4] = {}
    ) =>
        insertFrame(
            db,
            device,
            reportTime,
            Object.fromEntries(
                Object.entries(points).map(([id, { name, unit, value_type, value }]) => [
                    id,
                    {
                        name,
                        unit,
                        value: value_type === 'boolean' ? value === 1 : value,
                        type: value_type === 'media' ? 'JPEG' : undefined,
                    },
                ])
            ),
            options
        );
    // Inserted out of order; one sample lies outside the range.
    for (const minute of [2, 0, 1])
        await insertHistory(historyAt(minute), {
            level: historyPoint('Tank level', 'number', minute, 'm'),
            pump: historyPoint('Pump', 'boolean', minute % 2 === 0 ? 1 : 0),
        });
    await insertHistory(historyAt(30), { level: historyPoint('Tank level', 'number', 30, 'm') });
    const historyRange = `startTime=${encodeURIComponent(historyAt(0))}&endTime=${encodeURIComponent(historyAt(10))}`;
    const historyPath = `/v1/devices/${device}/history?${historyRange}`;
    const unpaged = await request('GET', historyPath);
    assert.deepEqual(
        unpaged.list.map((row: { reportTime: string }) => Date.parse(row.reportTime)),
        [0, 1, 2].map((minute) => Date.parse(historyAt(minute))),
        'an unpaged range returns every record in ascending report time'
    );
    assert.deepEqual(
        [unpaged.total, unpaged.page, unpaged.pageSize, unpaged.totalPages],
        [3, 1, 3, 1]
    );
    assert.deepEqual(
        unpaged.list.map((row: { values: { pump: { value: number } } }) => row.values.pump.value),
        [1, 0, 1],
        'booleans keep the 0/1 history normalization'
    );
    const firstPage = await request('GET', `${historyPath}&page=1&pageSize=2`);
    assert.deepEqual(
        firstPage.list.map((row: { reportTime: string }) => Date.parse(row.reportTime)),
        [2, 1].map((minute) => Date.parse(historyAt(minute))),
        'paging keeps the newest-first order'
    );
    assert.deepEqual(
        [firstPage.total, firstPage.page, firstPage.pageSize, firstPage.totalPages],
        [3, 1, 2, 2]
    );
    assert.deepEqual(firstPage.list[0].values, {
        level: { name: 'Tank level', value: 2, value_type: 'number', unit: 'm', quality: 'good' },
        pump: { name: 'Pump', value: 1, value_type: 'boolean', unit: '', quality: 'good' },
    });
    const secondPage = await request('GET', `${historyPath}&page=2&pageSize=2`);
    assert.deepEqual(
        secondPage.list.map((row: { reportTime: string }) => Date.parse(row.reportTime)),
        [Date.parse(historyAt(0))]
    );
    assert.deepEqual(await request('GET', `${historyPath}&page=2147483649&pageSize=100`), {
        list: [],
        total: 3,
        page: 2147483649,
        pageSize: 100,
        totalPages: 1,
    });
    await request('GET', `${historyPath}&page=92233720368547760&pageSize=100`, undefined, 10002);
    type HistoryRow = {
        id: string;
        reportTime: string;
        values: Record<string, HistoryPoint>;
        rawPayloadHex: string[];
        functionCode: string | null;
    };
    const after = ({ reportTime, id }: Pick<HistoryRow, 'reportTime' | 'id'>) =>
        new URLSearchParams({ cursorReportTime: reportTime, cursorId: id }).toString();
    const cursor = after(firstPage.list[1]);
    const continuation = `${historyPath}&page=2&pageSize=2&${cursor}`;
    assert.deepEqual(await request('GET', continuation), secondPage);
    assert.deepEqual(
        await request('GET', `${historyPath}&page=3&pageSize=2&${after(secondPage.list[0])}`),
        { list: [], total: 3, page: 3, pageSize: 2, totalPages: 2 },
        'the last row is a valid cursor even when no records follow'
    );
    await request('GET', continuation, undefined, 11004, null);
    for (const invalid of [
        cursor,
        `page=1&pageSize=2&${cursor}`,
        `page=2&pageSize=2&cursorId=${firstPage.list[1].id}`,
        `page=2&pageSize=2&cursorReportTime=${encodeURIComponent(firstPage.list[1].reportTime)}`,
        `page=2&pageSize=2&${after({ ...firstPage.list[1], id: 'bad' })}`,
        `page=2&pageSize=2&${after({ ...firstPage.list[1], reportTime: 'now' })}`,
        `page=2&pageSize=2&${after({ ...firstPage.list[1], reportTime: '2026-02-01T00:01:00.0000001Z' })}`,
    ]) {
        await request('GET', `${historyPath}&${invalid}`, undefined, 10001);
    }
    // Equal times order by UUID, and an acquisition UUID may recur at a different time.
    const [olderId, newerId] = [crypto.randomUUID(), crypto.randomUUID()].sort();
    await insertHistory(
        historyAt(11),
        { level: historyPoint('level', 'number', 11) },
        { id: olderId }
    );
    await insertHistory(historyAt(11), {}, { id: newerId });
    await insertHistory(
        historyAt(12),
        {
            level: historyPoint('level', 'number', 12),
            photo: historyPoint('Camera', 'media', 'photo.jpg'),
            missing: historyPoint('Missing', 'null', null),
            status: historyPoint('Status', 'json', { alarms: [true, null] }),
        },
        { id: olderId, functionCode: '03', rawPayloads: ['0C'] }
    );
    const tiedPath = `/v1/devices/${device}/history?startTime=${encodeURIComponent(historyAt(11))}&endTime=${encodeURIComponent(historyAt(12))}`;
    const tiedPage = await request('GET', `${tiedPath}&page=1&pageSize=2`);
    assert.equal(tiedPage.total, 3);
    assert.deepEqual(
        tiedPage.list.map((row: HistoryRow) => [
            row.id,
            row.values.level?.value,
            row.rawPayloadHex,
            row.functionCode,
        ]),
        [
            [olderId, 12, ['0C'], '03'],
            [newerId, undefined, [], null],
        ]
    );
    assert.equal(tiedPage.list[0].values.photo.value_type, 'media');
    assert.equal(tiedPage.list[0].values.photo.value, 'photo.jpg');
    assert.equal(tiedPage.list[0].values.missing.value, null);
    assert.deepEqual(tiedPage.list[0].values.status.value, { alarms: [true, null] });
    assert.deepEqual(tiedPage.list[1].values, {});
    const lastPage = await request('GET', `${tiedPath}&page=2&pageSize=2`);
    assert.deepEqual(
        lastPage.list.map((row: HistoryRow) => [row.id, row.values.level.value, row.rawPayloadHex]),
        [[olderId, 11, []]]
    );
    assert.deepEqual(
        await request('GET', `${tiedPath}&page=2&pageSize=2&${after(tiedPage.list[1])}`),
        lastPage,
        'a cursor inside an equal-time group must retain lower UUIDs'
    );
    await request('GET', `${tiedPath}&page=2&pageSize=2&${cursor}`, undefined, 18002);
    await request(
        'GET',
        `${tiedPath}&page=2&pageSize=2&${after({ ...tiedPage.list[0], id: newerId })}`,
        undefined,
        18002
    );
    // One UUID occurs twice in a single millisecond; JS Date would discard the difference.
    const left = '2026-02-01T00:13:00.123001Z';
    const right = '2026-02-01T00:13:00.123002Z';
    const microId = crypto.randomUUID();
    await insertHistory(left, { level: historyPoint('level', 'number', 1) }, { id: microId });
    await insertHistory(right, { level: historyPoint('level', 'number', 2) }, { id: microId });
    const microPath = `/v1/devices/${device}/history?startTime=${encodeURIComponent(left)}&endTime=${encodeURIComponent(historyAt(14))}&pageSize=1`;
    const microFirst = await request('GET', `${microPath}&page=1`);
    assert.equal(microFirst.total, 2);
    assert.equal(microFirst.list[0].reportTime, right);
    assert.equal(microFirst.list[0].values.level.value, 2);
    // An insert ahead of the cursor changes the exact count but must not shift the next row.
    await insertHistory(historyAt(14), {});
    const microNext = `${microPath}&page=2&${after(microFirst.list[0])}`;
    const microSecond = await request('GET', microNext);
    assert.deepEqual(
        [microSecond.total, microSecond.totalPages, microSecond.page, microSecond.pageSize],
        [3, 3, 2, 1]
    );
    assert.deepEqual(
        microSecond.list.map((row: HistoryRow) => [row.id, row.reportTime, row.values.level.value]),
        [[microId, left, 1]]
    );
    await db`DELETE FROM telemetry_frame WHERE device_id=${device} AND id=${microId} AND report_time=${right}`;
    await request('GET', microNext, undefined, 18002);

    // Jump from either end into a group tied at the same microsecond.
    // The partial last page crosses a chunk boundary.
    const oldestTime = '2026-01-03T00:00:00Z';
    const tiedTime = '2026-01-16T00:15:00.000500Z';
    await insertHistory(
        oldestTime,
        {},
        {
            id: '00000000-0000-7000-8000-000000000013',
            rawPayloads: ['02'],
        }
    );
    const jumpLayout = await insertHistory(
        tiedTime,
        {},
        {
            id: '00000000-0000-7000-8000-000000000000',
            rawPayloads: ['01'],
        }
    );
    await db`INSERT INTO telemetry_frame(device_id,report_time,id,layout_id,received_at,readings,raw_packets)
        SELECT ${device}::uuid, ${tiedTime}::timestamptz,
               ('00000000-0000-7000-8000-' || lpad(n::text,12,'0'))::uuid,
               ${jumpLayout}::uuid, ${tiedTime}::timestamptz, '[]',
               CASE WHEN n%2=0 THEN ARRAY[decode('ab00','hex')] ELSE ARRAY[decode('fe','hex'),decode('000a','hex')] END
        FROM generate_series(1,12) AS n`;
    const jumpPath = `/v1/devices/${device}/history?startTime=${oldestTime}&endTime=${tiedTime}&pageSize=3`;
    for (const [page, expected] of [
        [2, [9, 8, 7]],
        [3, [6, 5, 4]],
        [4, [3, 2, 1]],
        [5, [0, 13]],
        [6, []],
    ] as const) {
        const jumped = await request('GET', `${jumpPath}&page=${page}`);
        assert.deepEqual([jumped.total, jumped.totalPages], [14, 5]);
        assert.deepEqual(
            jumped.list.map((row: HistoryRow) => [
                Number(row.id.slice(-12)),
                row.reportTime,
                row.rawPayloadHex,
            ]),
            expected.map((n) =>
                n === 13
                    ? [n, oldestTime, ['02']]
                    : [n, tiedTime, n === 0 ? ['01'] : n % 2 ? ['FE', '000A'] : ['AB00']]
            )
        );
    }
    const jumpAnchor = (await request('GET', `${jumpPath}&page=4`)).list.at(-1);
    assert.deepEqual(
        (await request('GET', `${jumpPath}&page=99&${after(jumpAnchor)}`)).list,
        (await request('GET', `${jumpPath}&page=5`)).list,
        'cursor continuation takes precedence over an out-of-range page number'
    );

    assert.deepEqual((await request('GET', tiedPath)).list, [
        lastPage.list[0],
        tiedPage.list[1],
        tiedPage.list[0],
    ]);
    assert.deepEqual(await request('GET', `${tiedPath}&page=1&pageSize=2`), tiedPage);
    for (const partial of ['page=1', 'pageSize=20', 'page=0&pageSize=20', 'page=1&pageSize=101'])
        await request('GET', `${historyPath}&${partial}`, undefined, 10001);
    await request(
        'GET',
        `/v1/devices/${device}/history?startTime=bad&endTime=${encodeURIComponent(historyAt(10))}`,
        undefined,
        18002
    );
    await request('GET', historyPath, undefined, 11004, null);
    await request(
        'GET',
        `/v1/devices/${crypto.randomUUID()}/history?${historyRange}`,
        undefined,
        18001
    );
    // One record over the limit rejects the unpaged range instead of truncating it; paging the same range still works.
    // Span 21+ days across compressed and uncompressed 7-day chunks to exercise chunk-aware deep jumps too.
    const bulkStart = new Date(Date.UTC(2026, 2, 1));
    const bulkEnd = new Date(bulkStart.getTime() + 22 * 86400000);
    const widePoints = { message: historyPoint('Message', 'string', 'x'.repeat(64 * 1024)) };
    await insertHistory(new Date(bulkStart.getTime() + 1000).toISOString(), widePoints);
    const emptyLayout = await insertHistory(new Date(bulkStart.getTime() + 2000).toISOString(), {});
    await db`INSERT INTO telemetry_frame(device_id,report_time,id,layout_id,received_at,readings)
        SELECT ${device}::uuid, ${bulkStart}::timestamptz + n * interval '36 seconds', gen_random_uuid(),
               ${emptyLayout}::uuid, ${bulkStart}::timestamptz + n * interval '36 seconds', '[]'
        FROM generate_series(3, 50001) AS n`;
    await db`SELECT compress_chunk(format('%I.%I', chunk_schema, chunk_name)::regclass)
        FROM timescaledb_information.chunks
        WHERE hypertable_name = 'telemetry_frame'
          AND NOT is_compressed
          AND range_start >= ${bulkStart}::timestamptz
          AND range_end <= ${new Date(bulkStart.getTime() + 10 * 86400000)}::timestamptz`;
    const bulkRange = `startTime=${encodeURIComponent(bulkStart.toISOString())}&endTime=${encodeURIComponent(bulkEnd.toISOString())}`;
    const reversedRange = `startTime=${encodeURIComponent(bulkEnd.toISOString())}&endTime=${encodeURIComponent(bulkStart.toISOString())}`;
    assert.deepEqual(await request('GET', `/v1/devices/${device}/history?${reversedRange}`), {
        list: [],
        total: 0,
        page: 1,
        pageSize: 0,
        totalPages: 0,
    });
    assert.deepEqual(
        await request('GET', `/v1/devices/${device}/history?${reversedRange}&page=1&pageSize=20`),
        { list: [], total: 0, page: 1, pageSize: 20, totalPages: 0 }
    );
    const overLimit = await fetch(`${apiBase}/v1/devices/${device}/history?${bulkRange}`, {
        headers: { Accept: 'application/json', Authorization: `Bearer ${token(admin)}` },
        signal: AbortSignal.timeout(15000),
    });
    const overLimitBody = await overLimit.json();
    assert.equal(overLimit.status, 400);
    assert.equal(overLimitBody.code, 18002);
    assert.match(overLimitBody.message, /50000/);
    const bulkPage = await request(
        'GET',
        `/v1/devices/${device}/history?${bulkRange}&page=1&pageSize=100`
    );
    assert.deepEqual([bulkPage.total, bulkPage.list.length], [50001, 100]);
    // Place the 14-day recent probe boundary on an exact row timestamp so the first page must stitch 5 probe rows + 95 older rows without duplicates or gaps.
    const probeBoundaryEnd = new Date(
        Date.parse(bulkPage.list[4].reportTime) + 14 * 86400000
    ).toISOString();
    const probeStitchedRange = `startTime=${encodeURIComponent(bulkStart.toISOString())}&endTime=${encodeURIComponent(probeBoundaryEnd)}`;
    assert.deepEqual(
        await request(
            'GET',
            `/v1/devices/${device}/history?${probeStitchedRange}&page=1&pageSize=100`
        ),
        bulkPage,
        '14-day recent probe fallback duplicated or dropped rows at probeStart'
    );
    // Deep jump into the middle (skip >= 20000 across multiple compressed + uncompressed chunks) must match cursor continuation.
    const bulkMidPrev = await request(
        'GET',
        `/v1/devices/${device}/history?${bulkRange}&page=250&pageSize=100`
    );
    const bulkMidJump = await request(
        'GET',
        `/v1/devices/${device}/history?${bulkRange}&page=251&pageSize=100`
    );
    const bulkMidCursor = await request(
        'GET',
        `/v1/devices/${device}/history?${bulkRange}&page=251&pageSize=100&${after(bulkMidPrev.list.at(-1))}`
    );
    assert.equal(bulkMidJump.list.length, 100);
    assert.deepEqual(
        bulkMidJump,
        bulkMidCursor,
        'chunk-aware deep jump diverged from cursor continuation'
    );
    const bulkLast = await request(
        'GET',
        `/v1/devices/${device}/history?${bulkRange}&page=501&pageSize=100`
    );
    assert.deepEqual(
        [
            bulkLast.total,
            bulkLast.totalPages,
            bulkLast.list.map((row: { reportTime: string }) => Date.parse(row.reportTime)),
        ],
        [50001, 501, [bulkStart.getTime() + 1000]]
    );
    const bulkPrevious = await request(
        'GET',
        `/v1/devices/${device}/history?${bulkRange}&page=500&pageSize=100`
    );
    const deepCursor = after(bulkPrevious.list.at(-1));
    assert.deepEqual(
        await request(
            'GET',
            `/v1/devices/${device}/history?${bulkRange}&page=501&pageSize=100&${deepCursor}`
        ),
        bulkLast
    );
    await request(
        'GET',
        `/v1/devices/${device}/history?${reversedRange}&page=2&pageSize=100&${deepCursor}`,
        undefined,
        18002
    );
    assert.deepEqual(bulkLast.list[0].values, widePoints);
    await db`DELETE FROM telemetry_frame WHERE device_id=${device} AND id=${bulkPage.list[0].id} AND report_time=${bulkPage.list[0].reportTime}`;
    const atLimit = await request('GET', `/v1/devices/${device}/history?${bulkRange}`);
    assert.deepEqual(
        [atLimit.total, atLimit.list.length, atLimit.pageSize],
        [50000, 50000, 50000],
        'exactly the limit is returned in full'
    );
    assert.deepEqual(atLimit.list[0], bulkLast.list[0]);
    await db`DELETE FROM telemetry_frame WHERE device_id=${device} AND report_time >= ${bulkStart}`;
    await request('PUT', `/v1/devices/${device}/debug`, { enabled: true });
    assert.equal((await detail()).debug_enabled, true);
    const debug = await subscribe(`/v1/devices/events?debugDeviceId=${device}`);
    assert(
        (await snapshot(debug, 'devices')).list.some((row: { id: string }) => row.id === device)
    );
    assert(Array.isArray(await snapshot(debug, 'groups')));
    assert(
        (await snapshot(debug, 'realtime')).list.some((row: { id: string }) => row.id === device)
    );
    assert.deepEqual(await snapshot(debug, 'packets'), []);
    await redis.send('HSET', [
        `iot:debug:v4:acquisition:${acquisition}`,
        'state',
        'completed',
        'started_at_ms',
        '1000',
    ]);
    await redis.send('HSET', [
        `iot:debug:v4:packet:${packet}`,
        'acquisition_id',
        acquisition,
        'payload_hex',
        '00FF',
        'direction',
        'rx',
        'time_ms',
        '1001',
    ]);
    await redis.send('ZADD', [`iot:debug:v4:acquisition:${acquisition}:packets`, '1001', packet]);
    await redis.send('ZADD', [`iot:debug:v4:device:${device}`, '1000', acquisition]);
    await change('packet-debug', device);
    const packetEvent = await debug.next();
    assert.equal(
        packetEvent.event,
        'packets',
        'packet updates must not rebuild other page channels'
    );
    assert.equal(JSON.parse(packetEvent.data).data[0].packets[0].payload_hex, '00FF');
    await debug.expectQuiet(1000);
    // Packets of another device must not reload this debug view.
    await change('packet-debug', crypto.randomUUID());
    await debug.expectQuiet(1000);
    await request('PUT', `/v1/devices/${device}`, { name: `${tag}_debug_open` });
    const renamed = (await nextPayload(debug, 'devices')).delta;
    assert(renamed, 'a device rename must answer with an entity delta');
    assert.deepEqual(
        renamed.upsert.map((row) => [row.id, row.name]),
        [[device, `${tag}_debug_open`]]
    );
    await debug.close();
    await request('GET', '/v1/devices/events?debugDeviceId=invalid', undefined, 10001);
    console.log('device integration: command batch initial snapshot');
    await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload) VALUES(${commandRequest},${admin},${crypto.randomUUID()},${device},'[]'::jsonb)`;
    const commandRows =
        await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status)
        SELECT gen_random_uuid(),${commandRequest}::uuid,n,${device}::uuid,${tag},'Modbus','ACCEPTED' FROM generate_series(1,256) n RETURNING id`;
    const commandIds = commandRows.map((row: { id: string }) => row.id);
    const awaitingId = commandIds[1];
    await db`UPDATE command_operation SET status='AWAITING_RESULT',queue_key=${tag},queue_kind='list',
        payload='["AA"]'::jsonb,node_id=gen_random_uuid(),max_length=1024,
        claimed_at=now(),dispatched_at=now(),deadline=now()+interval '5 minutes' WHERE id=${awaitingId}`;
    const commandScope = commandIds.join(',');
    const commands = await subscribe(
        `/v1/devices/events?debugDeviceId=${device}&commandIds=${encodeURIComponent(commandScope)}`
    );
    const initialCommandPage = new Map<string, any>();
    while (initialCommandPage.size < 5) {
        const event = await commands.next();
        initialCommandPage.set(event.event, JSON.parse(event.data));
    }
    assert.equal(initialCommandPage.get('commands').code, 0);
    assert.equal(initialCommandPage.get('commands').data.statuses.length, 256);
    assert.equal(initialCommandPage.get('commands').data.complete, false);
    assert.equal(initialCommandPage.get('commands').data.statuses[0].status, 'ACCEPTED');
    assert.equal(initialCommandPage.get('commands').data.statuses[0].actual_values, undefined);
    await commands.expectQuiet();
    // Unrelated optional topics must not exhaust the subscriber's queue.
    await redis.send('EVAL', [
        "for i=1,100 do redis.call('PUBLISH',KEYS[1],ARGV[1]); redis.call('PUBLISH',KEYS[2],ARGV[1]) end;return 1",
        '2',
        sharedChannel(redisUrl, 'live:topic:packet-debug'),
        sharedChannel(redisUrl, 'live:topic:command'),
        crypto.randomUUID(),
    ]);
    await commands.expectQuiet();
    // The gateway's one-time send claim does not change the public command snapshot.
    await db`UPDATE command_operation SET sent_at=now() WHERE id=${awaitingId}`;
    await change('command', awaitingId);
    await commands.expectQuiet();
    // No telemetry event: a command-only change must not query the metrics channel.
    const checkpoint = await db`UPDATE telemetry_state
        SET last_report_at_ms=${reported + 30000} WHERE device_id=${device} RETURNING device_id`;
    assert.equal(checkpoint.length, 1);
    const readings = Array.from({ length: 9 }, (_, index) => ({
        elementId: `reading-${index}`,
        name: `读数 "${index}"`,
        kind: 'DOUBLE',
        value: `${12 + index}.5`,
        unit: 'V',
    }));
    await db`UPDATE command_operation SET status='SUCCEEDED',completed_at=NOW(),
        actual_values=CASE WHEN id=${commandIds[0]} THEN ${JSON.stringify(readings)}::text::jsonb
        ELSE ${JSON.stringify([readings[0]])}::text::jsonb END WHERE request_id=${commandRequest}`;
    // Simulate the external command view notification for this committed batch.
    await change('command', ...commandIds);
    console.log('device integration: command batch completion');
    const completion = await commands.next();
    assert.equal(completion.event, 'commands');
    const completed = JSON.parse(completion.data).data;
    assert.equal(completed.complete, true);
    assert.equal(completed.statuses.length, 256);
    assert.deepEqual(
        completed.statuses[0].actual_values,
        readings
            .slice(0, 8)
            .map(({ elementId, ...reading }) => ({ element_id: elementId, ...reading }))
    );
    assert.equal(completed.statuses[1].actual_values[0].value, '12.5');
    await commands.expectQuiet(1000);
    await commands.close();
    await request('PUT', `/v1/devices/groups/${group}`, { name: `${tag}_updated` });
    assert.equal(
        (await db`SELECT name FROM device_group WHERE id=${group}`)[0].name,
        `${tag}_updated`
    );
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${user},${user},'unused-test-password')`;
    await ensureAuthSession(db, user);
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:device:query","iot:device:command","iot:device:edit","iot:device:delete","iot:device:share","iot:device-group:query","iot:device-group:share"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${crypto.randomUUID()},${user},${role})`;
    await request('GET', `/v1/devices/${device}`, undefined, 18001, user);
    await request('GET', historyPath, undefined, 18001, user);
    await request('GET', continuation, undefined, 18001, user);
    await request('GET', microNext, undefined, 18001, user);
    const modbusApi = '/v1/modbus-server';
    const modbusPoints = `${modbusApi}/devices/${device}/points`;
    const modbusCommand = `${modbusApi}/devices/${device}/commands`;
    const modbusEvents = `${modbusApi}/events?deviceIds=${device}`;
    const modbusCommandEvents = `${modbusApi}/commands/events?commandIds=${commandIds[0]}`;
    const write = {
        idempotency_key: crypto.randomUUID(),
        elements: [{ elementId: modbusPointId, value: '21' }],
    };
    await request('PUT', `/v1/devices/${device}`, { status: 'enabled' });
    await request('GET', `${modbusApi}/devices`, undefined, 11004, null);
    await request('GET', modbusPoints, undefined, 11004, null);
    await request('GET', modbusEvents, undefined, 11004, null);
    await request('POST', modbusCommand, write, 11004, null);
    await request('GET', modbusCommandEvents, undefined, 11004, null);
    assert(
        !(await request('GET', `${modbusApi}/devices`, undefined, 0, user)).some(
            (row: Row) => row.id === device
        )
    );
    await request('GET', modbusPoints, undefined, 18001, user);
    await request('POST', modbusCommand, write, 18001, user);
    await request('GET', `${modbusEvents},${device}`, undefined, 10002, user);
    await request(
        'GET',
        `${modbusCommandEvents},${commandIds[0].toUpperCase()}`,
        undefined,
        10002,
        user
    );
    await request('GET', modbusEvents, undefined, 10005, user);
    await request('GET', modbusCommandEvents, undefined, 10005, user);
    const modbus = await subscribe(modbusEvents, user);
    const modbusView: View = new Map([['realtime', await snapshot(modbus, 'realtime')]]);
    assert.deepEqual(rowsOf(modbusView, 'realtime'), []);
    assert(
        (await request('GET', `/v1/devices/${device}/share-targets`)).some(
            (row: { subject_id: string }) => row.subject_id === user
        )
    );
    await request('PUT', `/v1/devices/${device}/shares`, {
        shares: [{ subject_type: 'user', subject_id: user, access_level: 'view' }],
    });
    assert.equal((await request('GET', `/v1/devices/${device}/shares`)).length, 1);
    assert.equal(
        (await request('GET', historyPath, undefined, 0, user)).total,
        3,
        'a view share grants unpaged history'
    );
    assert.deepEqual(await request('GET', continuation, undefined, 0, user), secondPage);
    assert(
        (await request('GET', `${modbusApi}/devices`, undefined, 0, user)).some(
            (row: Row) => row.id === device
        )
    );
    const shared = await subscribe('/v1/devices/events', user);
    const sharedDevices = await snapshot(shared, 'devices');
    const sharedRealtime = await snapshot(shared, 'realtime');
    assert.deepEqual(
        sharedDevices.list.map((row: Row) => row.id),
        [device]
    );
    assert.deepEqual(
        sharedRealtime.list.map((row: Row) => row.id),
        [device]
    );
    const metadata = sharedDevices.list[0];
    const metrics = sharedRealtime.list[0];
    assert.equal(metrics.name, undefined);
    assert.equal(metrics.access_level, 'view');
    assert.equal(metrics.can_edit, false);
    assert.equal(metrics.can_command, false);
    assert.equal(metrics.elements[0].id, modbusPointId);
    assert.equal(metrics.elements[0].value, '21');
    for (const field of [
        'device_code',
        'elements',
        'reportTime',
        'runtimeState',
        'connected',
        'access_level',
        'can_command',
    ])
        assert.deepEqual(metrics[field], metadata[field], `initial snapshots disagree on ${field}`);
    const accessiblePoints = await request('GET', modbusPoints, undefined, 0, user);
    assert.deepEqual(accessiblePoints, [
        {
            id: modbusPointId,
            name: 'Modbus setpoint',
            unit: 'V',
            dataType: 'UINT16',
            readable: true,
            operations: [],
        },
    ]);
    await until(modbus, modbusView, () =>
        rowsOf(modbusView, 'realtime').some((row) => row.id === device)
    );
    assert.deepEqual(
        rowsOf(modbusView, 'realtime').map((row) => row.id),
        [device]
    );
    await source.report([{ device, values: { [modbusPointId]: 22 } }]);
    await until(modbus, modbusView, () =>
        rowsOf(modbusView, 'realtime').some(
            (row) => row.id === device && row.elements?.[0]?.value === '22'
        )
    );
    const sharedUpdate = await nextPayload(shared, 'realtime');
    assert.deepEqual(
        sharedUpdate.delta?.upsert.map((row) => [row.id, row.elements?.[0]?.value]),
        [[device, '22']]
    );
    const sharedDetail = await request('GET', `/v1/devices/${device}`, undefined, 0, user);
    assert.deepEqual(sharedDetail.elements, sharedUpdate.delta?.upsert[0].elements);
    assert.equal(sharedDetail.can_command, false);
    await request('POST', modbusCommand, write, 18005, user);
    await request('PUT', `/v1/devices/${device}`, { name: 'forbidden' }, 18005, user);
    await request(
        'PUT',
        `/v1/devices/${device}`,
        { parameters: { address: 'forbidden' } },
        18005,
        user
    );
    await request('DELETE', `/v1/devices/${device}`, undefined, 18005, user);
    await request('PUT', `/v1/devices/${device}/shares`, { shares: [] });
    await until(modbus, modbusView, () => rowsOf(modbusView, 'realtime').length === 0);
    await request('GET', modbusPoints, undefined, 18001, user);
    await request('POST', modbusCommand, write, 18001, user);
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM command_request WHERE idempotency_key=${write.idempotency_key}`
        )[0].count,
        0
    );
    await request('GET', historyPath, undefined, 18001, user);
    await request('GET', continuation, undefined, 18001, user);
    assert(
        !(await snapshot(shared, 'devices')).list.some((row: { id: string }) => row.id === device)
    );
    assert.deepEqual(
        (await snapshot(shared, 'realtime')).list,
        [],
        'revocation clears the initial realtime view'
    );
    await request('PUT', `/v1/devices/groups/${group}/shares`, {
        shares: [{ subject_type: 'user', subject_id: user, access_level: 'view' }],
    });
    assert.equal((await request('GET', `/v1/devices/${device}`, undefined, 0, user)).id, device);
    assert.equal(
        (await request('GET', `${historyPath}&page=1&pageSize=1`, undefined, 0, user)).total,
        3,
        'a group view share grants paged history'
    );
    const emptyChild = crypto.randomUUID();
    const ancestor = crypto.randomUUID();
    try {
        await db`INSERT INTO device_group(id,name,parent_id,created_by)
            VALUES(${emptyChild},${`${tag}_empty`},${group},${admin}),
                  (${ancestor},${`${tag}_parent`},NULL,${admin})`;
        await db`UPDATE device_group SET parent_id=${ancestor} WHERE id=${group}`;
        await request('PUT', `/v1/devices/${device}/shares`, {
            shares: [{ subject_type: 'user', subject_id: user, access_level: 'operate' }],
        });
        const operated = await request('GET', `/v1/devices/${device}`, undefined, 0, user);
        assert.equal(operated.access_level, 'operate', 'the stronger direct grant must win');
        assert.equal(operated.can_edit, false);
        assert.equal(operated.can_command, operated.remote_control);
        const groupView = await subscribe('/v1/devices/events', user);
        const groups: Row[] = await snapshot(groupView, 'groups');
        await groupView.close();
        assert.equal(groups.find((row) => row.id === group)?.deviceCount, 1);
        assert.equal(groups.find((row) => row.id === emptyChild)?.deviceCount, 0);
        assert.equal(
            groups.find((row) => row.id === ancestor)?.deviceCount,
            0,
            'an unshared ancestor is visible but counts only direct devices'
        );
        await request('PUT', `/v1/devices/${device}/shares`, { shares: [] });
        const inherited = await request('GET', `/v1/devices/${device}`, undefined, 0, user);
        assert.equal(
            inherited.access_level,
            'view',
            'revocation must retain only inherited access'
        );
        assert.equal(inherited.can_command, false);
        await checkInheritedSubscriptions(ancestor, commandIds[0]);
    } finally {
        await db`UPDATE device_group SET parent_id=NULL WHERE id=${group}`;
        await db`DELETE FROM device_group WHERE id IN (${emptyChild},${ancestor})`;
    }
    await db`DELETE FROM command_operation WHERE request_id=${commandRequest}`;
    await db`DELETE FROM command_request WHERE id=${commandRequest}`;
    // Each channel enforces its own permission without terminating authorized channels.
    await request('PUT', `/v1/roles/${role}`, { permissions: ['iot:device:query'] });
    await request('GET', modbusCommandEvents, undefined, 11007, user);
    console.log('device integration: channel permission isolation');
    const partial = await subscribe(
        `/v1/devices/events?debugDeviceId=${device}&commandIds=${commandIds[0]}`,
        user
    );
    const initialChannels = new Map<string, any>();
    while (initialChannels.size < 5) {
        const event = await partial.next();
        if (event.event !== 'heartbeat') initialChannels.set(event.event, JSON.parse(event.data));
    }
    assert.equal(initialChannels.get('devices').code, 0);
    assert.equal(initialChannels.get('realtime').code, 0);
    assert.notEqual(initialChannels.get('groups').code, 0);
    assert.equal(initialChannels.get('packets').code, 11007);
    assert.equal(initialChannels.get('commands').code, 11007);
    await request('PUT', `/v1/roles/${role}`, { permissions: ['iot:device-group:query'] });
    await request('GET', historyPath, undefined, 11007, user);
    await request('GET', `${modbusApi}/devices`, undefined, 11007, user);
    let revokedModbus = await modbus.next();
    while (JSON.parse(revokedModbus.data).code === 0) revokedModbus = await modbus.next();
    assert.equal(revokedModbus.event, 'realtime');
    assert.equal(JSON.parse(revokedModbus.data).code, 11007);
    await modbus.close();
    console.log('device integration: permission replacement');
    const revokedChannels = new Map<string, any>();
    while (revokedChannels.size < 3) {
        const event = await partial.next();
        if (event.event !== 'heartbeat') revokedChannels.set(event.event, JSON.parse(event.data));
    }
    assert.notEqual(revokedChannels.get('devices').code, 0);
    assert.notEqual(revokedChannels.get('realtime').code, 0);
    assert.equal(revokedChannels.get('groups').code, 0);
    await redis.send('EVAL', [
        "for i=1,100 do redis.call('PUBLISH',KEYS[1],ARGV[1]); redis.call('PUBLISH',KEYS[2],ARGV[1]) end;return 1",
        '2',
        sharedChannel(redisUrl, 'live:topic:device.realtime'),
        sharedChannel(redisUrl, 'live:topic:device.state'),
        device,
    ]);
    await partial.expectQuiet(300);
    await request('PUT', `/v1/roles/${role}`, {
        permissions: ['iot:device:query', 'iot:device-group:query'],
    });
    assert.equal((await snapshot(partial, 'devices')).list[0].id, device);
    assert.equal((await snapshot(partial, 'realtime')).list[0].id, device);
    await source.report([{ device, values: { [modbusPointId]: 23 } }]);
    const restored = await nextPayload(partial, 'realtime');
    assert.equal(restored.delta?.upsert[0]?.elements?.[0]?.value, '23');
    for (const stream of streams) await stream.close();
    await request('PUT', `/v1/devices/groups/${group}/shares`, { shares: [] });

    const bulkTag = `${tag}_bulk_`;
    try {
        const rows =
            await db`INSERT INTO device(id,name,link_id,protocol_config_id,created_by,status,protocol_params)
            SELECT gen_random_uuid(), ${bulkTag} || n, ${link}::uuid, ${model}::uuid,
                   ${admin}::uuid, 'disabled', jsonb_build_object('device_code', ${bulkTag} || n, 'slave_id', 1,
                       'registration', jsonb_build_object('mode','ASCII','content',${bulkTag} || n))
            FROM generate_series(1,400) AS n RETURNING id`;
        const ids = new Set(rows.map((row: { id: string }) => row.id));
        await request('PUT', '/v1/devices/order', { device_ids: [rows[0].id, rows[0].id] }, 18002);
        const device_ids = [rows[1].id, rows[0].id];
        await request('PUT', '/v1/devices/order', { device_ids, group_id: group });
        const currentOrder = () =>
            db`SELECT id,group_id,protocol_params->>'sort_order' AS rank,updated_at::text AS stamp
               FROM device WHERE id IN (${rows[0].id},${rows[1].id}) ORDER BY rank`;
        const grouped = await currentOrder();
        assert.deepEqual(
            grouped.map((row) => [row.id, row.group_id]),
            device_ids.map((id) => [id, group])
        );
        await request('PUT', '/v1/devices/order', { device_ids });
        await request(
            'PUT',
            '/v1/devices/order',
            { device_ids: [...device_ids].reverse(), group_id: crypto.randomUUID() },
            18003
        );
        assert.deepEqual(await currentOrder(), grouped, 'unchanged or invalid order wrote devices');
        await request('PUT', '/v1/devices/order', { device_ids, group_id: null });
        assert((await currentOrder()).every((row) => row.group_id === null));
        assert.equal((await request('GET', `/v1/devices/${rows[1].id}`)).sort_order, 0);
        assert.equal((await request('GET', `/v1/devices/${rows[0].id}`)).sort_order, 1);
        const stream = await subscribe('/v1/devices/events');
        for (const eventName of ['devices', 'realtime']) {
            const data = await snapshot(stream, eventName);
            const order = data.list.map((row: Row) => row.id).filter((id: string) => ids.has(id));
            assert.equal(order.length, 400);
            if (eventName === 'realtime') assert.deepEqual(order, [...ids].sort());
            else
                assert.deepEqual(
                    order.filter((id: string) => device_ids.includes(id)),
                    device_ids
                );
            assert(Buffer.byteLength(JSON.stringify(data)) > 64 * 1024);
        }
        await stream.close();
    } finally {
        await db`DELETE FROM device WHERE link_id=${link} AND name LIKE ${bulkTag + '%'}`;
    }
    await db`DELETE FROM telemetry_frame WHERE device_id=${device}`;
    await request('DELETE', `/v1/devices/${device}`);
    await request('DELETE', `/v1/devices/groups/${group}`);
    await request('GET', `/v1/devices/${device}`, undefined, 18001);
    console.log(
        'PASS device HTTP CRUD, legacy-code save, validation, history, debug SSE, sharing/revocation and 400-device SSE snapshots'
    );
} finally {
    await db`DELETE FROM command_operation WHERE request_id=${commandRequest}`;
    await db`DELETE FROM command_request WHERE id=${commandRequest}`;
    await redis.send('DEL', [
        `iot:debug:v4:device:${device}`,
        `iot:debug:v4:acquisition:${acquisition}`,
        `iot:debug:v4:acquisition:${acquisition}:packets`,
        `iot:debug:v4:packet:${packet}`,
    ]);
    for (const stream of streams) await stream.close();
    await source?.close();
    if (device) {
        await db`DELETE FROM telemetry_frame WHERE device_id=${device}`;
        await db`DELETE FROM sys_resource_grant WHERE resource_type='device' AND resource_id=${device}`;
        await db`DELETE FROM device WHERE id=${device}`;
    }
    if (group) {
        await db`DELETE FROM sys_resource_grant WHERE resource_type='device_group' AND resource_id=${group}`;
        await db`DELETE FROM device_group WHERE id=${group}`;
    }
    if (link) await db`DELETE FROM link WHERE id=${link}`;
    if (model) await db`DELETE FROM protocol_config WHERE id=${model}`;
    await db`DELETE FROM sys_user_role WHERE user_id=${user}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM sys_user WHERE id=${user}`;
    await db.close();
    redis.close();
}
