import assert from 'node:assert/strict';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const uuid = () => crypto.randomUUID(),
    admin = ADMIN_USER_ID;
const link = uuid(),
    target = uuid(),
    model = uuid(),
    device = uuid(),
    pressure = uuid(),
    mode = uuid(),
    derived = uuid(),
    average = uuid(),
    extended = uuid();
const slLink = uuid(),
    slModel = uuid(),
    slDevice = uuid(),
    slFunc = uuid(),
    slFirst = uuid(),
    slSecond = uuid(),
    slDerived = uuid();
const rounded = uuid(),
    truncated = uuid(),
    float32 = uuid(),
    signed64 = uuid(),
    unsigned64 = uuid(),
    overflow = uuid(),
    chained = uuid();
const token = await issueAccessToken(db, admin, { username: 'derived-test' });
async function http(method: string, path: string, body?: unknown) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(reply.code, 0, JSON.stringify(reply));
    return reply.data;
}
let unitMode = 0,
    silent = false;
const server = Bun.listen<{ buffer: Buffer }>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(socket) {
            socket.data = { buffer: Buffer.alloc(0) };
        },
        data(socket, input) {
            socket.data.buffer = Buffer.concat([socket.data.buffer, Buffer.from(input)]);
            while (socket.data.buffer.length >= 12) {
                const request = socket.data.buffer.subarray(0, 12);
                socket.data.buffer = socket.data.buffer.subarray(12);
                if (silent) continue;
                const address = request.readUInt16BE(8),
                    count = request.readUInt16BE(10),
                    reply = Buffer.alloc(9 + 2 * count);
                request.copy(reply, 0, 0, 4);
                reply.writeUInt16BE(3 + 2 * count, 4);
                reply[6] = request[6];
                reply[7] = 3;
                reply[8] = 2 * count;
                for (let i = 0; i < count; i++)
                    reply.writeUInt16BE(address + i === 0 ? 2500 : unitMode, 9 + 2 * i);
                socket.write(reply);
            }
        },
        error() {},
        close() {},
    },
});
type LivePoint = {
    id: string;
    group?: string;
    dataType?: string;
    visible: boolean;
    value: string;
    quality: string;
    unit: string;
};
async function livePoints(id: string): Promise<LivePoint[]> {
    return (await http('GET', `/v1/devices/${id}`)).elements;
}
type StoredPoint = { id: string; text: string; value: unknown; unit: string; quality: string };
// 历史中每个点位的最近一次取值；text 由 PostgreSQL 直接输出，不经 JavaScript 舍入。
async function latest(): Promise<Record<string, StoredPoint>> {
    const rows = await db`SELECT DISTINCT ON (point->>'id') point->>'id' AS id,
            point->>'unit' AS unit,(frame.readings -> (position-1)::int)::text AS text,
            COALESCE(frame.quality ->> (position-1)::text,'good') AS quality
        FROM telemetry_frame frame JOIN telemetry_layout layout ON layout.id=frame.layout_id
        CROSS JOIN LATERAL jsonb_array_elements(layout.points) WITH ORDINALITY AS p(point,position)
        WHERE frame.device_id=${device}
        ORDER BY point->>'id',frame.report_time DESC,frame.received_at DESC,frame.id DESC`;
    return Object.fromEntries(
        rows.map((row: Omit<StoredPoint, 'value'>) => [
            row.id,
            { ...row, value: JSON.parse(row.text) },
        ])
    );
}
try {
    const registers = [
        { id: pressure, name: 'pressure', unit: 'kPa', address: 0 },
        { id: mode, name: 'unit mode', unit: '', address: 1 },
    ].map((p) => ({ ...p, registerType: 'HOLDING_REGISTER', dataType: 'UINT16', quantity: 1 }));
    const definition = {
        id: derived,
        name: 'normalized pressure',
        group: '计算指标',
        kind: 'expression',
        valueType: 'number',
        expression: 'if(mode == 1, p / 1000, p)',
        inputs: [
            { alias: 'p', pointId: pressure },
            { alias: 'mode', pointId: mode },
        ],
        unit: 'kPa',
        unitMode: 'conditional',
        unitRules: [{ condition: 'mode == 1', unit: 'MPa' }],
        maxAgeSeconds: 3,
        visible: true,
    };
    // Collector 链路由平台计算，扩展函数库不受边缘固件级别限制：scale(2500, 0, 3000, 0, 100) + bitand(2500, 15) = 87.333…
    const extendedPoint = {
        ...definition,
        id: extended,
        name: 'scaled percent',
        expression: 'round(scale(p, 0, 3000, 0, 100) + bitand(p, 15), 2)',
        inputs: [{ alias: 'p', pointId: pressure }],
        unit: '%',
        unitMode: 'fixed',
        unitRules: [],
        maxAgeSeconds: 10,
    };
    const typed = (id: string, dataType: string, expression: string, rounding?: string) => ({
        ...extendedPoint,
        id,
        name: id,
        dataType,
        expression,
        ...(rounding ? { rounding } : {}),
    });
    const typedPoints = [
        typed(rounded, 'INT16', '-1.5'),
        typed(truncated, 'INT16', '-1.9', 'truncate'),
        typed(float32, 'FLOAT32', '0.1'),
        typed(signed64, 'INT64', '-9223372036854775808'),
        typed(unsigned64, 'UINT64', '18446744073709549568'),
        typed(overflow, 'UINT8', '256'),
        { ...typed(chained, 'FLOAT64', 'x * 10'), inputs: [{ alias: 'x', pointId: rounded }] },
    ];
    const config = {
        storagePolicy: 'report',
        readInterval: 1,
        byteOrder: 'BIG_ENDIAN',
        registers,
        derivedPoints: [
            definition,
            {
                ...definition,
                id: average,
                name: 'average',
                kind: 'average',
                sourceAlias: 'p',
                windowSeconds: 2,
                unitMode: 'fixed',
                unitRules: [],
                unit: 'kPa',
                inputs: [{ alias: 'p', pointId: pressure }],
                maxAgeSeconds: 10,
            },
            extendedPoint,
            ...typedPoints,
        ],
        pointVisibility: { [pressure]: false },
    };
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${model},'Modbus',${config}::jsonb,${admin})`;
    const endpoint = {
        transport: 'tcp',
        mode: 'TCP Client',
        ip: '',
        port: 0,
        targets: [
            {
                id: target,
                name: 'derived fixture',
                ip: '127.0.0.1',
                port: server.port,
                status: 'enabled',
            },
        ],
    };
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by) VALUES(${link},${link},'Modbus',${endpoint}::jsonb,'enabled','collector',${admin})`;
    const params = { device_code: '1', target_id: target, modbus_mode: 'TCP', slave_id: 1 };
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by) VALUES(${device},${device},${link},${model},${params}::jsonb,${admin})`;
    await http('PUT', `/v1/devices/${device}/debug`, { enabled: true });
    await until(async () => {
        const points = await latest();
        return (
            points[derived]?.value === 2500 &&
            points[derived]?.unit === 'kPa' &&
            points[average]?.value === 2500 &&
            points[extended]?.value === 87.33
        );
    }, 'service did not calculate initial derived values');
    await until(async () => {
        const points = await latest();
        return (
            points[rounded]?.value === -2 &&
            points[truncated]?.value === -1 &&
            points[float32]?.value === Math.fround(0.1) &&
            points[chained]?.value === -20 &&
            points[overflow]?.quality === 'overflow' &&
            points[overflow]?.value === null
        );
    }, 'typed outputs were not used by storage/downstream calculations');
    const exact = await latest();
    assert.equal(exact[signed64].text, '-9223372036854775808');
    assert.equal(exact[unsigned64].text, '18446744073709549568');
    const typedLive = await livePoints(device);
    assert.equal(
        typedLive.find((point) => point.id === signed64)?.value,
        '-9223372036854775808',
        'the live view must not round 64-bit outputs'
    );
    assert.equal(typedLive.find((point) => point.id === overflow)?.quality, 'overflow');
    await http('PUT', `/v1/protocols/${model}`, { config });
    const configured = await livePoints(device);
    assert.equal(configured.find((point) => point.id === rounded)?.dataType, 'INT16');
    assert.equal(configured.find((point) => point.id === pressure)?.visible, false);
    unitMode = 1;
    await until(async () => {
        const points = await latest();
        return points[derived]?.value === 2.5 && points[derived]?.unit === 'MPa';
    }, 'value/unit snapshot did not change together');
    const histories = await db`SELECT DISTINCT point->>'unit' AS unit
        FROM telemetry_frame frame JOIN telemetry_layout layout ON layout.id=frame.layout_id
        CROSS JOIN LATERAL jsonb_array_elements(layout.points) AS p(point)
        WHERE frame.device_id=${device} AND point->>'id'=${derived}`;
    assert(
        histories.some((row) => row.unit === 'kPa') && histories.some((row) => row.unit === 'MPa'),
        'history lost per-sample units'
    );
    await until(async () => {
        const current = (await livePoints(device)).find((point) => point.id === derived);
        return Number(current?.value) === 2.5 && current?.unit === 'MPa';
    }, 'live value and unit did not follow the committed sample');
    silent = true;
    await until(async () => {
        const points = await latest();
        return points[derived]?.quality === 'stale' && points[derived]?.value === null;
    }, 'no-sample expiration did not invalidate derived value');
    const expired = (await latest())[derived];
    assert.equal(expired.unit, '', 'invalid conditional unit was guessed');
    await until(
        async () =>
            (await livePoints(device)).find((point) => point.id === derived)?.quality === 'stale',
        'the live view did not expire the derived value'
    );
    const stale = (await livePoints(device)).find((point) => point.id === derived);
    assert.equal(stale?.value, '-');
    assert.equal(stale?.unit, '', 'the live view must not substitute the configured default unit');
    const movedConfig = {
        ...config,
        pointOrder: [average, mode, derived],
        derivedPoints: config.derivedPoints.map((point) => ({ ...point, group: '运行统计' })),
    };
    await http('PUT', `/v1/protocols/${model}`, { config: movedConfig });
    const reordered = await livePoints(device);
    assert.equal(reordered.find((point) => point.id === derived)?.group, '运行统计');
    assert.deepEqual(
        reordered.map((point) => point.id),
        [average, mode, derived, pressure, extended, ...typedPoints.map((point) => point.id)],
        'mixed pointOrder must append unlisted native and derived points in source order'
    );
    const slConfig = {
        storagePolicy: 'report',
        responseMode: 'M3',
        funcs: [
            {
                id: slFunc,
                funcCode: '32',
                dir: 'UP',
                name: 'rainfall',
                elements: [
                    {
                        id: slFirst,
                        name: 'first',
                        position: '2610',
                        encode: 'BCD',
                        length: 2,
                        digits: 0,
                    },
                    {
                        id: slSecond,
                        name: 'second',
                        position: '3910',
                        encode: 'BCD',
                        length: 2,
                        digits: 0,
                    },
                ],
            },
        ],
        derivedPoints: [
            {
                id: slDerived,
                name: 'derived rain',
                kind: 'expression',
                valueType: 'number',
                expression: 'x * 2',
                inputs: [{ alias: 'x', pointId: slFirst }],
                unit: 'mm',
                unitMode: 'fixed',
                maxAgeSeconds: 30,
                visible: true,
            },
        ],
    };
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${slModel},${slModel},'SL651',${slConfig}::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by) VALUES(${slLink},${slLink},'SL651',${endpoint}::jsonb,'disabled','collector',${admin})`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by) VALUES(${slDevice},${slDevice},${slLink},${slModel},${{ device_code: '0000001234', target_id: target }}::jsonb,${admin})`;
    assert.deepEqual(
        (await livePoints(slDevice)).map((point) => point.id),
        [slFirst, slSecond, slDerived],
        'legacy SL651 metadata did not preserve function element order'
    );
    await http('PUT', `/v1/protocols/${slModel}`, {
        config: { ...slConfig, pointOrder: [slDerived, slFunc] },
    });
    assert.deepEqual(
        (await livePoints(slDevice)).map((point) => point.id),
        [slDerived, slFirst, slSecond],
        'SL651 pointOrder must use function IDs and retain function element order'
    );
    console.log(
        'PASS real Modbus -> service calculation -> history and live view: conditional units, averages, timer expiration and invalid quality'
    );
} catch (error) {
    console.error(
        'Derived diagnostics',
        JSON.stringify(
            {
                latest: await latest(),
                live: await livePoints(device),
                history: (await historyFrames(db, device)).slice(-10),
            },
            null,
            2
        )
    );
    throw error;
} finally {
    server.stop(true);
    await db`UPDATE link SET status='disabled' WHERE id=${link}`;
    await db`UPDATE device SET deleted_at=NOW(),updated_at=NOW() WHERE id=${device}`;
    await db`UPDATE device SET deleted_at=NOW(),updated_at=NOW() WHERE id=${slDevice}`;
    await db`UPDATE link SET deleted_at=NOW(),updated_at=NOW() WHERE id=${slLink}`;
    await db`UPDATE protocol_config SET deleted_at=NOW(),updated_at=NOW() WHERE id=${slModel}`;
    await db`UPDATE link SET deleted_at=NOW(),updated_at=NOW() WHERE id=${link}`;
    await db`UPDATE protocol_config SET deleted_at=NOW(),updated_at=NOW() WHERE id=${model}`;
    await db.close();
}
