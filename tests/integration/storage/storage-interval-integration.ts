// History storage interval against the real ingest consumer and TimescaleDB: one frame per
// interval, crossing intervals, change policy combined with the interval, samples of one batch
// judged in observation order, interval 0, independent anchors for an attached ExternalIO scheme,
// history_only samples, and latest values that keep every sample.
import assert from 'node:assert/strict';
import { databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';
import { appendTelemetry, fixturePartition } from '../../fixtures/redis/telemetry.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const base = Date.now() - 86400000;
const point = crypto.randomUUID();
const link = crypto.randomUUID();
const primary = crypto.randomUUID();
const scheme = crypto.randomUUID();
type Sample = {
    at: number;
    value?: number;
    valuesJson?: string;
    interval: number;
    policy?: 'report' | 'change';
    model?: string;
    historyOnly?: boolean;
};
let deviceCount = 0;
async function createDevice() {
    const device = crypto.randomUUID();
    const code = String(++deviceCount);
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${device},${link},${primary},${{ device_code: code, slave_id: deviceCount, modbus_mode: 'TCP' }}::jsonb,${admin})`;
    return device;
}
function sampleFields(device: string, sample: Sample, id: string) {
    const values =
        sample.valuesJson ??
        JSON.stringify({
            values: {
                [point]: { name: 'temperature', unit: 'C', value: sample.value ?? sample.at },
            },
        });
    return [
        'acquisition_id',
        id,
        'raw_packet_ids',
        '[]',
        'message_id',
        id,
        'causation_id',
        id,
        'link_id',
        link,
        'device_id',
        device,
        'device_code',
        '1',
        'protocol',
        'Modbus',
        'connection_id',
        crypto.randomUUID(),
        'occurred_at_ms',
        String(Date.now()),
        'observed_at_ms',
        String(base + sample.at * 1000),
        'model_id',
        sample.model ?? primary,
        'storage_policy',
        sample.policy ?? 'report',
        'storage_interval_seconds',
        String(sample.interval),
        'history_only',
        sample.historyOnly ? '1' : '0',
        'source',
        'collector',
        'online_window_ms',
        '60000',
        'values_json',
        values,
        'raw_payload_hex',
        '[]',
    ];
}
async function publish(device: string, sample: Sample) {
    const id = crypto.randomUUID();
    await appendTelemetry(redis, [sampleFields(device, sample, id)]);
    return id;
}
// Append atomically and wait for the newest observation (last in these batches).
async function publishBatch(device: string, samples: Sample[]) {
    const ids = samples.map(() => crypto.randomUUID());
    const newest = ids.at(-1);
    assert.ok(newest);
    await appendTelemetry(
        redis,
        samples.map((sample, index) => sampleFields(device, sample, ids[index]))
    );
    await processed(device, newest);
    return ids;
}
// Even interval-filtered observations advance the persisted point; backfills only write history.
async function processed(device: string, id: string, historyOnly = false) {
    await until(
        async () =>
            historyOnly
                ? (await db`SELECT 1 FROM telemetry_frame WHERE device_id=${device} AND id=${id}`)
                      .length === 1
                : (
                      await db`SELECT 1 FROM telemetry_state WHERE device_id=${device}
                          AND EXISTS (SELECT FROM jsonb_each(points) p WHERE p.value->>'id'=${id})`
                  ).length === 1,
        `ingest consumer did not process ${id}`
    );
}
async function send(device: string, samples: Sample[]) {
    for (const sample of samples)
        await processed(device, await publish(device, sample), sample.historyOnly);
}
const stored = async (device: string, model?: string) =>
    (
        await db`SELECT ((extract(epoch FROM report_time) * 1000)::bigint - ${base}::bigint) / 1000 AS at FROM telemetry_frame
        WHERE device_id=${device} AND (${model ?? null}::uuid IS NULL OR model_id=${model ?? null}::uuid) ORDER BY report_time`
    ).map((row) => Number(row.at));
try {
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES
        (${primary},${primary},'Modbus',${{ storagePolicy: 'report', storageIntervalSeconds: 60, registers: [] }}::jsonb,${admin}),
        (${scheme},${scheme},'ExternalIO',${{ storagePolicy: 'report', storageIntervalSeconds: 0, points: [] }}::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${link},${link},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55211,"targets":[]}'::jsonb,${admin},'collector','disabled')`;

    const interval = await createDevice();
    await send(interval, [
        { at: 0, interval: 60 },
        { at: 10, interval: 60 },
        { at: 59, interval: 60 },
        { at: 60, interval: 60 },
        { at: 100, interval: 60 },
        { at: 130, interval: 60 },
    ]);
    assert.deepEqual(
        await stored(interval),
        [0, 60, 130],
        'one row per 60 s, measured from the last stored observation'
    );
    const [latest] = await db`SELECT points->${point}::text AS value
        FROM telemetry_state WHERE device_id=${interval}`;
    assert.equal(latest.value.value, 130, 'latest value keeps every sample');
    await send(interval, [{ at: 140, interval: 60 }]);
    const [latestAfter] = await db`SELECT points->${point}::text AS value, anchors
        FROM telemetry_state WHERE device_id=${interval}`;
    assert.equal(latestAfter.value.at, base + 140000);
    assert.equal(latestAfter.value.unit, 'C');
    assert.equal(latestAfter.value.quality, 'good');
    assert.equal(typeof latestAfter.value.seq, 'string');
    assert.equal(latestAfter.anchors[primary], base + 130000);
    assert.equal(
        latestAfter.value.value,
        140,
        'samples skipped by the interval still update the latest value'
    );
    assert.deepEqual(await stored(interval), [0, 60, 130]);
    console.log('PASS interval keeps one row per window and latest values are unaffected');

    const change = await createDevice();
    await send(change, [
        { at: 0, value: 1, interval: 60, policy: 'change' },
        { at: 70, value: 1, interval: 60, policy: 'change' },
        { at: 80, value: 2, interval: 60, policy: 'change' },
        { at: 90, value: 3, interval: 60, policy: 'change' },
        { at: 150, value: 3, interval: 60, policy: 'change' },
        { at: 160, value: 4, interval: 60, policy: 'change' },
    ]);
    assert.deepEqual(
        await stored(change),
        [0, 80, 160],
        'change policy requires both a change and an elapsed interval'
    );
    console.log('PASS change policy combines with the storage interval');

    const unlimited = await createDevice();
    await send(unlimited, [
        { at: 0, interval: 0 },
        { at: 1, interval: 0 },
        { at: 2, interval: 0 },
    ]);
    assert.deepEqual(await stored(unlimited), [0, 1, 2], 'interval 0 stores every sample');
    console.log('PASS interval 0 is unlimited');

    const replay = await createDevice();
    await send(replay, [{ at: 10, interval: 0 }]);
    const acquisition = crypto.randomUUID();
    const report = sampleFields(replay, { at: 20, interval: 0 }, acquisition);
    const withFrames = (hex: string) => {
        const fields = [...report];
        fields[fields.indexOf('raw_payload_hex') + 1] = JSON.stringify([hex]);
        return fields;
    };
    await appendTelemetry(redis, [
        report,
        sampleFields(replay, { at: 5, interval: 0 }, crypto.randomUUID()),
        withFrames('00AB'),
        withFrames('FF'),
    ]);
    await until(
        async () =>
            (
                await db`SELECT 1 FROM telemetry_frame
                WHERE device_id=${replay} AND id=${acquisition} AND raw_payload_hex='["00AB"]'::jsonb`
            ).length === 1,
        'first non-empty raw payload did not win'
    );
    assert.deepEqual(await stored(replay), [5, 10, 20]);
    const [replayed] = await db`SELECT points->${point}::text AS value
        FROM telemetry_state WHERE device_id=${replay}`;
    assert.equal(replayed.value.id, acquisition);
    assert.equal(replayed.value.at, base + 20000);
    assert.equal(replayed.value.value, 20);
    const [replayFrame] = await db`SELECT points FROM telemetry_frame
        WHERE device_id=${replay} AND id=${acquisition}`;
    assert.deepEqual(replayFrame.points, {
        [point]: {
            name: 'temperature',
            unit: 'C',
            value_type: 'number',
            quality: 'good',
            value: 20,
        },
    });
    console.log('PASS raw retries keep the first frame and the latest observation');

    const mixed = await createDevice();
    const humidity = crypto.randomUUID();
    const readings = (temperature: number, moisture: number) =>
        JSON.stringify({
            values: { [point]: { value: temperature }, [humidity]: { value: moisture } },
        });
    // A late frame can fill a missing point without replacing a newer sibling.
    const partial = await createDevice();
    await send(partial, [
        { at: 40, interval: 0, value: 8 },
        { at: 20, interval: 0, valuesJson: readings(3, 30) },
    ]);
    const partialState = await db`SELECT points, anchors FROM telemetry_state
        WHERE device_id=${partial}`;
    assert.equal(partialState.length, 1);
    const [{ points, anchors }] = partialState;
    assert.equal(points[point].value, 8);
    assert.equal(points[point].at, base + 40000);
    assert.equal(points[humidity].value, 30);
    assert.equal(points[humidity].at, base + 20000);
    assert.equal(anchors[primary], base + 40000);

    await send(mixed, [{ at: 0, interval: 0, valuesJson: readings(1, 20) }]);
    const mixedIds = await publishBatch(mixed, [
        { at: 1, interval: 0, policy: 'change', value: 1 },
        { at: 2, interval: 0, value: 2 },
        { at: 3, interval: 60, policy: 'change', historyOnly: true, value: 99 },
        { at: 4, interval: 0, policy: 'change', valuesJson: readings(2, 20) },
        { at: 5, interval: 0, policy: 'change', valuesJson: readings(2, 21) },
        { at: 6, interval: 0, policy: 'change', value: 2 },
    ]);
    assert.deepEqual(
        await stored(mixed),
        [0, 2, 3, 5],
        'report is a change baseline, history_only is not, and one changed point stores the whole report'
    );
    const written = await db`SELECT p.key AS point_id, p.value->'value' AS value
        FROM telemetry_frame a CROSS JOIN LATERAL jsonb_each(a.points) p
        WHERE a.device_id=${mixed} AND a.id=${mixedIds[4]}`;
    assert.deepEqual(Object.fromEntries(written.map((row) => [row.point_id, row.value])), {
        [point]: 2,
        [humidity]: 21,
    });
    await send(mixed, [{ at: 100, interval: 0, historyOnly: true, value: 88 }]);
    const [mixedState] = await db`SELECT points, anchors FROM telemetry_state
        WHERE device_id=${mixed}`;
    const moisture = mixedState.points[humidity];
    assert.equal(moisture.id, mixedIds[4]);
    assert.equal(moisture.value, 21);
    assert.equal(moisture.at, base + 5000);
    const mixedLatest = mixedState.points[point];
    assert.equal(mixedLatest.id, mixedIds[5]);
    assert.equal(mixedLatest.value, 2);
    assert.equal(mixedLatest.at, base + 6000);
    assert.equal(mixedState.anchors[primary], base + 5000);
    await publishBatch(mixed, [
        { at: 14, interval: 10, value: 3 },
        { at: 15, interval: 10, policy: 'change', value: 3 },
        { at: 16, interval: 10, policy: 'change', value: 4 },
        { at: 17, interval: 0, value: 5 },
        { at: 26, interval: 10, policy: 'change', value: 6 },
        { at: 27, interval: 10, policy: 'change', value: 7 },
    ]);
    assert.deepEqual(
        await stored(mixed),
        [0, 2, 3, 5, 16, 17, 27, 100],
        'zero intervals advance the anchor and skipped reports still set the change baseline'
    );
    console.log('PASS mixed storage policies share per-point observations and accepted anchors');

    const typed = await createDevice();
    // Keep the integer literals out of JavaScript's Number conversion.
    await send(typed, [
        {
            at: 0,
            interval: 0,
            valuesJson: `{"values":{
        "min":{"value":-9223372036854775808},"max":{"value":9223372036854775807},
        "below":{"value":-9223372036854775809},"above":{"value":9223372036854775808},
        "unsigned":{"value":18446744073709551615},"fraction":{"value":-1.25},
        "flag":{"value":false},"active":{"value":true},
        "missing":{"value":null},"text":{"value":"001"},
        "nested":{"value":{"a":1}}
    }}`,
        },
    ]);
    // JSON text distinguishes numbers from quoted digits and explicit null from absent keys.
    const typedRows = await db`SELECT p.key, p.value->>'value_type' AS kind,
        p.value->>'quality' AS quality, (p.value->'value')::text AS historical,
        (s.points->p.key->'value')::text AS latest
        FROM telemetry_frame a CROSS JOIN LATERAL jsonb_each(a.points) p
        LEFT JOIN telemetry_state s ON s.device_id=a.device_id
            AND s.points->p.key->>'id'=a.id::text
        WHERE a.device_id=${typed}`;
    const byPoint = Object.fromEntries(
        typedRows.map((row) => [
            row.key,
            [
                row.kind,
                row.quality,
                row.kind === 'json' ? JSON.parse(row.historical) : row.historical,
            ],
        ])
    );
    assert.deepEqual(byPoint, {
        min: ['number', 'good', '-9223372036854775808'],
        max: ['number', 'good', '9223372036854775807'],
        below: ['number', 'good', '-9223372036854775809'],
        above: ['number', 'good', '9223372036854775808'],
        unsigned: ['number', 'good', '18446744073709551615'],
        fraction: ['number', 'good', '-1.25'],
        flag: ['boolean', 'good', '0'],
        active: ['boolean', 'good', '1'],
        missing: ['null', 'missing', 'null'],
        text: ['string', 'good', '"001"'],
        nested: ['json', 'good', { a: 1 }],
    });
    for (const row of typedRows) {
        assert.equal(
            row.latest,
            row.kind === 'boolean' ? String(row.historical === '1') : row.historical,
            `unexpected latest value for ${row.key}`
        );
    }
    await publishBatch(
        typed,
        [false, 0, false].map(
            (value, index): Sample => ({
                at: index + 1,
                interval: 0,
                policy: 'change',
                valuesJson: JSON.stringify({ values: { flag: { value } } }),
            })
        )
    );
    assert.deepEqual(await stored(typed), [0, 2, 3], 'change distinguishes false from numeric 0');
    console.log('PASS historical point conversion preserves precision and native change baselines');

    const attached = await createDevice();
    await send(attached, [
        { at: 0, interval: 60 },
        { at: 1, interval: 0, model: scheme },
        { at: 2, interval: 0, model: scheme },
        { at: 5, interval: 60 },
        { at: 31, interval: 30, model: scheme },
        { at: 32, interval: 30, model: scheme },
    ]);
    assert.deepEqual(
        await stored(attached, primary),
        [0],
        'primary protocol keeps its own interval'
    );
    assert.deepEqual(
        await stored(attached, scheme),
        [1, 2, 32],
        'attached ExternalIO scheme keeps its own interval and anchor'
    );
    console.log('PASS attached ExternalIO samples use their own interval');

    const history = await createDevice();
    await send(history, [
        { at: 100, interval: 60 },
        { at: 110, interval: 60, historyOnly: true },
        { at: 120, interval: 60, historyOnly: true },
        { at: 150, interval: 60 },
        { at: 160, interval: 60 },
    ]);
    assert.deepEqual(
        await stored(history),
        [100, 110, 120, 160],
        'history_only samples bypass the interval and do not move the anchor'
    );
    console.log('PASS history_only samples are stored without consuming the interval');

    // Samples published out of order in one batch are judged one by one in observation order
    // against the advancing anchor, not only against the state before the batch.
    const batch = await createDevice();
    await publishBatch(
        batch,
        [161, 100, 130, 99, 222].map((at) => ({ at, interval: 60 }))
    );
    assert.deepEqual(
        await stored(batch),
        [99, 161, 222],
        'samples of one batch are judged in observation order against the advancing anchor'
    );
    const [anchor] = await db`SELECT anchors FROM telemetry_state WHERE device_id=${batch}`;
    assert.equal(anchor.anchors[primary], base + 222000, 'anchor follows the last stored frame');
    console.log('PASS one batch is judged sample by sample');

    // Interleaved report and change devices share one transaction and one ACK.
    const devices = (await Promise.all(Array.from({ length: 64 }, createDevice))).sort();
    const first = devices[0];
    const last = devices[devices.length - 1];
    await send(first, [{ at: 0, value: 1, interval: 0 }]);
    await send(last, [{ at: 0, value: 1, interval: 0 }]);
    const historyStream = await fixturePartition(redis);
    const group = 'ingest';
    const transitions: Sample[] = [
        { at: 90, value: 2, interval: 60 },
        { at: 70, value: 1, interval: 0, policy: 'change' },
        { at: 100, value: 3, interval: 60, policy: 'change' },
        { at: 120, value: 4, interval: 60, policy: 'change' },
    ];
    const finalIds = new Map<string, string>();
    const entries = [60, 0, 30, 90].flatMap((at, index) =>
        devices.map((device) => {
            const sample =
                device === first || device === last ? transitions[index] : { at, interval: 60 };
            const id = crypto.randomUUID();
            finalIds.set(device, id);
            return sampleFields(
                index % 2 ? device.toUpperCase() : device,
                {
                    ...sample,
                    valuesJson: JSON.stringify({
                        values: { [point]: { value: sample.value ?? sample.at } },
                    }),
                },
                id
            );
        })
    );
    const fault = `reject_history_${last.replaceAll('-', '')}`;
    await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected history failure'; END $$`);
    let ids: string[];
    try {
        await db.unsafe(`CREATE TRIGGER ${fault} BEFORE UPDATE ON telemetry_state
            FOR EACH ROW WHEN (NEW.device_id = '${last}'::uuid) EXECUTE FUNCTION ${fault}()`);
        ids = await appendTelemetry(redis, entries);
        await until(async () => {
            const pending = (await redis.send('XPENDING', [
                historyStream,
                group,
                ids[0],
                ids[0],
                '1',
            ])) as unknown[][];
            return Number(pending[0]?.[3]) >= 2;
        }, 'ingest did not retry the failed batch');
        const pending = (await redis.send('XRANGE', [
            historyStream,
            ids[0],
            ids[ids.length - 1],
        ])) as unknown[];
        assert.equal(
            pending.length,
            entries.length,
            'a partially committed batch was acknowledged'
        );
        assert.deepEqual(
            await stored(devices[1]),
            [],
            'a failed claim committed a partial batch of reports'
        );
        assert.deepEqual(
            await stored(first),
            [0],
            'a mixed-policy device escaped the failed transaction'
        );
        const [beforeRetry] = await db`SELECT points, anchors FROM telemetry_state
            WHERE device_id=${first}`;
        assert.equal(beforeRetry.points[point].value, 1, 'rollback must preserve the baseline');
        assert.equal(beforeRetry.anchors[primary], base, 'rollback must preserve the anchor');
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON telemetry_state`);
        await db.unsafe(`DROP FUNCTION ${fault}()`);
    }
    await until(
        async () =>
            (
                (await redis.send('XRANGE', [
                    historyStream,
                    ids[0],
                    ids[ids.length - 1],
                ])) as unknown[]
            ).length === 0,
        'ingest did not acknowledge the batch after recovery'
    );
    for (const device of [first, last]) {
        assert.deepEqual(
            await stored(device),
            [0, 90],
            'retry reclassified an unchanged observation'
        );
    }
    const recovered = await db`SELECT d.id, s.points->${point}::text AS latest, s.anchors,
        jsonb_agg(((extract(epoch FROM h.report_time)*1000)::bigint - ${base}::bigint)/1000 ORDER BY h.report_time) AS times,
        jsonb_agg(h.points->${point}::text->'value' ORDER BY h.report_time) AS readings
        FROM device d JOIN telemetry_frame h ON h.device_id=d.id
        JOIN telemetry_state s ON s.device_id=d.id
        WHERE d.id IN ${db(devices)}
        GROUP BY d.id, s.device_id`;
    assert.equal(recovered.length, devices.length);
    for (const row of recovered) {
        const mixedPolicy = row.id === first || row.id === last;
        assert.deepEqual(row.times, [0, mixedPolicy ? 90 : 60]);
        assert.deepEqual(row.readings, mixedPolicy ? [1, 2] : [0, 60]);
        assert.equal(row.latest.value, mixedPolicy ? 4 : 90);
        assert.equal(row.latest.id, finalIds.get(row.id));
        assert.equal(row.latest.at, base + (mixedPolicy ? 120000 : 90000));
        assert.equal(row.anchors[primary], base + (mixedPolicy ? 90000 : 60000));
    }
    console.log(
        'PASS interleaved devices retain change and interval decisions across partial retries'
    );
} finally {
    await db.close();
    redis.close();
}
