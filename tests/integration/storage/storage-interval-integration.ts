// History storage interval against the real History consumer and TimescaleDB: one row per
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
    await redis.send('HSET', [
        `iot:v2:runtime:device:${device}`,
        'device_id',
        device,
        'device_code',
        code,
    ]);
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
// Waits until History processed the message: observed samples advance the ingest state,
// history_only samples are always written.
async function processed(device: string, id: string, historyOnly = false) {
    await until(
        async () =>
            historyOnly
                ? (await db`SELECT 1 FROM device_data_acquisition WHERE id=${id}`).length === 1
                : (
                      await db`SELECT 1 FROM device_data_ingest_state WHERE device_id=${device} AND last_observed_id=${id}`
                  ).length === 1,
        `history consumer did not process ${id}`
    );
}
async function send(device: string, samples: Sample[]) {
    for (const sample of samples)
        await processed(device, await publish(device, sample), sample.historyOnly);
}
const stored = async (device: string, model?: string) =>
    (
        await db`SELECT ((extract(epoch FROM report_time) * 1000)::bigint - ${base}::bigint) / 1000 AS at FROM device_data_acquisition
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
    const [latest] =
        await db`SELECT value FROM device_latest_value WHERE device_id=${interval} AND element_id=${point}`;
    assert.equal(latest.value.value, 130, 'latest value keeps every sample');
    await send(interval, [{ at: 140, interval: 60 }]);
    const [latestAfter] =
        await db`SELECT value FROM device_latest_value WHERE device_id=${interval} AND element_id=${point}`;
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
                await db`SELECT 1 FROM device_data_acquisition
                WHERE device_id=${replay} AND id=${acquisition} AND raw_payload_hex='["00AB"]'::jsonb`
            ).length === 1,
        'first non-empty raw payload did not win'
    );
    assert.deepEqual(await stored(replay), [5, 10, 20]);
    const [replayed] = await db`SELECT last_observed_id, previous_data FROM device_data_ingest_state
        WHERE device_id=${replay}`;
    assert.equal(replayed.last_observed_id, acquisition);
    assert.equal(replayed.previous_data.values[point].value, 10);
    const [replayPoints] = await db`SELECT count(*)::int AS total FROM device_data
        WHERE device_id=${replay} AND acquisition_id=${acquisition}`;
    assert.equal(replayPoints.total, 1);
    console.log('PASS raw retries keep the first frame and the previous distinct observation');

    const mixed = await createDevice();
    const humidity = crypto.randomUUID();
    const readings = (temperature: number, moisture: number) =>
        JSON.stringify({
            values: { [point]: { value: temperature }, [humidity]: { value: moisture } },
        });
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
    const written = await db`SELECT point_id, value_int::int AS value FROM device_data
        WHERE device_id=${mixed} AND acquisition_id=${mixedIds[4]}`;
    assert.deepEqual(Object.fromEntries(written.map((row) => [row.point_id, row.value])), {
        [point]: 2,
        [humidity]: 21,
    });
    const [mixedState] =
        await db`SELECT previous_data, updated_at::text AS updated FROM device_data_ingest_state WHERE device_id=${mixed}`;
    assert.equal(mixedState.previous_data.values[humidity].value, 21);
    await send(mixed, [{ at: 100, interval: 0, historyOnly: true, value: 88 }]);
    const [unchanged] =
        await db`SELECT updated_at::text AS updated FROM device_data_ingest_state WHERE device_id=${mixed}`;
    assert.equal(
        unchanged.updated,
        mixedState.updated,
        'a history-only write must not touch the ingest state'
    );
    const [mixedLatest] =
        await db`SELECT record_id, value FROM device_latest_value WHERE device_id=${mixed} AND element_id=${point}`;
    assert.equal(mixedLatest.record_id, mixedIds[5]);
    assert.equal(mixedLatest.value.value, 2);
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
        "flag":{"value":false},"missing":{"value":null},"text":{"value":"001"},
        "nested":{"value":{"a":1}}
    }}`,
        },
    ]);
    const typedRows =
        await db`SELECT point_id,value_int::text AS integer_value,value_double,value_bool,value_text,quality
        FROM device_data WHERE device_id=${typed}`;
    const byPoint = Object.fromEntries(typedRows.map((row) => [row.point_id, row]));
    assert.equal(byPoint.min.integer_value, '-9223372036854775808');
    assert.equal(byPoint.max.integer_value, '9223372036854775807');
    for (const [key, value] of Object.entries({
        below: '-9223372036854775809',
        above: '9223372036854775808',
        unsigned: '18446744073709551615',
    })) {
        assert.equal(byPoint[key].integer_value, null);
        assert.equal(byPoint[key].value_text, value);
    }
    assert.equal(byPoint.fraction.integer_value, null);
    assert.equal(byPoint.fraction.value_double, -1.25);
    assert.equal(byPoint.fraction.value_text, null);
    assert.equal(byPoint.flag.value_bool, false);
    assert.equal(byPoint.missing.quality, 'missing');
    assert.equal(byPoint.text.value_text, '001');
    assert.deepEqual(JSON.parse(byPoint.nested.value_text), { a: 1 });
    console.log(
        'PASS historical point conversion preserves exact integer boundaries and JSON types'
    );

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
    const [anchor] =
        await db`SELECT (extract(epoch FROM last_stored_at) * 1000)::bigint - ${base}::bigint AS at FROM device_data_storage_state WHERE device_id=${batch} AND stream=${primary}`;
    assert.equal(Number(anchor.at), 222000, 'anchor follows the last stored observation');
    console.log('PASS one batch is judged sample by sample');

    // Deliver a full, interleaved claim directly to History. Force the final transaction
    // to fail after some report devices committed; the entire claim must remain pending.
    const devices = (await Promise.all(Array.from({ length: 64 }, createDevice))).sort();
    const first = devices[0];
    const last = devices[devices.length - 1];
    await send(first, [{ at: 0, value: 1, interval: 0 }]);
    await send(last, [{ at: 0, value: 1, interval: 0 }]);
    const historyStream = await fixturePartition(redis);
    const group = 'history';
    const transitions: Sample[] = [
        { at: 90, value: 2, interval: 60 },
        { at: 70, value: 1, interval: 0, policy: 'change' },
        { at: 100, value: 3, interval: 60, policy: 'change' },
        { at: 120, value: 4, interval: 60, policy: 'change' },
    ];
    const entries = [60, 0, 30, 90].flatMap((at, index) =>
        devices.map((device) => {
            const sample =
                device === first || device === last ? transitions[index] : { at, interval: 60 };
            return sampleFields(
                index % 2 ? device.toUpperCase() : device,
                {
                    ...sample,
                    valuesJson: JSON.stringify({
                        values: { [point]: { value: sample.value ?? sample.at } },
                    }),
                },
                crypto.randomUUID()
            );
        })
    );
    const fault = `reject_history_${last.replaceAll('-', '')}`;
    await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected history failure'; END $$`);
    let ids: string[];
    try {
        await db.unsafe(`CREATE TRIGGER ${fault} BEFORE UPDATE ON device_data_ingest_state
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
        }, 'history did not retry the failed batch');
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
            [0, 60],
            'unrelated reports did not commit independently'
        );
        assert.deepEqual(
            await stored(first),
            [0],
            'a mixed-policy device escaped the failed transaction'
        );
        const [beforeRetry] =
            await db`SELECT value FROM device_latest_value WHERE device_id=${first} AND element_id=${point}`;
        assert.equal(beforeRetry.value.value, 1, 'rollback must preserve the change baseline');
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON device_data_ingest_state`);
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
        'history did not acknowledge the batch after recovery'
    );
    for (const device of [first, last]) {
        assert.deepEqual(
            await stored(device),
            [0, 90],
            'retry reclassified an unchanged observation'
        );
    }
    const recovered = await db`SELECT d.id, l.value, s.last_observed_id, l.record_id,
        jsonb_agg(((extract(epoch FROM h.report_time)*1000)::bigint - ${base}::bigint)/1000 ORDER BY h.report_time) AS times
        FROM device d JOIN device_data h ON h.device_id=d.id AND h.point_id=${point}
        JOIN device_latest_value l ON l.device_id=d.id AND l.element_id=${point}
        JOIN device_data_ingest_state s ON s.device_id=d.id
        WHERE d.id IN ${db(devices)}
        GROUP BY d.id, l.value, s.last_observed_id, l.record_id`;
    assert.equal(recovered.length, devices.length);
    for (const row of recovered) {
        const mixedPolicy = row.id === first || row.id === last;
        assert.deepEqual(row.times, [0, mixedPolicy ? 90 : 60]);
        assert.equal(row.value.value, mixedPolicy ? 4 : 90);
        assert.equal(row.last_observed_id, row.record_id);
    }
    console.log(
        'PASS interleaved devices retain change and interval decisions across partial retries'
    );
} finally {
    await db.close();
    redis.close();
}
