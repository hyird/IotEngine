// History storage interval against the real History consumer and TimescaleDB: one row per
// interval, crossing intervals, change policy combined with the interval, samples of one batch
// judged in observation order, interval 0, independent anchors for an attached ExternalIO scheme,
// history_only samples, and latest values that keep every sample.
import assert from 'node:assert/strict';
import {
    databaseUrl,
    publishFixtureEvent,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';
const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const stream = 'iot:v3:telemetry';
const base = Date.now() - 86400000;
const point = crypto.randomUUID();
const link = crypto.randomUUID();
const primary = crypto.randomUUID();
const scheme = crypto.randomUUID();
type Sample = {
    at: number;
    value?: number;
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
    const values = JSON.stringify({
        values: { [point]: { name: 'temperature', unit: 'C', value: sample.value ?? sample.at } },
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
    await publishFixtureEvent(redis, stream, sampleFields(device, sample, id), 'telemetry');
    return id;
}
// Appends all samples in one script so Dispatch and History read them as one batch.
async function publishBatch(device: string, samples: Sample[]) {
    const ids = samples.map(() => crypto.randomUUID());
    const entries = samples.map((sample, index) => sampleFields(device, sample, ids[index]!));
    const arguments_ = entries.flatMap((fields) => [String(fields.length), ...fields]);
    await redis.send('EVAL', [
        `local cursor=1
for entry=1,tonumber(ARGV[1]) do
  cursor=cursor+1
  local count=tonumber(ARGV[cursor])
  redis.call('XADD',KEYS[1],'*',unpack(ARGV,cursor+1,cursor+count))
  cursor=cursor+count
end
return 1`,
        '1',
        stream,
        String(entries.length),
        ...arguments_,
    ]);
    // Wake Dispatch through the fixture path with a sample of another device.
    await publish(await createDevice(), { at: 0, interval: 0 });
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
    const ids = await publishBatch(
        batch,
        [161, 100, 130, 99, 222].map((at) => ({ at, interval: 60 }))
    );
    await processed(batch, ids[4]!);
    assert.deepEqual(
        await stored(batch),
        [99, 161, 222],
        'samples of one batch are judged in observation order against the advancing anchor'
    );
    const [anchor] =
        await db`SELECT (extract(epoch FROM last_stored_at) * 1000)::bigint - ${base}::bigint AS at FROM device_data_storage_state WHERE device_id=${batch} AND stream=${primary}`;
    assert.equal(Number(anchor.at), 222000, 'anchor follows the last stored observation');
    console.log('PASS one batch is judged sample by sample');
} finally {
    await db.close();
    redis.close();
}
