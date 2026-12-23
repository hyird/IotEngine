// 历史存储间隔的外部行为：每个窗口一行、与变化存储组合、补传不受限，最新值始终包含每个样本。
// 锚点、去重和乱序判定的细节由 C++ 单测覆盖。
import assert from 'node:assert/strict';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { openTelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const admin = ADMIN_USER_ID;
const token = await issueAccessToken(db, admin);
const base = Math.floor(Date.now() / 1000) * 1000 - 86400000;
const point = crypto.randomUUID();
const flag = crypto.randomUUID();
const link = crypto.randomUUID();
const models: string[] = [];
const devices: string[] = [];
const source = await openTelemetrySource(db);

async function createDevice(storagePolicy: 'report' | 'change', storageIntervalSeconds: number) {
    const model = crypto.randomUUID();
    const device = crypto.randomUUID();
    const registers = [point, flag].map((id, address) => ({
        id,
        name: id,
        registerType: 'HOLDING_REGISTER',
        dataType: 'UINT16',
        address,
        quantity: 1,
    }));
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${model},${model},'Modbus',${{ storagePolicy, storageIntervalSeconds, registers }}::jsonb,${admin})`;
    models.push(model);
    const slave = devices.length + 1;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${device},${link},${model},${{ device_code: String(slave), slave_id: slave, modbus_mode: 'TCP' }}::jsonb,${admin})`;
    devices.push(device);
    await source.attach(device);
    return device;
}
// 每项为 [秒, 取值]，同一次上报的样本一起提交。
const send = (device: string, samples: [number, number][], historyOnly = false) =>
    source.report(
        samples.map(([at, value]) => ({
            device,
            at: base + at * 1000,
            values: { [point]: value },
            historyOnly,
        }))
    );
const stored = async (device: string) =>
    (await historyFrames(db, device)).map((frame) => (frame.at - base) / 1000);
async function latest(device: string) {
    const response = await fetch(`${apiBase}/v1/devices/${device}`, {
        headers: { Authorization: `Bearer ${token}` },
    });
    assert.equal(response.status, 200);
    const { data } = await response.json();
    return data.elements.find((element: { id: string }) => element.id === point).value;
}

try {
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${link},${link},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55211,"targets":[]}'::jsonb,${admin},'collector','disabled')`;

    const interval = await createDevice('report', 60);
    await send(interval, [
        [0, 1],
        [10, 2],
        [59, 3],
        [60, 4],
        [100, 5],
    ]);
    await send(interval, [
        [130, 6],
        [140, 7],
    ]);
    assert.deepEqual(
        await stored(interval),
        [0, 60, 130],
        'one row per 60 s, measured from the last stored observation'
    );
    assert.equal(await latest(interval), '7', 'samples skipped by the interval stay visible');
    console.log('PASS interval keeps one row per window and latest values are unaffected');

    await send(
        interval,
        [
            [145, 8],
            [150, 9],
        ],
        true
    );
    await send(interval, [[190, 10]]);
    assert.deepEqual(
        await stored(interval),
        [0, 60, 130, 145, 150, 190],
        'historical samples bypass the interval and do not move its anchor'
    );
    assert.equal(await latest(interval), '10');
    console.log('PASS historical samples are stored without consuming the interval');

    const change = await createDevice('change', 60);
    await send(change, [
        [0, 1],
        [70, 1],
        [80, 2],
        [90, 3],
        [150, 3],
        [160, 4],
    ]);
    assert.deepEqual(
        await stored(change),
        [0, 80, 160],
        'change policy requires both a change and an elapsed interval'
    );
    console.log('PASS change policy combines with the storage interval');

    const precise = await createDevice('report', 0);
    await source.report([
        {
            device: precise,
            at: base,
            values: { [point]: 18446744073709551615n, [flag]: -9223372036854775808n },
        },
    ]);
    // Compare as text: these integers do not survive JavaScript's Number.
    const [{ readings }] =
        await db`SELECT readings::text AS readings FROM telemetry_frame WHERE device_id=${precise}`;
    assert.deepEqual([...readings.matchAll(/-?\d+/g)].map(([value]) => value).sort(), [
        '-9223372036854775808',
        '18446744073709551615',
    ]);
    assert.equal(await latest(precise), '18446744073709551615');
    console.log('PASS history and latest values keep full integer precision');
} finally {
    await source.close();
    for (const device of devices) {
        await db`DELETE FROM telemetry_frame WHERE device_id=${device}`;
        await db`DELETE FROM device WHERE id=${device}`;
    }
    await db`DELETE FROM link WHERE id=${link}`;
    for (const model of models) await db`DELETE FROM protocol_config WHERE id=${model}`;
    await db.close();
}
