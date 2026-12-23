// 在一次性本地数据库中注入故障，验证确认只在提交后发生、重投不产生重复历史。
import assert from 'node:assert/strict';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { openTelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const id = () => crypto.randomUUID();
const device = id(),
    link = id(),
    model = id(),
    point = id();
const admin = ADMIN_USER_ID;
const fault = `reject_telemetry_${device.replaceAll('-', '')}`;
const token = await issueAccessToken(db, admin);
const source = await openTelemetrySource(db);

async function latest() {
    const response = await fetch(`${apiBase}/v1/devices/${device}`, {
        headers: { Authorization: `Bearer ${token}` },
    });
    assert.equal(response.status, 200);
    const { data } = await response.json();
    return data.elements.find((element: { id: string }) => element.id === point)?.value;
}
const stored = async () => (await historyFrames(db, device)).map((frame) => frame.values[point]);

// 故障期间上报必须保持未确认，修复后同一条记录只入库一次。
async function reportThrough(
    value: number,
    block: () => Promise<void>,
    repair: () => Promise<void>
) {
    const before = await stored();
    const visible = await latest();
    await block();
    let acknowledged = false;
    const pending = source.report([{ device, values: { [point]: value } }]).then(() => {
        acknowledged = true;
    });
    try {
        await Bun.sleep(500);
        assert.equal(acknowledged, false, 'an uncommitted sample was acknowledged');
        assert.equal(await latest(), visible, 'an uncommitted sample became visible');
    } finally {
        await repair();
    }
    await pending;
    assert.deepEqual(await stored(), [...before, value]);
    assert.equal(await latest(), String(value));
}

let release: (() => void) | undefined;
let blocking: Promise<unknown> | undefined;
try {
    const config = {
        registers: [
            {
                id: point,
                name: 'temperature',
                unit: 'C',
                registerType: 'HOLDING_REGISTER',
                dataType: 'UINT16',
                address: 0,
                quantity: 1,
            },
        ],
        storagePolicy: 'report',
    };
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${model},'Modbus',${config}::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${link},${link},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55199,"targets":[]}'::jsonb,${admin},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${device},${link},${model},'{"device_code":"1","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    await source.attach(device);

    await reportThrough(
        42,
        async () => {
            const locked = Promise.withResolvers<void>();
            const released = new Promise<void>((resolve) => {
                release = resolve;
            });
            blocking = db.begin(async (tx) => {
                await tx`LOCK TABLE telemetry_frame IN ACCESS EXCLUSIVE MODE`;
                locked.resolve();
                await released;
            });
            await locked.promise;
        },
        async () => {
            release?.();
            await blocking;
        }
    );
    console.log('PASS stalled persistence neither acknowledges nor exposes a sample');

    await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected history failure' USING ERRCODE = TG_ARGV[0]; END $$`);
    const reject = (state: string, readings: string) =>
        db.unsafe(`CREATE TRIGGER ${fault} BEFORE INSERT ON telemetry_frame FOR EACH ROW
            WHEN (NEW.device_id = '${device}'::uuid AND NEW.readings = '${readings}'::jsonb)
            EXECUTE FUNCTION ${fault}('${state}')`);
    const accept = () => db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON telemetry_frame`);
    await reportThrough(
        43,
        async () => {
            await reject('57014', '[43]');
        },
        async () => {
            await accept();
        }
    );
    console.log('PASS a failed commit is retried without losing or duplicating the sample');

    // 数据约束失败时隔离坏样本，不能回成功 ACK。修复后节点以原 ID 补传。
    await reject('23514', '[666]');
    const at = Date.now() - 10;
    let complete = false;
    const batch = source
        .report(
            [44, 666, 45].map((value, index) => ({
                device,
                at: at + index,
                values: { [point]: value },
            }))
        )
        .then(() => {
            complete = true;
        });
    try {
        await until(async () => (await stored()).includes(45), 'valid samples were blocked');
        assert.deepEqual(await stored(), [42, 43, 44, 45]);
        assert.equal(complete, false, 'a rejected sample was acknowledged');
    } finally {
        await accept();
        await batch;
    }
    assert.deepEqual(await stored(), [42, 43, 44, 666, 45]);
    assert.equal(await latest(), '45');
    console.log('PASS a rejected sample is retried independently without blocking valid samples');

    const [record] = await source.report([{ device, values: { [point]: 46 } }]);
    await source.report([{ device, id: record, values: { [point]: 46 } }]);
    await source.disconnect();
    await source.report([{ device, id: record, values: { [point]: 46 } }]);
    assert.deepEqual(await stored(), [42, 43, 44, 666, 45, 46]);
    console.log('PASS redelivery within and across sessions is stored once');

    const late = Date.now() - 60000;
    const [lateId] = await source.report([
        { device, at: late, values: { [point]: 47 } },
        { device, values: { [point]: 48 }, historyOnly: true },
    ]);
    assert.equal(await latest(), '46', 'late or historical samples replaced the current value');
    const frames = await historyFrames(db, device);
    assert.equal(frames[0].at, late);
    assert.deepEqual(
        frames.filter((frame) => frame.backfill).map((frame) => frame.values[point]),
        [48]
    );
    assert.equal(frames.length, 8);
    console.log('PASS late and historical samples only extend history');

    // 乱序上报只能靠快照恢复，连续上报可从历史恢复；重投的接收和观测时间都可能变化。
    const [normal] = await source.report([{ device, values: { [point]: 49 } }]);
    await source.disconnect();
    await source.report(
        [record, lateId, normal].map((id) => ({ device, id, values: { [point]: 50 } }))
    );
    assert.equal((await stored()).length, 9);
    assert.equal(await latest(), '49');

    // 同一毫秒内有多条采集，恢复顺序必须取决于到达顺序，而不是 UUID 大小。
    const instant = Date.now();
    const ids: string[] = [];
    for (let start = 0; start < 257; start += 32) {
        const batch = Array.from({ length: Math.min(32, 257 - start) }, (_, index) => ({
            device,
            at: instant,
            values: { [point]: start + index + 100 },
        }));
        ids.push(...(await source.report(batch)));
    }
    await source.disconnect();
    await source.report(
        [ids[1], ids[128], ids[256]].map((id) => ({ device, id, values: { [point]: 500 } }))
    );
    assert.equal((await stored()).length, 266);
    assert.equal(await latest(), '356');
    // 同一主键已经滑出内存窗口。撞键后不能覆盖最新值，也不能挤掉窗口内的标识。
    await source.report([{ device, id: ids[0], at: instant, values: { [point]: 500 } }]);
    assert.equal(await latest(), '356');
    // 清除网关本次连接的回执缓存，让重投真正到达归属方。
    await source.disconnect();
    await source.report([
        { device, id: ids[0], at: instant, values: { [point]: 500 } },
        { device, values: { [point]: 501 } },
    ]);
    const replayed = await stored();
    assert.equal(replayed.length, 267);
    assert(replayed.includes(100));
    assert(!replayed.includes(500));
    assert.equal(await latest(), '501');
    await source.disconnect();
    await source.report([{ device, id: ids[2], values: { [point]: 500 } }]);
    assert.equal((await stored()).length, 267);
    assert.equal(await latest(), '501');
    await source.report([{ device, id: ids[1], values: { [point]: 502 } }]);
    assert.equal((await stored()).length, 268);
    assert.equal(await latest(), '502');
    console.log(
        'PASS reconnect restores the exact redelivery window across rollover and late samples'
    );
} finally {
    release?.();
    await blocking?.catch(() => undefined);
    await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON telemetry_frame`);
    await db.unsafe(`DROP FUNCTION IF EXISTS ${fault}()`);
    await source.close();
    await db`DELETE FROM telemetry_frame WHERE device_id=${device}`;
    await db`DELETE FROM device WHERE id=${device}`;
    await db`DELETE FROM link WHERE id=${link}`;
    await db`DELETE FROM protocol_config WHERE id=${model}`;
    await db.close();
}
