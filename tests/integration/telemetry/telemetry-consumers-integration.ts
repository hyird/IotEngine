// Fault injection uses only the disposable local PostgreSQL/Redis fixture.
import assert from 'node:assert/strict';
import {
    databaseUrl,
    publishFixtureEvent,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const id = () => crypto.randomUUID();
const device = id(),
    link = id(),
    model = id(),
    event = id(),
    point = id();
const admin = ADMIN_USER_ID;
const node = `a${id().slice(1)}`,
    otherNode = id(),
    platform = id();
const slDevice = id(),
    slLink = id(),
    slModel = id();
let unlock: (() => void) | undefined;
let blocking: Promise<unknown> | undefined;
const stream = 'iot:v3:telemetry';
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
    // The API create path initializes these before acknowledging creation.
    await redis.send('HSET', [
        `iot:v2:runtime:device:${device}`,
        'device_id',
        device,
        'device_code',
        '1',
    ]);
    const now = String(Date.now());
    const values = JSON.stringify({
        values: { [point]: { name: 'temperature', unit: 'C', value: 42 } },
    });
    const fields = [
        'acquisition_id',
        event,
        'raw_packet_ids',
        '[]',
        'message_id',
        event,
        'causation_id',
        event,
        'link_id',
        link,
        'device_id',
        device,
        'device_code',
        '1',
        'protocol',
        'Modbus',
        'connection_id',
        id(),
        'occurred_at_ms',
        now,
        'observed_at_ms',
        now,
        'model_id',
        model,
        'storage_policy',
        'report',
        'source',
        'collector',
        'online_window_ms',
        '60000',
        'values_json',
        values,
        'raw_payload_hex',
        '[]',
    ];
    let locked!: () => void;
    const acquired = new Promise<void>((resolve) => {
        locked = resolve;
    });
    const release = new Promise<void>((resolve) => {
        unlock = resolve;
    });
    blocking = db.begin(async (tx) => {
        await tx`LOCK TABLE device_data_acquisition, device_data IN ACCESS EXCLUSIVE MODE`;
        locked();
        await release;
    });
    await acquired;
    await publishFixtureEvent(redis, stream, fields, 'telemetry');
    await until(
        async () => !!(await redis.send('HGET', [`iot:v2:device:${device}:latest`, point])),
        'latest consumer was blocked by history persistence'
    );
    await until(
        async () =>
            (await db`SELECT 1 FROM alert_input_state WHERE device_id=${device}`).length === 1,
        'alert consumer was blocked by history persistence'
    );
    assert(Number(await redis.send('XLEN', [`${stream}:history`])) >= 1);
    console.log('PASS latest and alert consumers progress while history table is locked');
    unlock();
    await blocking;
    blocking = undefined;
    await until(
        async () =>
            (await db`SELECT 1 FROM device_data_acquisition WHERE device_id=${device}`).length ===
            1,
        'history consumer did not recover after lock release'
    );
    const rows =
        await db`SELECT model_id,value_type,quality,extract(epoch FROM occurred_at)*1000 AS occurred_ms FROM device_data WHERE device_id=${device} AND point_id=${point}`;
    assert.equal(rows[0].model_id, model);
    assert.equal(rows[0].value_type, 'number');
    assert.equal(rows[0].quality, 'good');
    assert.equal(Math.round(Number(rows[0].occurred_ms)), Number(now));
    await publishFixtureEvent(redis, stream, fields, 'telemetry');
    await Bun.sleep(500);
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM device_data_acquisition WHERE device_id=${device}`
        )[0].count,
        1
    );
    console.log('PASS history recovery, typed provenance and duplicate ingestion');

    await db`INSERT INTO edge_node(id,platform_id,imei) VALUES
        (${node},${platform},'100000000000001'),(${otherNode},${platform},'100000000000002')`;
    await db`INSERT INTO edge_acquisition_epoch(node_id,epoch) VALUES (${node},7),(${otherNode},0)`;
    const latestQueue = `${stream}:latest`;
    const sample: Record<string, string> = {};
    for (let i = 0; i < fields.length; i += 2) sample[fields[i]] = fields[i + 1];
    // All stale samples have later observation times than the valid ones, so
    // admitting even one of them would overwrite the expected current value.
    const entries: string[] = [];
    const missing = id();
    for (const [connection, epoch, offset, historyOnly] of [
        [otherNode, 0, 1, false],
        [node, 0, 3, false],
        [otherNode, 7, 4, false],
        [missing, 0, 5, false],
        [missing, -1, 6, false],
        [node, 7, 7, true],
        [node.toUpperCase(), 7, 2, false],
    ] as const) {
        const acquisition = id();
        const report = {
            ...sample,
            acquisition_id: acquisition,
            message_id: acquisition,
            causation_id: acquisition,
            connection_id: connection,
            source: 'edge',
            configuration_digest: 'a'.repeat(64),
            configuration_epoch: String(epoch),
            history_only: historyOnly ? '1' : '0',
            occurred_at_ms: String(Number(now) + offset),
            observed_at_ms: String(Number(now) + offset),
            values_json: JSON.stringify({ values: { [point]: { value: offset } } }),
        };
        entries.push(
            String(await publishFixtureEvent(redis, latestQueue, Object.entries(report).flat()))
        );
    }
    await until(async () => {
        const pending = (await redis.send('XRANGE', [
            latestQueue,
            entries[0],
            entries[entries.length - 1],
        ])) as [string, string[]][];
        return pending.every(([entry]) => !entries.includes(entry));
    }, 'versioned telemetry was not drained');
    const latest = await redis.send('HGET', [`iot:v2:device:${device}:latest`, point]);
    assert.equal(JSON.parse(String(latest)).value, '2');
    console.log('PASS per-node epoch fencing, UUID case, missing epochs and historical samples');

    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${slModel},${slModel},'SL651','{"storagePolicy":"report","elements":[]}'::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${slLink},${slLink},'SL651','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55200,"targets":[]}'::jsonb,${admin},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${slDevice},${slDevice},${slLink},${slModel},'{"device_code":"0001000102"}'::jsonb,${admin})`;
    const raw =
        '7E7E010001000102FFFA320031020025260914142500F1F1000100010249F0F02609141425392300000587371B000125272B0000000001FFB028000000000303CF39';
    // The collector derives one acquisition ID per SL651 report and reuses it for retransmissions.
    async function publishSlReport(
        acquisition: string,
        payload: string,
        sampleTime: string,
        receivedTime: string
    ) {
        const report = [...fields];
        const replace = (key: string, value: string) => {
            report[report.indexOf(key) + 1] = value;
        };
        replace('acquisition_id', acquisition);
        replace('message_id', id());
        replace('causation_id', id());
        replace('connection_id', id());
        replace('device_id', slDevice);
        replace('link_id', slLink);
        replace('model_id', slModel);
        replace('protocol', 'SL651');
        replace('observed_at_ms', sampleTime);
        replace('occurred_at_ms', receivedTime);
        replace('raw_payload_hex', JSON.stringify([payload]));
        await publishFixtureEvent(redis, stream, report, 'telemetry');
    }
    const slReport = id();
    await publishSlReport(slReport, raw, now, now);
    await until(
        async () =>
            (await db`SELECT 1 FROM device_data_acquisition WHERE device_id=${slDevice}`).length ===
            1,
        'SL651 initial report did not persist'
    );
    const stored = (await db`SELECT id FROM device_data_acquisition WHERE device_id=${slDevice}`)[0]
        .id;
    assert.equal(stored, slReport, 'history identity must be the collector acquisition ID');
    await Promise.all(
        [5000, 10000].map((offset) =>
            publishSlReport(slReport, raw, now, String(Number(now) + offset))
        )
    );
    // Simulate receipt expiration: durable uniqueness must also survive Redis receipt loss.
    await Bun.sleep(500);
    await redis.send('DEL', [`iot:telemetry:fanout:${stored}`]);
    await publishSlReport(slReport, raw, now, String(Number(now) + 15000));
    // A later sample acts as a processing barrier and must remain a separate record.
    await publishSlReport(id(), raw, String(Number(now) + 60000), String(Number(now) + 60000));
    await until(
        async () =>
            (await db`SELECT 1 FROM device_data_acquisition WHERE device_id=${slDevice}`).length >=
            2,
        'SL651 next sample was incorrectly deduplicated'
    );
    await Bun.sleep(500);
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM device_data_acquisition WHERE device_id=${slDevice}`
        )[0].count,
        2
    );
    console.log(
        'PASS SL651 retransmission, reconnect, receipt loss and distinct sample persistence'
    );

    const source = await Bun.file('service/features/telemetry/telemetry.processor.h').text();
    const lua = source.match(/kFanoutScript = R"lua\(([\s\S]*?)\)lua"/)![1];
    // KEYS: five consumer streams, their five input channels, then one receipt per entry.
    const streams = Array.from({ length: 5 }, (_, i) => `test:fanout:${event}:${i}`);
    const channels = streams.map((stream) => sharedChannel(redisUrl, `consumer:input:${stream}`));
    const keys = [...streams, ...channels, `test:fanout:${event}:receipt`];
    const subscriber = new Bun.RedisClient(redisUrl);
    const notifications: { channel: string; entry: string }[] = [];
    const barriers = new Map<string, () => void>();
    const subscribe = async (channel: string) => {
        await subscriber.subscribe(channel, (entry, receivedChannel) => {
            const barrier = barriers.get(entry);
            if (barrier) {
                barriers.delete(entry);
                barrier();
            } else {
                notifications.push({ channel: receivedChannel, entry });
            }
        });
    };
    const received = async () => {
        const marker = `barrier:${id()}`;
        const ready = new Promise<void>((resolve, reject) => {
            const timer = setTimeout(
                () => reject(new Error('input notification barrier timed out')),
                5000
            );
            barriers.set(marker, () => {
                clearTimeout(timer);
                resolve();
            });
        });
        await redis.send('PUBLISH', [channels[0], marker]);
        await ready;
        return [...notifications];
    };
    const appended = async (stream: string, channel: string) => {
        const rows = (await redis.send('XRANGE', [stream, '-', '+'])) as [string, string[]][];
        return rows.map(([entry]) => ({ channel, entry }));
    };
    const fanout = (selectedFields = fields) =>
        redis.send('EVAL', [
            lua,
            String(keys.length),
            ...keys,
            String(selectedFields.length),
            ...selectedFields,
        ]);
    const derivedKeys = [
        `test:derived:${event}:state`,
        `test:derived:${event}:samples`,
        `test:derived:${event}:samples-channel`,
        `test:derived:${event}:receipt`,
    ];
    const latestDevice = id();
    const latestRuntime = `iot:v2:runtime:device:${latestDevice}`;
    const latestHash = `iot:v2:device:${latestDevice}:latest`;
    const latestKeys = [`test:latest:${event}:deadlines`, `test:latest:${event}:wake-channel`];
    try {
        for (const channel of channels) await subscribe(channel);
        await redis.send('SET', [keys[2], 'wrong-type']);
        await assert.rejects(fanout());
        assert.equal(await redis.send('EXISTS', [keys[0], keys[1], keys[3], keys[4], keys[10]]), 0);
        assert.deepEqual(await received(), [], 'failed append must not notify');
        await redis.send('DEL', [keys[2]]);
        assert.equal(await fanout(), 1);
        assert.equal(await fanout(), 0);
        const initial = await Promise.all(
            streams.map((stream, index) => appended(stream, channels[index]))
        );
        assert(initial.every((entries) => entries.length === 1));
        assert.deepEqual(
            await received(),
            initial.flat(),
            'one input notification per actual append, none for duplicate'
        );
        const replay = [...fields];
        replay[replay.indexOf('raw_packet_ids') + 1] = JSON.stringify([id()]);
        assert.equal(await fanout(replay), 0);
        const history = await appended(streams[0], channels[0]);
        assert.equal(history.length, 2);
        assert.deepEqual(
            await received(),
            [...initial.flat(), history[1]],
            'raw frame replay wakes only history'
        );
        for (const stream of streams.slice(1)) assert.equal(await redis.send('XLEN', [stream]), 1);

        const derivedSource = await Bun.file('service/features/derived/derived.entity.h').text();
        const derivedLua = derivedSource.match(
            /kStateTransitionScript = R"lua\(([\s\S]*?)\)lua"/
        )![1];
        await subscribe(derivedKeys[2]);
        const transition = (before: string, after: string, publish: string) =>
            redis.send('EVAL', [
                derivedLua,
                String(derivedKeys.length),
                ...derivedKeys,
                before,
                after,
                publish,
                'message_id',
                event,
            ]);
        const beforeDerived = await received();
        assert.equal(await transition('conflict', 'next', '1'), 0);
        assert.deepEqual(await received(), beforeDerived, 'failed CAS does not notify');
        assert.equal(await transition('', 'next', '1'), 1);
        assert.equal(await transition('', 'next', '1'), 2);
        const derivedAppends = await appended(derivedKeys[1], derivedKeys[2]);
        assert.equal(derivedAppends.length, 1);
        assert.deepEqual(
            await received(),
            [...beforeDerived, ...derivedAppends],
            'derived receipt retry does not notify'
        );
        await redis.send('DEL', [derivedKeys[3]]);
        assert.equal(await transition('next', 'silent', '0'), 1);
        assert.equal(await redis.send('GET', [derivedKeys[0]]), 'silent');
        const beforeLatest = await received();
        assert.deepEqual(
            beforeLatest,
            [...beforeDerived, ...derivedAppends],
            'state-only transition does not notify'
        );

        const latestSource = await Bun.file(
            'service/features/telemetry/latest/latest.processor.h'
        ).text();
        const latestLua = latestSource.match(/kUpdateLatestScript = R"lua\(([\s\S]*?)\)lua"/)![1];
        await subscribe(latestKeys[1]);
        await redis.send('HSET', [latestRuntime, 'device_id', latestDevice]);
        const updateLatest = () =>
            redis.send('EVAL', [
                latestLua,
                String(latestKeys.length),
                ...latestKeys,
                latestDevice,
                '1',
                'Modbus',
                now,
                now,
                'collector',
                '60000',
                '{"values":{}}',
            ]);
        assert.equal(await updateLatest(), 1);
        assert.equal(await updateLatest(), 1);
        assert.deepEqual(
            await received(),
            [...beforeLatest, { channel: latestKeys[1], entry: '1' }],
            'freshness signals only an actual earlier deadline wake'
        );
    } finally {
        await subscriber.unsubscribe().catch(() => {});
        subscriber.close();
        await redis.send('DEL', [
            ...keys,
            ...derivedKeys,
            ...latestKeys,
            latestRuntime,
            latestHash,
        ]);
    }
    console.log(
        'PASS durable fanout, replay, derived dedupe/CAS and freshness publish actual entry IDs atomically'
    );
} finally {
    unlock?.();
    if (blocking) await blocking;
    await db`DELETE FROM edge_node WHERE id IN (${node},${otherNode})`;
    await db`UPDATE device SET deleted_at=NOW() WHERE id=${slDevice}`;
    await db`UPDATE link SET deleted_at=NOW() WHERE id=${slLink}`;
    await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${slModel}`;
    await db`UPDATE device SET deleted_at=NOW() WHERE id=${device}`;
    await db`UPDATE link SET deleted_at=NOW() WHERE id=${link}`;
    await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
    await db.close();
    redis.close();
}
