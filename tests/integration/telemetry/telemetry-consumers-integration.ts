// Fault injection uses only the disposable local PostgreSQL/Redis fixture.
import assert from 'node:assert/strict';
import { databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';
import {
    appendTelemetry,
    journal,
    journalDrained,
    journalScript,
} from '../../fixtures/redis/telemetry.fixture';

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
    await appendTelemetry(redis, [fields]);
    await until(
        async () => !!(await redis.send('HGET', [`iot:v2:device:${device}:latest`, point])),
        'latest consumer was blocked by history persistence'
    );
    await until(
        async () =>
            (await db`SELECT 1 FROM alert_input_state WHERE device_id=${device}`).length === 1,
        'alert consumer was blocked by history persistence'
    );
    assert(Number(await redis.send('HGET', [journal, 'entries'])) >= 1);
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
    await appendTelemetry(redis, [fields]);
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
    const sample: Record<string, string> = {};
    for (let i = 0; i < fields.length; i += 2) sample[fields[i]] = fields[i + 1];
    // All stale samples have later observation times than the valid ones, so
    // admitting even one of them would overwrite the expected current value.
    const entries: string[][] = [];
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
        entries.push(Object.entries(report).flat());
    }
    await appendTelemetry(redis, entries);
    await until(() => journalDrained(redis), 'versioned telemetry was not drained');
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
        await appendTelemetry(redis, [report]);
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
    assert.equal(await redis.send('DEL', [`iot:derived:receipt:${stored}`]), 1);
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

    const root = `test:journal:${event}`;
    const prefix = sharedChannel(redisUrl, `${root}:`);
    const state = `${root}:state`,
        receipt = `${root}:receipt`;
    const legacy = `${root}:legacy`;
    const run = (keys: string[], ...args: string[]) =>
        redis.send('EVAL', [journalScript, String(keys.length), ...keys, ...args]);
    const command = (...args: string[]) => run([root], ...args);
    const claim = (group: string, reader = 'a') => command('claim', group, reader, '256', '8');
    const ack = (group: string, token: string) => command('ack', group, 'a', token, '0');
    const old = `${root}:p:1:0`,
        current = `${root}:p:2:0`;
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
        await redis.send('PUBLISH', [prefix + 'history:a', marker]);
        await ready;
        return [...notifications];
    };
    const transition = (before: string, after: string, output: boolean) =>
        run(
            [root, prefix, state, receipt],
            'append',
            before,
            after,
            ...(output ? ['0', '', 'normal', 'one'] : [])
        );
    const latestDevice = id();
    const latestRuntime = `iot:v2:runtime:device:${latestDevice}`;
    const latestHash = `iot:v2:device:${latestDevice}:latest`;
    const latestKeys = [`test:latest:${event}:deadlines`, `test:latest:${event}:wake-channel`];
    try {
        await subscribe(prefix + 'history:a');
        await redis.send('XADD', [legacy, '*', 'v', 'old']);
        await assert.rejects(run([root, legacy], 'init', 'history,latest', prefix));
        assert.equal(await redis.send('EXISTS', [root]), 0);
        await redis.send('DEL', [legacy]);
        await command('init', 'history,latest', prefix);
        assert.equal(await claim('history'), -1);
        for (let i = 0; i < 20; ++i) {
            assert.equal(await claim('history', `abandoned-${i}`), -1);
        }
        await command('init', 'history,latest', prefix);
        assert.deepEqual(await redis.send('ZRANGE', [`${root}:idle:history`, '0', '-1']), ['a']);
        await redis.send('SET', [old, 'wrong-type']);
        await assert.rejects(transition('', 'next', true));
        assert.equal(await redis.send('EXISTS', [state, receipt]), 0);
        await redis.send('DEL', [old]);
        assert.equal(await transition('wrong', 'next', true), 0);
        assert.deepEqual(await received(), []);
        assert.equal(await transition('', 'next', true), 1);
        assert.equal(await transition('', 'next', true), 2);
        assert.deepEqual(await received(), [{ channel: prefix + 'history:a', entry: 'work' }]);
        assert.equal(await redis.send('XLEN', [old]), 1);
        const [token, version] = (await claim('history')) as string[];
        assert.equal(version, '1');
        assert(Number(await claim('history', 'b')) > 0);
        await assert.rejects(command('resize', '1', '257'));
        assert.equal(await command('resize', '1', '64'), 2);
        await assert.rejects(command('resize', '2', '32'));
        await run([root, prefix], 'append', '', '', '0', receipt, 'raw', 'two');
        assert.equal(await redis.send('XLEN', [current]), 1);
        assert(Number(await claim('history', 'b')) > 0, 'new version passed a pending claim');
        const [latestToken] = (await claim('latest')) as string[];
        assert.equal(await ack('latest', latestToken), 1);
        assert.equal(await redis.send('XLEN', [old]), 1, 'slow group lost its pending record');
        const [nextLatest, newVersion] = (await claim('latest')) as string[];
        assert.equal(newVersion, '2');
        assert.equal(await ack('latest', nextLatest), 1);
        // Simulate a crashed owner's expired lease using the Redis deadline index.
        await redis.send('ZADD', [`${root}:ready:history:1`, '0', '0']);
        const [replacement, oldVersion] = (await claim('history', 'b')) as string[];
        assert.equal(oldVersion, '1');
        assert.equal(await ack('history', token), 0, 'late ACK removed the new owner’s work');
        assert.equal(await command('ack', 'history', 'b', replacement, '0'), 1);
        const [nextHistory, epoch, partition] = (await claim('history')) as [
            string,
            string,
            [string, [string, string[]][]],
        ];
        assert.equal(epoch, '2');
        assert.equal(partition[1][0][1][5], '1', 'raw replay was not marked history-only');
        assert.equal(await ack('history', nextHistory), 1);
        assert.equal(await redis.send('EXISTS', [old, old + ':meta']), 0);
        assert.deepEqual(
            await redis.send('HMGET', [root, 'entries', 'pending', 'bytes', 'replays']),
            ['0', '0', '0', '1']
        );
        // A failed transaction can span two partitions. On replay the healthy
        // partition must commit without waiting for the bad sample to succeed.
        await run(
            [root, prefix],
            'append',
            '',
            '',
            '0',
            '',
            'normal',
            'bad',
            '64',
            '',
            'normal',
            'ok'
        );
        const [both] = (await claim('history')) as string[];
        assert.equal(await command('retry', 'history', 'a', both, '0', '1'), 1);
        const [fast] = (await claim('latest')) as string[];
        await assert.rejects(command('ack', 'latest', 'a', fast, '0', '0'));
        assert.equal(await command('ack', 'latest', 'a', fast, '0', '1'), 1);
        assert.deepEqual(await redis.send('HMGET', [root, 'entries', 'bytes', 'pending']), [
            '2',
            '5',
            '2',
        ]);
        await redis.send('ZADD', [`${root}:ready:history:2`, '0', '0', '0', '1']);
        const [failed] = (await claim('history')) as string[];
        assert.equal(await command('retry', 'history', 'a', failed, '0'), 1);
        const [healthy] = (await claim('history', 'b')) as string[];
        assert.equal(await command('ack', 'history', 'b', healthy, '1'), 1);
        assert.equal(await redis.send('XLEN', [current]), 1);
        assert.equal(await redis.send('XLEN', [`${root}:p:2:1`]), 0);
        await redis.send('ZADD', [`${root}:ready:history:2`, '0', '0']);
        const [recovered] = (await claim('history')) as string[];
        assert.equal(await ack('history', recovered), 1);
        assert.deepEqual(await redis.send('HMGET', [root, 'entries', 'bytes', 'pending']), [
            '0',
            '0',
            '0',
        ]);
        assert.equal(await command('resize', '2', '1'), 3);
        await claim('history');
        await claim('latest');
        await redis.send('DEL', [receipt]);
        assert.equal(await transition('next', 'silent', false), 1);
        assert.equal(await redis.send('GET', [state]), 'silent');
        assert.equal(await redis.send('HGET', [root, 'entries']), '0');
        await redis.send('HSET', [root, 'bytes', '536870912']);
        await assert.rejects(run([root, prefix], 'append', '', '', '0', '', 'normal', 'rejected'));
        assert.equal(await redis.send('EXISTS', [`${root}:p:3:0`]), 0);
        const beforeLatest = await received();

        const latestSource = await Bun.file(
            'service/features/telemetry/latest/latest.entity.h'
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
                'collector',
                '60000',
                '',
                '[]',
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
            root,
            state,
            receipt,
            legacy,
            old,
            current,
            `${root}:p:2:1`,
            ...[old, current, `${root}:p:2:1`].map((key) => `${key}:meta`),
            ...['history', 'latest'].flatMap((group) =>
                [1, 2, 3].map((version) => `${root}:ready:${group}:${version}`)
            ),
            `${root}:idle:history`,
            `${root}:idle:latest`,
            ...latestKeys,
            latestRuntime,
            latestHash,
        ]);
    }
    console.log(
        'PASS partition resize barriers, takeover, retention, capacity, derived CAS and freshness'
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
