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
        await tx`LOCK TABLE telemetry_frame IN ACCESS EXCLUSIVE MODE`;
        locked();
        await release;
    });
    await acquired;
    await appendTelemetry(redis, [fields]);
    await until(
        async () => Number(await redis.send('HGET', [journal, 'pending'])) > 0,
        'history write did not retain its claim'
    );
    assert(Number(await redis.send('HGET', [journal, 'entries'])) >= 1);
    assert.equal(
        (await db`SELECT 1 FROM telemetry_state WHERE device_id=${device}`).length,
        0,
        'checkpoint became visible before the history commit'
    );
    console.log('PASS stalled persistence does not acknowledge or expose an incomplete batch');
    unlock();
    await blocking;
    blocking = undefined;
    await until(
        async () =>
            (await db`SELECT 1 FROM telemetry_frame WHERE device_id=${device}`).length === 1,
        'history consumer did not recover after lock release'
    );
    const [frame] = await db`SELECT model_id,points -> ${point}::text AS sample,
        extract(epoch FROM occurred_at)*1000 AS occurred_ms
        FROM telemetry_frame WHERE device_id=${device}`;
    assert.equal(frame.model_id, model);
    assert.equal(frame.sample.value_type, 'number');
    assert.equal(frame.sample.value, 42);
    assert.equal(frame.sample.quality, 'good');
    assert.equal(Math.round(Number(frame.occurred_ms)), Number(now));
    await appendTelemetry(redis, [fields]);
    await Bun.sleep(500);
    assert.equal(
        (await db`SELECT count(*)::int AS count FROM telemetry_frame WHERE device_id=${device}`)[0]
            .count,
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
    const [latest] =
        await db`SELECT points, alert_sequence FROM telemetry_state WHERE device_id=${device}`;
    assert.equal(latest.points[point].value, 2);
    assert.equal(latest.alert_sequence, '', 'a device without rules must not maintain alert state');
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
            (await db`SELECT 1 FROM telemetry_frame WHERE device_id=${slDevice}`).length === 1,
        'SL651 initial report did not persist'
    );
    const stored = (await db`SELECT id FROM telemetry_frame WHERE device_id=${slDevice}`)[0].id;
    assert.equal(stored, slReport, 'history identity must be the collector acquisition ID');
    await Promise.all(
        [5000, 10000].map((offset) =>
            publishSlReport(slReport, raw, now, String(Number(now) + offset))
        )
    );
    // Simulate receipt expiration: durable uniqueness must also survive Redis receipt loss.
    await Bun.sleep(500);
    assert.equal(await redis.send('DEL', [`${journal}:receipt:${stored}`]), 1);
    await publishSlReport(slReport, raw, now, String(Number(now) + 15000));
    // A later sample acts as a processing barrier and must remain a separate record.
    await publishSlReport(id(), raw, String(Number(now) + 60000), String(Number(now) + 60000));
    await until(
        async () =>
            (await db`SELECT 1 FROM telemetry_frame WHERE device_id=${slDevice}`).length >= 2,
        'SL651 next sample was incorrectly deduplicated'
    );
    await Bun.sleep(500);
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM telemetry_frame WHERE device_id=${slDevice}`
        )[0].count,
        2
    );
    console.log(
        'PASS SL651 retransmission, reconnect, receipt loss and distinct sample persistence'
    );

    const root = `test:journal:${event}`;
    const prefix = sharedChannel(redisUrl, `${root}:`);
    const receipt = `${root}:receipt:${event}`;
    const committed = prefix + 'committed';
    const revisions = ['alert', 'sync', 'delivery'].map((key) => `${root}:${key}`);
    const run = (keys: string[], ...args: string[]) =>
        redis.send('EVAL', [journalScript, String(keys.length), ...keys, ...args]);
    const command = (...args: string[]) => run([root], ...args);
    const append = (...records: string[]) => run([root, prefix], 'append', ...records);
    const read = (reader: string) => command('claim', 'ingest', reader, '256', '8');
    type Partition = [id: string, reset: number, rows: [id: string, data: string, raw: string][]];
    type Claim = [string, string, string[], Partition, ...Partition[]];
    const claim = async (reader: string, count = 256, parallel = 8, keys: string[] = []) => {
        const result = await run(
            [root, ...keys],
            'claim',
            'ingest',
            reader,
            String(count),
            String(parallel)
        );
        assert(Array.isArray(result), `expected work for ${reader}, received ${result}`);
        return result as Claim;
    };
    const ack = (reader: string, [token, , , ...parts]: Claim, payload = '') =>
        run(
            payload ? [root, committed] : [root],
            'ack',
            'ingest',
            reader,
            token,
            ...(payload ? [payload] : []),
            ...parts.map(([partition]) => partition)
        );
    const old = `${root}:p:1:0`,
        current = `${root}:p:2:0`,
        sibling = `${root}:p:2:1`;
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
        await redis.send('PUBLISH', [prefix + 'ingest:a', marker]);
        await ready;
        return [...notifications];
    };
    try {
        await subscribe(prefix + 'ingest:a');
        await subscribe(prefix + 'ingest:b');
        await subscribe(committed);
        await subscribe(`${committed}:local`);
        await assert.rejects(command('init', 'other', prefix));
        assert.equal(await command('init', 'ingest', prefix), 1);
        assert.equal(await read('a'), -1);
        for (let i = 0; i < 20; ++i) {
            assert.equal(await read(`abandoned-${i}`), -1);
        }
        await command('init', 'ingest', prefix);
        assert.deepEqual(await redis.send('ZRANGE', [`${root}:idle`, '0', '-1']), ['a']);
        // A watchdog claim without work must not move a behind a later waiter.
        assert.equal(await read('b'), -1);
        await redis.send('ZADD', [`${root}:idle`, '0', 'a', '1', 'b']);
        assert.equal(await read('a'), -1);

        // A bad later partition must not commit an earlier row or its receipt.
        await redis.send('SET', [old, 'wrong-type']);
        await assert.rejects(append('128', event, 'normal', 'one', '0', '', 'normal', 'bad'));
        assert.equal(await redis.send('EXISTS', [receipt, `${root}:p:1:1`]), 0);
        await redis.send('DEL', [old]);
        assert.deepEqual(await received(), []);
        assert.equal(await append('0', event, 'normal', 'one', '0', event, 'normal', 'dup'), 1);
        assert.equal(await append('0', event, 'normal', 'dup'), 1);
        assert.deepEqual(await received(), [{ channel: prefix + 'ingest:a', entry: 'work' }]);
        assert.equal(await redis.send('XLEN', [old]), 1);

        await redis.send('MSET', [revisions[0], 'A', revisions[2], 'D']);
        const original = await claim('a', 256, 8, revisions);
        assert.equal(original[1], '1');
        assert.deepEqual(original[2], ['A', '', 'D']);
        assert.deepEqual(original[3].slice(0, 2), ['0', 1]);
        const row = original[3][2][0];
        assert.deepEqual(row.slice(1), ['one', '0']);
        assert(Number(await read('b')) > 0, 'live lease was stolen');
        await assert.rejects(command('resize', '1', '257'));
        assert.equal(await command('resize', '1', '64'), 2);
        await assert.rejects(command('resize', '2', '32'));
        await append('0', event, 'raw', 'two');
        assert.equal(await redis.send('XLEN', [current]), 1);
        assert(Number(await read('b')) > 0, 'new version passed a pending claim');

        // Transfer a live PEL without any additional input. Neither a stale
        // lease nor a different worker may publish a commit notification.
        await redis.send('ZADD', [`${root}:ready:1`, '0', '0']);
        await redis.send('SET', [revisions[1], 'S']);
        const replacement = await claim('b', 256, 8, revisions);
        assert.equal(replacement[1], '1');
        assert.deepEqual(replacement[2], ['A', 'S', 'D']);
        assert.deepEqual(replacement[3], ['0', 1, [row]]);
        const pending = (await redis.send('XPENDING', [
            old,
            'ingest',
            '-',
            '+',
            '1',
        ])) as unknown[][];
        assert.equal(pending[0][0], row[0]);
        assert.equal(Number(pending[0][3]), 2);
        const beforeCommit = await received();
        assert.equal(await ack('a', original, 'remote:stale'), 0);
        assert.equal(await ack('a', replacement, 'remote:foreign'), 0);
        assert.equal(await redis.send('XLEN', [old]), 1);
        assert.equal(await ack('b', replacement, 'remote:committed'), 1);
        const remoteCommit = await received();
        assert.deepEqual(remoteCommit, [
            ...beforeCommit,
            { channel: committed, entry: 'remote:committed' },
        ]);
        const next = await claim('a');
        assert.equal(next[1], '2');
        assert.deepEqual(next[2], ['', '', '']);
        assert.deepEqual(next[3][2][0].slice(1), ['two', '1'], 'raw replay was dropped');
        assert.equal(await ack('a', next, 'local:delivered'), 1);
        assert.deepEqual(await received(), remoteCommit, 'a local-only commit was echoed');
        assert.equal(await redis.send('EXISTS', [old, old + ':meta']), 0);
        assert.deepEqual(
            await redis.send('HMGET', [root, 'entries', 'pending', 'bytes', 'replays']),
            ['0', '0', '0', '1']
        );

        // The last successful owner gets the wake even though b waited longer.
        assert.equal(await read('b'), -1);
        assert.equal(await read('a'), -1);
        const beforeWake = await received();
        await append('0', '', 'normal', 'first', '0', '', 'normal', 'tail');
        assert.deepEqual(await received(), [
            ...beforeWake,
            { channel: prefix + 'ingest:a', entry: 'work' },
        ]);
        const hot = await claim('a', 1);
        assert.equal(hot[3][1], 0, 'warm owner was needlessly reset');
        assert.equal(hot[3][2][0][1], 'first');
        await append('0', '', 'normal', 'live', '64', '', 'normal', 'cold');
        assert.equal(await ack('a', hot), 1);
        assert.deepEqual(await redis.send('HMGET', [root, 'entries', 'bytes', 'pending']), [
            '3',
            '12',
            '0',
        ]);
        const cold = await claim('a', 1, 1);
        assert.equal(cold[3][0], '1', 'a hot partition jumped ahead of older runnable work');
        assert.equal(await ack('a', cold), 1);

        // Age past the short affinity window. A new reader may take over,
        // but a retry with a smaller window must recover the entire PEL.
        await redis.send('ZADD', [`${root}:ready:2`, '0', '0']);
        const stolen = await claim('b');
        assert.equal(stolen[3][1], 1);
        assert.deepEqual(
            stolen[3][2].map(([, data]) => data),
            ['tail', 'live']
        );
        await append('0', '', 'normal', 'after');
        assert.equal(await command('retry', 'ingest', 'b', stolen[0], '0'), 1);
        await redis.send('ZADD', [`${root}:ready:2`, '0', '0']);
        const replay = await claim('b', 1);
        assert.deepEqual(replay[3], stolen[3]);
        assert.equal(await ack('b', replay), 1);
        const following = await claim('b');
        assert.equal(following[3][1], 0);
        assert.deepEqual(
            following[3][2].map(([, data]) => data),
            ['after']
        );
        assert.equal(await ack('b', following), 1);

        // A failed multi-partition transaction must not pin healthy siblings.
        await append('0', '', 'normal', 'bad', '64', '', 'normal', 'ok');
        const ready = `${root}:ready:2`;
        await redis.send('ZADD', [ready, '0', '0', '0', '1']);
        const both = await claim('a');
        assert.equal(both[3][1], 1);
        assert.equal(both[4][1], 0);
        await assert.rejects(command('ack', 'ingest', 'a', both[0], '0', '0'));
        assert.equal(await command('retry', 'ingest', 'a', both[0], '0', '1'), 1);
        assert.deepEqual(await redis.send('HMGET', [root, 'entries', 'bytes', 'pending']), [
            '2',
            '5',
            '2',
        ]);
        await redis.send('ZADD', [ready, '0', '0', '0', '1']);
        const failed = await claim('a');
        assert.equal(failed.length, 4);
        assert.equal(await command('retry', 'ingest', 'a', failed[0], '0'), 1);
        const healthy = await claim('b');
        assert.equal(healthy[3][0], '1');
        assert.equal(await ack('b', healthy), 1);
        assert.equal(await redis.send('XLEN', [current]), 1);
        assert.equal(await redis.send('XLEN', [sibling]), 0);
        await redis.send('ZADD', [ready, '0', '0']);
        assert.equal(await ack('a', await claim('a')), 1);
        assert.deepEqual(await redis.send('HMGET', [root, 'entries', 'bytes', 'pending']), [
            '0',
            '0',
            '0',
        ]);
        // A single successful claim can release multiple PELs, but it must
        // never send a separate live notification per partition.
        await append('0', '', 'normal', 'left', '64', '', 'normal', 'right');
        await redis.send('ZADD', [ready, '0', '0', '0', '1']);
        const combined = await claim('a');
        assert.deepEqual(combined[3].slice(0, 2), ['0', 0]);
        assert.deepEqual(combined[4].slice(0, 2), ['1', 1]);
        const beforeBatch = await received();
        assert.equal(await ack('a', combined, ':both'), 1);
        assert.deepEqual(await received(), [
            ...beforeBatch,
            { channel: committed, entry: ':both' },
        ]);
        for (const stream of [current, sibling]) {
            assert.equal(await redis.send('XLEN', [stream]), 0);
            const summary = (await redis.send('XPENDING', [stream, 'ingest'])) as unknown[];
            assert.equal(Number(summary[0]), 0);
        }
        // Put a's warm lane behind three stealable lanes (more than the
        // one-partition reader's old lookahead). Simulate elapsed Redis time
        // without a sleep. A busy reader should not flip all four caches,
        // but its own hot tail cannot keep jumping ahead of b's older work.
        const neighbors = ['64', '128', '192'].flatMap((slot) => [slot, '', 'normal', slot]);
        await append(...neighbors);
        await redis.send('ZADD', [ready, '0', '1', '0', '2', '0', '3']);
        assert.equal(await ack('b', await claim('b')), 1);
        await append(...neighbors, '0', '', 'normal', 'warm');
        await redis.send('HSET', [`${current}:meta`, 'turn', '0']);
        await redis.send('ZADD', [ready, '1', '1', '1', '2', '1', '3', '2', '0']);
        const warm = await claim('a', 1, 1);
        assert.deepEqual(warm[3].slice(0, 2), ['0', 0]);
        await append('0', '', 'normal', 'hot');
        assert.equal(await ack('a', warm), 1);
        const overdue = await claim('a', 1, 1);
        assert.deepEqual(overdue[3].slice(0, 2), ['1', 1]);
        assert.equal(await ack('a', overdue), 1);
        assert.equal(await ack('b', await claim('b', 2, 2)), 1);
        assert.equal(await ack('a', await claim('a')), 1);
        assert.equal(await command('resize', '2', '1'), 3);
        assert.equal(await read('a'), -1);
        assert.equal(await redis.send('EXISTS', [current, sibling]), 0);
        for (const [entries, bytes] of [
            ['0', '536870912'],
            ['262144', '0'],
        ]) {
            await redis.send('HSET', [root, 'entries', entries, 'bytes', bytes]);
            await assert.rejects(append('0', 'capacity', 'normal', 'rejected'));
            assert.equal(
                await redis.send('EXISTS', [`${root}:p:3:0`, `${root}:receipt:capacity`]),
                0
            );
        }
    } finally {
        await subscriber.unsubscribe().catch(() => {});
        subscriber.close();
        const streams = [
            old,
            `${root}:p:1:1`,
            current,
            sibling,
            `${root}:p:2:2`,
            `${root}:p:2:3`,
            `${root}:p:3:0`,
        ];
        await redis.send('DEL', [
            root,
            receipt,
            `${root}:receipt:capacity`,
            ...revisions,
            ...streams,
            ...streams.map((key) => `${key}:meta`),
            ...[1, 2, 3].map((version) => `${root}:ready:${version}`),
            `${root}:idle`,
        ]);
    }
    console.log('PASS ingest leases, affinity, resize barriers, replay, atomic ACK and capacity');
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
