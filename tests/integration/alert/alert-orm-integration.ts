import assert from 'node:assert/strict';
import {
    apiBase,
    databaseUrl,
    publishFixtureEvent,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const deniedUser = crypto.randomUUID();
const [peerDevice, device] = [crypto.randomUUID(), crypto.randomUUID()].sort();
const link = crypto.randomUUID();
const model = crypto.randomUUID();
const point = crypto.randomUUID();
const prefix = `orm-alert-${crypto.randomUUID()}`;
const token = signAccessToken(admin, { username: 'admin' });

async function request(method: string, path: string, data?: unknown, code = 0) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    return reply.data;
}
async function subscribe(path: string) {
    const stream = await openSnapshotSubscription(path, token);
    streams.push(stream);
    return stream;
}
async function snapshot(stream: Awaited<ReturnType<typeof subscribe>>, eventName = 'records') {
    let event = await stream.next();
    while (event.event !== eventName && event.event !== 'error') event = await stream.next();
    assert.equal(event.event, eventName);
    assert.equal(JSON.parse(event.data).code, 0);
    return JSON.parse(event.data).data;
}

async function rule(suffix: string, condition: object, deviceId = device) {
    const name = `${prefix}-${suffix}`;
    await request('POST', '/v1/alerts/rules', {
        name,
        device_id: deviceId,
        severity: 'warning',
        conditions: [condition],
        silence_duration: 0,
        recovery_condition: 'reverse',
        recovery_wait_seconds: 0,
    });
    const rows = await db`SELECT id FROM alert_rule WHERE name=${name} AND device_id=${deviceId}`;
    assert.equal(rows.length, 1);
    return rows[0].id as string;
}

function sampleFields(value: number, observedAt: number, messageId: string, deviceId = device) {
    return [
        'acquisition_id',
        messageId,
        'raw_packet_ids',
        '[]',
        'message_id',
        messageId,
        'causation_id',
        messageId,
        'link_id',
        link,
        'device_id',
        deviceId,
        'device_code',
        deviceId === device ? '1' : '2',
        'protocol',
        'Modbus',
        'connection_id',
        deviceId,
        'occurred_at_ms',
        String(observedAt),
        'observed_at_ms',
        String(observedAt),
        'model_id',
        model,
        'storage_policy',
        'change',
        'source',
        'collector',
        'online_window_ms',
        '60000',
        'values_json',
        JSON.stringify({ values: { [point]: { name: 'temperature', value } } }),
        'raw_payload_hex',
        '[]',
    ];
}

async function publish(value: number, observedAt: number, messageId = crypto.randomUUID()) {
    const fields = sampleFields(value, observedAt, messageId);
    await publishFixtureEvent(redis, 'iot:v3:telemetry', fields, 'telemetry');
    await until(
        async () =>
            (await db`SELECT 1 FROM alert_evaluation_receipt WHERE message_id=${messageId}`)
                .length === 1,
        `alert evaluation did not acknowledge ${messageId}`
    );
    return { messageId, fields };
}

const alertStream = 'iot:v3:telemetry:alerts';

// Make the complete batch visible to the consumer at once, including replays.
async function sendAlertBatch(...samples: string[][]) {
    return (await redis.send('EVAL', [
        `local width=tonumber(ARGV[1])
         local ids={}
         for i=2,#ARGV,width do
             ids[#ids+1]=redis.call('XADD',KEYS[1],'*',unpack(ARGV,i,i+width-1))
         end
         redis.call('PUBLISH',KEYS[2],ids[#ids])
         return ids`,
        '2',
        alertStream,
        sharedChannel(redisUrl, `consumer:input:${alertStream}`),
        String(samples[0].length),
        ...samples.flat(),
    ])) as string[];
}

async function acknowledged(ids: string[]) {
    return (
        ((await redis.send('XRANGE', [alertStream, ids[0], ids[ids.length - 1]])) as unknown[])
            .length === 0
    );
}

async function checkBatchedAlertInputs() {
    const at = Date.now();
    const [low, late, high, next] = Array.from({ length: 4 }, () => crypto.randomUUID()).sort();
    const send = async (...samples: string[][]) => {
        const ids = await sendAlertBatch(...samples);
        await until(() => acknowledged(ids), 'alert input batch was not acknowledged');
    };
    const checkInput = async (id: string, message: string, current: number, previous: number) => {
        const [row] =
            await db`SELECT message_id, data, previous_data FROM alert_input_state WHERE device_id=${id}`;
        assert.equal(row.message_id, message);
        assert.equal(row.data.values[point].value, current);
        assert.equal(row.previous_data.values[point].value, previous);
    };
    const burst = [
        sampleFields(8, at - 1, crypto.randomUUID(), peerDevice),
        sampleFields(20, at, low, peerDevice),
        sampleFields(40, at, high, peerDevice),
        sampleFields(90, at, late, peerDevice),
        sampleFields(40, at, high, peerDevice),
        sampleFields(30, at - 2, crypto.randomUUID(), peerDevice),
    ];
    // Observe committed row changes, not just the final cursor: no intermediate
    // value should escape, and a full replay must not rewrite the row.
    const audit = `alert_writes_${peerDevice.replaceAll('-', '')}`;
    await db.unsafe(`CREATE TABLE ${audit}(message_id uuid NOT NULL)`);
    try {
        await db.unsafe(`CREATE FUNCTION ${audit}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN INSERT INTO ${audit} VALUES (NEW.message_id); RETURN NEW; END $$`);
        await db.unsafe(`CREATE TRIGGER ${audit} AFTER INSERT OR UPDATE ON alert_input_state
            FOR EACH ROW WHEN (NEW.device_id = '${peerDevice}'::uuid) EXECUTE FUNCTION ${audit}()`);
        await send(...burst);
        await send(...burst);
        await checkInput(peerDevice, high, 40, 20);
        const writes = await db.unsafe(`SELECT message_id FROM ${audit}`);
        assert.deepEqual(
            writes.map((row) => row.message_id),
            [high]
        );
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${audit} ON alert_input_state`);
        await db.unsafe(`DROP FUNCTION IF EXISTS ${audit}()`);
        await db.unsafe(`DROP TABLE ${audit}`);
    }

    // The first candidate lost to the stored cursor, so only the second
    // advanced it. The stored 40, not the late 90, is the real predecessor.
    const latest = sampleFields(80, at, next, peerDevice);
    await send(sampleFields(90, at, late, peerDevice), latest);
    await checkInput(peerDevice, next, 80, 40);
    assert.equal(
        (await db`SELECT 1 FROM alert_evaluation_receipt WHERE device_id=${peerDevice}`).length,
        0
    );

    const rate = await rule(
        'batch-rate',
        {
            type: 'rate_of_change',
            elementKey: point,
            changeRate: 50,
            changeDirection: 'rise',
        },
        peerDevice
    );
    const recovery = crypto.randomUUID();
    const rise = crypto.randomUUID();
    const idle = crypto.randomUUID();
    // On activation replay 40 -> 80, recover at 85 and trigger again at 140.
    // The other device still advances just once, with fresh in-batch history.
    await send(
        sampleFields(30, at - 2, crypto.randomUUID()),
        latest,
        sampleFields(60, at, crypto.randomUUID()),
        sampleFields(85, at + 1, recovery, peerDevice),
        sampleFields(50, at - 1, crypto.randomUUID()),
        sampleFields(140, at + 2, rise, peerDevice),
        sampleFields(80, at + 1, idle)
    );
    await checkInput(device, idle, 80, 60);
    await checkInput(peerDevice, rise, 140, 85);
    const receipts = await db`SELECT message_id FROM alert_evaluation_receipt
        WHERE message_id IN (${next},${recovery},${rise},${idle})`;
    assert.deepEqual(
        new Set(receipts.map((row) => row.message_id)),
        new Set([next, recovery, rise])
    );
    const records = await db`SELECT status FROM open_alert_record WHERE rule_id=${rate}`;
    assert.deepEqual(records.map((row) => row.status).sort(), ['active', 'resolved']);
    await request('DELETE', `/v1/alerts/rules/${rate}`);
}

async function checkAtomicAlertWave() {
    const group = 'iot-engine:telemetry-persistence:alerts';
    const peerMessage = crypto.randomUUID();
    const message = crypto.randomUUID();
    const at = Date.now();
    // One earlier device and 257 rules on the next one. Trigger only the
    // first and last rules so a failed tail could leak a real alert.
    const condition = { type: 'threshold', elementKey: point, operator: '>', value: 50 };
    const [edges] = await db`WITH numbered AS (
        SELECT id, row_number() OVER (ORDER BY id) AS n
        FROM (SELECT gen_random_uuid() AS id FROM generate_series(1,257)) ids
    ), inserted AS (
        INSERT INTO alert_rule(id,name,device_id,severity,conditions,silence_duration,recovery_wait_seconds,created_by)
        SELECT id, ${`${prefix}-wave-`}::text || n, ${device}, 'warning',
               jsonb_build_array(CASE WHEN n IN (1,257) THEN ${condition}::jsonb
                    ELSE ${{ ...condition, value: 1000 }}::jsonb END),
               0, 0, ${admin}
        FROM numbered RETURNING id
    ) SELECT (array_agg(id ORDER BY id))[1] AS first, (array_agg(id ORDER BY id))[257] AS last FROM inserted`;
    // The API refreshes the shared rule projection for both devices.
    const peerRule = await rule('peer', condition, peerDevice);
    const wave = [sampleFields(61, at, peerMessage, peerDevice), sampleFields(61, at, message)];
    const fault = `reject_alert_${message.replaceAll('-', '')}`;
    await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected final alert rule failure'; END $$`);
    let ids: string[];
    try {
        await db.unsafe(`CREATE TRIGGER ${fault} BEFORE INSERT ON alert_rule_state
            FOR EACH ROW WHEN (NEW.rule_id = '${edges.last}'::uuid) EXECUTE FUNCTION ${fault}()`);
        ids = await sendAlertBatch(...wave);
        await until(async () => {
            const pending = (await redis.send('XPENDING', [
                alertStream,
                group,
                ids[1],
                ids[1],
                '1',
            ])) as unknown[][];
            return Number(pending[0]?.[3]) >= 2 || (await acknowledged(ids));
        }, 'alert wave was not retried after a failure in the last rule');
        assert.equal(
            (await db`SELECT 1 FROM alert_evaluation_receipt WHERE message_id=${message}`).length,
            0,
            'a partial rule batch committed the message receipt'
        );
        assert.equal(
            (
                await db`SELECT 1 FROM alert_input_state WHERE device_id=${device} AND message_id=${message}`
            ).length,
            0,
            'a failed evaluation advanced the previous-value cursor'
        );
        assert.equal(
            (
                await db`SELECT 1 FROM alert_rule_state s JOIN alert_rule r ON r.id=s.rule_id
            WHERE r.device_id=${device} AND r.deleted_at IS NULL`
            ).length,
            0
        );
        assert.equal(
            (await db`SELECT 1 FROM open_alert_record WHERE rule_id=${edges.first}`).length,
            0
        );
        assert.equal(
            (await db`SELECT 1 FROM alert_event_outbox WHERE rule_id=${edges.first}`).length,
            0
        );
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON alert_rule_state`);
        await db.unsafe(`DROP FUNCTION ${fault}()`);
    }
    await until(() => acknowledged(ids), 'alert wave was not recovered after repairing its tail');
    assert.equal(
        (
            await db`SELECT 1 FROM alert_evaluation_receipt WHERE message_id IN (${message},${peerMessage})`
        ).length,
        2
    );
    const [states] =
        await db`SELECT count(*)::int AS total, count(*) FILTER (WHERE s.matched)::int AS matched
        FROM alert_rule_state s JOIN alert_rule r ON r.id=s.rule_id
        WHERE r.device_id=${device} AND r.deleted_at IS NULL`;
    assert.equal(states.total, 257);
    assert.equal(states.matched, 2);
    const records = await db`SELECT rule_id FROM open_alert_record
        WHERE rule_id IN (${edges.first},${edges.last},${peerRule}) AND status='active'`;
    assert.deepEqual(
        new Set(records.map((row) => row.rule_id)),
        new Set([edges.first, edges.last, peerRule])
    );

    // Replaying an already committed wave after resolution must not reopen it.
    const recovery = crypto.randomUUID();
    await publishFixtureEvent(redis, alertStream, sampleFields(10, at + 1, recovery));
    await until(
        async () =>
            (await db`SELECT 1 FROM alert_evaluation_receipt WHERE message_id=${recovery}`)
                .length === 1,
        'cross-batch recovery did not commit'
    );
    const replay = await sendAlertBatch(...wave);
    await until(() => acknowledged(replay), 'cross-batch replay was not acknowledged');
    const resolved =
        await db`SELECT status FROM open_alert_record WHERE rule_id IN (${edges.first},${edges.last})`;
    assert.equal(resolved.length, 2);
    assert(resolved.every((row) => row.status === 'resolved'));
    await db`UPDATE alert_rule SET deleted_at=NOW() WHERE device_id=${device} AND deleted_at IS NULL`;
    await request('DELETE', `/v1/alerts/rules/${peerRule}`);
}

try {
    await ensureAuthSession(db, admin);
    assert.equal((await fetch(`${apiBase}/v1/alerts/rules`)).status, 401);
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${deniedUser},${deniedUser},'unused-test-password')`;
    await ensureAuthSession(db, deniedUser);
    const deniedToken = signAccessToken(deniedUser, { username: deniedUser });
    for (const [method, path] of [
        ['GET', '/v1/alerts/rules'],
        ['GET', '/v1/alerts/events'],
        ['POST', '/v1/alerts/rules'],
        ['PUT', `/v1/alerts/rules/${device}`],
        ['DELETE', `/v1/alerts/rules/${device}`],
        ['POST', `/v1/alerts/records/${device}/ack`],
        ['POST', '/v1/alerts/records/batch-ack'],
        ['POST', '/v1/alerts/rules/apply-template'],
        ['POST', '/v1/alerts/templates'],
        ['PUT', `/v1/alerts/templates/${device}`],
    ]) {
        const denied = await fetch(apiBase + path, {
            method,
            headers: {
                Authorization: `Bearer ${deniedToken}`,
                Accept: path.endsWith('/events') ? 'text/event-stream' : 'application/json',
            },
            signal: AbortSignal.timeout(15000),
        });
        assert.equal(denied.status, 403, `${method} ${path}`);
        assert.equal((await denied.json()).code, 11007);
    }

    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${model},${prefix},'Modbus',${{ registers: [{ id: point, name: 'temperature', registerType: 'HOLDING_REGISTER', dataType: 'UINT16', address: 0, quantity: 1 }], storagePolicy: 'change' }}::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${link},${prefix},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55209,"targets":[]}'::jsonb,${admin},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${prefix},${link},${model},'{"device_code":"1","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    for (const conditions of [
        [],
        [{ type: 'unknown' }],
        [{ type: 'offline', duration: ' 1' }],
        [{ type: 'threshold', elementKey: point, operator: '>', value: '50 ' }],
        [{ type: 'rate_of_change', elementKey: point, changeRate: -1 }],
    ]) {
        await request(
            'POST',
            '/v1/alerts/rules',
            {
                name: `${prefix}-invalid`,
                device_id: device,
                conditions,
            },
            20001
        );
        await request(
            'POST',
            '/v1/alerts/templates',
            {
                name: `${prefix}-invalid`,
                protocol_config_id: model,
                conditions,
            },
            20001
        );
    }
    const threshold = await rule('threshold', {
        type: 'threshold',
        elementKey: point,
        operator: '>',
        value: 50,
        extra: { nested: [true] },
    });
    const rate = await rule('rate', {
        type: 'rate_of_change',
        elementKey: point,
        changeRate: '50',
        changeDirection: 'rise',
    });
    const bit = await rule('bit', {
        type: 'threshold',
        elementKey: point,
        operator: '==',
        value: '1',
        bitIndex: '0',
    });
    const timestamp = Date.now();
    await publish(10, timestamp);
    assert.equal((await db`SELECT id FROM open_alert_record WHERE device_id=${device}`).length, 0);
    const recordStream = await subscribe(`/v1/alerts/events?deviceId=${device}&status=active`);
    assert.equal((await snapshot(recordStream)).total, 0);
    const statsStream = recordStream;
    assert.equal((await snapshot(statsStream, 'stats')).total, 0);
    const triggered = await publish(61, timestamp + 10);
    let pushed = await snapshot(recordStream);
    while (pushed.total < 3) pushed = await snapshot(recordStream);
    assert.equal(pushed.total, 3);
    let pushedStats = await snapshot(statsStream, 'stats');
    while (pushedStats.total < 3) pushedStats = await snapshot(statsStream, 'stats');
    assert.equal(pushedStats.total, 3);
    await statsStream.close();
    const pageQuery = `deviceId=${device}&status=active&page=2&pageSize=1`;
    const pageStream = await subscribe(`/v1/alerts/events?${pageQuery}`);
    const secondPage = await snapshot(pageStream);
    const activeIds = new Set(
        (
            await db`SELECT id FROM open_alert_record WHERE device_id=${device} AND status='active'`
        ).map((row) => row.id as string)
    );
    assert.equal(secondPage.total, 3);
    assert.equal(secondPage.list.length, 1);
    assert(activeIds.has(secondPage.list[0].id));
    assert.equal(
        (await snapshot(pageStream, 'stats')).total,
        3,
        'global statistics must not inherit record pagination'
    );
    await pageStream.close();
    const records =
        await db`SELECT rule_id,status FROM open_alert_record WHERE device_id=${device}`;
    assert.deepEqual(new Set(records.map((row) => row.rule_id)), new Set([threshold, rate, bit]));
    assert(records.every((row) => row.status === 'active'));
    const replayId = String(
        await publishFixtureEvent(
            redis,
            'iot:v3:telemetry:alerts',
            triggered.fields,
            'telemetry-alerts'
        )
    );
    await until(
        async () =>
            (
                (await redis.send('XRANGE', [
                    'iot:v3:telemetry:alerts',
                    replayId,
                    replayId,
                ])) as unknown[]
            ).length === 0,
        'duplicate alert input was not acknowledged'
    );
    assert.equal((await db`SELECT id FROM open_alert_record WHERE device_id=${device}`).length, 3);
    await publish(20, timestamp + 20);
    assert(
        (await db`SELECT status FROM open_alert_record WHERE device_id=${device}`).every(
            (row) => row.status === 'resolved'
        )
    );
    const unchanged = await publish(20, timestamp + 30);
    await until(
        async () =>
            (
                await db`SELECT record_id FROM device_latest_value WHERE device_id=${device} AND element_id=${point}`
            )[0]?.record_id === unchanged.messageId,
        'unchanged history input must still advance the latest read model'
    );
    assert.equal(
        Number(
            (
                await db`SELECT count(*) AS count FROM device_data_acquisition WHERE device_id=${device}`
            )[0].count
        ),
        3,
        'change storage must persist changed samples once and skip unchanged samples'
    );
    const latest =
        await db`SELECT value FROM device_latest_value WHERE device_id=${device} AND element_id=${point}`;
    assert.equal(latest[0].value.value, 20);
    const listing = await request('GET', `/v1/alerts/rules?keyword=${prefix}`);
    assert.equal(listing.total, 3);
    assert.equal(listing.list.length, 3);
    assert.deepEqual(listing.list.find((row: { id: string }) => row.id === threshold).conditions, [
        { type: 'threshold', elementKey: point, operator: '>', value: 50 },
    ]);
    const recoveredStatsStream = await subscribe(`/v1/alerts/events?deviceId=${device}`);
    assert.equal(typeof (await snapshot(recoveredStatsStream, 'stats')).total, 'number');
    await recoveredStatsStream.close();
    const offline = await rule('offline', { type: 'offline', duration: '1' });
    await until(
        async () =>
            (
                await db`SELECT id FROM open_alert_record WHERE rule_id=${offline} AND status='active'`
            ).length === 1,
        'offline rule did not fire after its deadline'
    );
    const templateName = `${prefix}-template`;
    const templateConditions = [
        { type: 'threshold', elementKey: point, operator: '>', value: '100' },
        { type: 'rate_of_change', elementKey: point, changeRate: 5.5 },
        { type: 'offline', duration: 300 },
    ];
    await request('POST', '/v1/alerts/templates', {
        name: templateName,
        protocol_config_id: model,
        applicable_protocols: ['Modbus'],
        conditions: templateConditions.map((condition) => ({ ...condition, extra: 'ignored' })),
    });
    const template = (await db`SELECT id FROM alert_rule_template WHERE name=${templateName}`)[0]
        .id;
    const applied = await request('POST', '/v1/alerts/rules/apply-template', {
        template_id: template,
        device_ids: [device],
    });
    assert.equal(applied.success, 1);
    assert.equal(applied.total, 1);
    assert.equal(applied.createdIds.length, 1);
    assert.equal(
        (
            await request('POST', '/v1/alerts/rules/apply-template', {
                template_id: template,
                device_ids: [device],
            })
        ).success,
        0
    );
    const detail = await request('GET', `/v1/alerts/templates/${template}`);
    assert.equal(detail.name, templateName);
    assert.deepEqual(detail.conditions, templateConditions);
    assert.deepEqual(detail.applicable_protocols, ['Modbus']);
    assert.deepEqual(
        (await db`SELECT conditions FROM alert_rule WHERE id=${applied.createdIds[0]}`)[0]
            .conditions,
        templateConditions
    );
    const offlineRecord = (
        await db`SELECT id FROM open_alert_record WHERE rule_id=${offline} AND status='active'`
    )[0] as { id: string } | undefined;
    assert(offlineRecord);
    const ackStream = await subscribe(`/v1/alerts/events?deviceId=${device}&status=active`);
    assert(
        (await snapshot(ackStream)).list.some(
            (item: { id: string }) => item.id === offlineRecord.id
        )
    );
    await request('POST', `/v1/alerts/records/${offlineRecord.id}/ack`);
    assert(
        !(await snapshot(ackStream)).list.some(
            (item: { id: string }) => item.id === offlineRecord.id
        )
    );
    await ackStream.close();
    assert.equal(
        (await db`SELECT acknowledged_by FROM open_alert_record WHERE id=${offlineRecord.id}`)[0]
            .acknowledged_by,
        admin
    );
    await request('POST', `/v1/alerts/records/${offlineRecord.id}/ack`, undefined, 20002);
    await request('POST', '/v1/alerts/records/batch-ack', { ids: [offlineRecord.id] });
    const batchOffline = await rule('batch-offline', { type: 'offline', duration: 1 });
    await until(
        async () =>
            (
                await db`SELECT id FROM open_alert_record WHERE rule_id=${batchOffline} AND status='active'`
            ).length === 1,
        'batch acknowledgement fixture did not trigger'
    );
    const batchRecord = (
        await db`SELECT id FROM open_alert_record WHERE rule_id=${batchOffline} AND status='active'`
    )[0];
    const batchStream = await subscribe(`/v1/alerts/events?deviceId=${device}&status=active`);
    assert(
        (await snapshot(batchStream)).list.some(
            (item: { id: string }) => item.id === batchRecord.id
        )
    );
    const batchStatsStream = batchStream;
    const beforeBatch = await snapshot(batchStatsStream, 'stats');
    await request('POST', '/v1/alerts/records/batch-ack', { ids: [batchRecord.id] });
    assert(
        !(await snapshot(batchStream)).list.some(
            (item: { id: string }) => item.id === batchRecord.id
        )
    );
    const afterBatch = await snapshot(batchStatsStream, 'stats');
    assert.equal(afterBatch.acknowledged, beforeBatch.acknowledged + 1);
    await batchStream.close();
    await request('POST', '/v1/alerts/records/batch-ack', { ids: [] }, 20001);
    for (const query of ['page=0', 'pageSize=101'])
        await request('GET', `/v1/alerts/rules?${query}`, undefined, 10001);
    await request('GET', '/v1/alerts/rules?deviceId=invalid', undefined, 20001);
    const ruleName = `${prefix}-threshold-updated`;
    await request('PUT', `/v1/alerts/rules/${threshold}`, {
        name: ruleName,
        device_id: device,
        severity: 'info',
        conditions: [{ type: 'threshold', elementKey: point, operator: '>', value: '999' }],
        status: 'disabled',
    });
    assert(
        (await request('GET', `/v1/alerts/rules?keyword=${prefix}`)).list.some(
            (item: { id: string; name: string; status: string }) =>
                item.id === threshold && item.name === ruleName && item.status === 'disabled'
        )
    );
    await request('PUT', `/v1/alerts/templates/${template}`, {
        name: templateName,
        category: prefix,
        protocol_config_id: model,
        conditions: [{ type: 'offline', duration: 60 }],
    });
    assert.equal((await request('GET', `/v1/alerts/templates?category=${prefix}`)).total, 1);
    const updated = await request('GET', `/v1/alerts/templates/${template}`);
    assert.deepEqual(updated.conditions, [{ type: 'offline', duration: 60 }]);
    assert.deepEqual(updated.applicable_protocols, []);
    await request('DELETE', `/v1/alerts/templates/${template}`);
    await request('GET', `/v1/alerts/templates/${template}`, undefined, 20002);
    await request('DELETE', `/v1/alerts/rules/${threshold}`);
    await request('DELETE', '/v1/alerts/rules', {
        ids: [rate, bit, offline, batchOffline, ...applied.createdIds],
    });
    assert.equal((await request('GET', `/v1/alerts/rules?keyword=${prefix}`)).total, 0);
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${peerDevice},${`${prefix}-peer`},${link},${model},'{"device_code":"2","slave_id":2,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    await checkBatchedAlertInputs();
    await checkAtomicAlertWave();
    console.log(
        'PASS alert HTTP/SSE: rules/templates CRUD, trigger and acknowledgement pushes, shared records/stats SSE, pagination, thresholds, recovery, batched input history, atomic multi-device replay and change storage'
    );
} finally {
    for (const stream of streams) await stream.close();
    await db`UPDATE alert_rule SET deleted_at=NOW() WHERE device_id IN (${device},${peerDevice}) AND deleted_at IS NULL`;
    await db`UPDATE alert_rule_template SET deleted_at=NOW() WHERE protocol_config_id=${model}`;
    await db`UPDATE device SET deleted_at=NOW() WHERE id IN (${device},${peerDevice})`;
    await db`UPDATE link SET deleted_at=NOW() WHERE id=${link}`;
    await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
    await db`DELETE FROM sys_user WHERE id=${deniedUser}`;
    await db.close();
    redis.close();
}
