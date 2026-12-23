import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';
import { appendTelemetry, fixturePartition, journal } from '../../fixtures/redis/telemetry.fixture';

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

function sampleFields(
    value: number | null,
    observedAt: number,
    messageId: string,
    deviceId = device,
    protocol = 'Modbus'
) {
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
        protocol,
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
        JSON.stringify({
            values: value === null ? {} : { [point]: { name: 'temperature', value } },
        }),
        'raw_payload_hex',
        '[]',
    ];
}

async function publish(
    value: number,
    observedAt: number,
    messageId = crypto.randomUUID(),
    protocol = 'Modbus'
) {
    const fields = sampleFields(value, observedAt, messageId, device, protocol);
    const ids = await appendTelemetry(redis, [fields]);
    await until(() => acknowledged(ids), `alert evaluation did not acknowledge ${messageId}`);
    assert.equal(
        (await db`SELECT alert_message_id FROM telemetry_state WHERE device_id=${device}`)[0]
            .alert_message_id,
        messageId
    );
    return { messageId, fields };
}

const alertStream = await fixturePartition(redis);

function sendAlertBatch(...samples: string[][]) {
    return appendTelemetry(redis, samples);
}

// A new TCP delivery can outlive the ingest deduplication key. It gets a new
// stream sequence but must not evaluate the same SL651 report a second time.
async function retransmit(samples: string[][]) {
    await redis.send(
        'DEL',
        samples.map((fields) => `${journal}:receipt:${fields[fields.indexOf('message_id') + 1]}`)
    );
    const ids = await sendAlertBatch(...samples);
    assert.equal(ids.length, samples.length);
    await until(() => acknowledged(ids), 'retransmitted samples were not acknowledged');
}

async function acknowledged(ids: string[]) {
    return (
        ((await redis.send('XRANGE', [alertStream, ids[0], ids[ids.length - 1]])) as unknown[])
            .length === 0
    );
}

async function checkBatchedAlertInputs() {
    const at = Date.now();
    const send = async (...samples: string[][]) => {
        const ids = await sendAlertBatch(...samples);
        await until(() => acknowledged(ids), 'alert input batch was not acknowledged');
    };
    const cursor = async (id: string) =>
        (
            await db`SELECT alert_message_id AS message_id, alert_data AS data,
                alert_previous_data AS previous_data, alert_sequence
                FROM telemetry_state WHERE device_id=${id} AND alert_message_id IS NOT NULL`
        )[0];
    const checkInput = async (message: string, current: number, previous?: number) => {
        const row = await cursor(peerDevice);
        assert.equal(row.message_id, message);
        assert.equal(row.data.values[point].value, current);
        if (previous === undefined) assert.deepEqual(row.previous_data, {});
        else assert.equal(row.previous_data.values[point].value, previous);
    };
    const inactive = crypto.randomUUID();
    const noRule = sampleFields(10, at, inactive, peerDevice);
    await send(noRule);
    await send(noRule);
    const [latest] = await db`SELECT points -> ${point}::text ->> 'id' AS record_id
        FROM telemetry_state WHERE device_id=${peerDevice}`;
    assert.equal(latest.record_id, inactive);
    assert.equal(await cursor(peerDevice), undefined);
    assert.equal(
        (
            await db`SELECT 1 FROM outbox_consumer_receipt WHERE consumer_name='alert' AND event_id=${inactive}`
        ).length,
        0
    );

    const condition = {
        type: 'rate_of_change',
        elementKey: point,
        changeRate: 50,
        changeDirection: 'rise',
    };
    const rate = await rule('batch-rate', condition, peerDevice);
    const statuses = async () =>
        (await db`SELECT status FROM alert_record WHERE rule_id=${rate}`)
            .map((row) => row.status)
            .sort();
    const baseline = crypto.randomUUID();
    await send(sampleFields(40, at + 1, baseline, peerDevice));
    await checkInput(baseline, 40);
    assert((await cursor(peerDevice)).alert_sequence);
    assert.equal(
        (
            await db`SELECT 1 FROM outbox_consumer_receipt WHERE consumer_name='alert' AND event_id=${baseline}`
        ).length,
        0,
        'ordinary collection created an alert receipt'
    );
    assert.deepEqual(await statuses(), [], 'the inactive sample must not trigger a rate alert');

    const extra = await rule(
        'batch-extra',
        { type: 'threshold', elementKey: point, operator: '>', value: 1000 },
        peerDevice
    );
    const firstRise = crypto.randomUUID();
    const [late, recovery] = [crypto.randomUUID(), crypto.randomUUID()].sort();
    const rise = crypto.randomUUID();
    const idle = crypto.randomUUID();
    const idleCursor = await cursor(device);
    // Adding another rule must not discard 40. Trigger at 80, recover at 85,
    // ignore the lower UUID at the same timestamp and trigger again at 140.
    const burst = [
        sampleFields(80, at + 2, firstRise, peerDevice, 'SL651'),
        sampleFields(60, at + 2, idle, device, 'SL651'),
        sampleFields(85, at + 3, recovery, peerDevice, 'SL651'),
        sampleFields(120, at + 3, late, peerDevice, 'SL651'),
        sampleFields(140, at + 4, rise, peerDevice, 'SL651'),
    ];
    await send(...burst);
    await retransmit(burst);
    await checkInput(rise, 140, 85);
    assert.deepEqual(
        await cursor(device),
        idleCursor,
        'unmatched device advanced in a mixed batch'
    );
    const receipts = await db`SELECT event_id FROM outbox_consumer_receipt
        WHERE consumer_name='alert' AND event_id IN (${firstRise},${recovery},${late},${rise},${idle})`;
    assert.deepEqual(
        new Set(receipts.map((row) => row.event_id)),
        new Set([firstRise, recovery, late, rise])
    );
    assert.deepEqual(await statuses(), ['active', 'resolved']);
    await send(sampleFields(145, at + 5, crypto.randomUUID(), peerDevice));
    assert.deepEqual(await statuses(), ['resolved', 'resolved']);
    await request('DELETE', `/v1/alerts/rules/${extra}`);

    const settings = {
        name: `${prefix}-batch-rate`,
        device_id: peerDevice,
        severity: 'warning',
        conditions: [condition],
        silence_duration: 0,
        recovery_condition: 'reverse',
        recovery_wait_seconds: 0,
    };
    await request('PUT', `/v1/alerts/rules/${rate}`, { ...settings, status: 'disabled' });
    const gap = crypto.randomUUID();
    const disabledCursor = await cursor(peerDevice);
    await send(sampleFields(10, at + 6, gap, peerDevice));
    assert.deepEqual(await cursor(peerDevice), disabledCursor);
    assert.equal(
        (
            await db`SELECT 1 FROM outbox_consumer_receipt WHERE consumer_name='alert' AND event_id=${gap}`
        ).length,
        0
    );
    await request('PUT', `/v1/alerts/rules/${rate}`, { ...settings, status: 'enabled' });
    const restarted = crypto.randomUUID();
    // Replayed receipts from before the gap must not repopulate the reset cursor.
    await retransmit(burst);
    assert.equal(await cursor(peerDevice), undefined);
    await send(sampleFields(300, at + 7, restarted, peerDevice));
    await checkInput(restarted, 300);
    assert.deepEqual(await statuses(), ['resolved', 'resolved']);
    await send(sampleFields(500, at + 8, crypto.randomUUID(), peerDevice));
    assert.deepEqual(await statuses(), ['active', 'resolved', 'resolved']);

    // A device restart also breaks continuity even if its rules stay enabled.
    await db.begin(async (sql) => {
        await sql`UPDATE device SET status='disabled' WHERE id=${peerDevice}`;
        await sql`UPDATE device SET status='enabled' WHERE id=${peerDevice}`;
    });
    const online = crypto.randomUUID();
    await send(sampleFields(900, at + 9, online, peerDevice));
    await checkInput(online, 900);
    assert.deepEqual(await statuses(), ['resolved', 'resolved', 'resolved']);
    await request('DELETE', `/v1/alerts/rules/${rate}`);
}

async function checkWaitAndLateDetail() {
    const condition = { type: 'threshold', elementKey: point, operator: '>', value: 50 };
    const id = await rule('wait', condition);
    await request('PUT', `/v1/alerts/rules/${id}`, {
        name: `${prefix}-wait`,
        device_id: device,
        severity: 'warning',
        conditions: [condition],
        silence_duration: 0,
        recovery_condition: 'reverse',
        recovery_wait_seconds: 60,
    });
    const at = Date.now();
    const baseline = await publish(10, at);
    const late = sampleFields(99, at - 1, crypto.randomUUID());
    const ids = await sendAlertBatch(late);
    await until(() => acknowledged(ids), 'late threshold sample was not processed');
    assert.equal(
        (await db`SELECT alert_message_id FROM telemetry_state WHERE device_id=${device}`)[0]
            .alert_message_id,
        baseline.messageId
    );
    const record = async () =>
        (await db`SELECT status, detail FROM alert_record WHERE rule_id=${id}`)[0];
    assert.equal((await record()).detail.values[point].value, 99);
    await publish(20, at + 1);
    assert.equal((await record()).status, 'active');
    const ageRecovery = () =>
        db`UPDATE alert_state SET recovery_started_at=now()-interval '61 seconds' WHERE rule_id=${id}`;
    await ageRecovery();
    await publish(70, at + 2);
    await publish(20, at + 3);
    assert.equal(
        (await record()).status,
        'active',
        'rematching must cancel the earlier recovery window'
    );
    await ageRecovery();
    await publish(15, at + 4);
    assert.equal((await record()).status, 'resolved');
    await request('DELETE', `/v1/alerts/rules/${id}`);
}

async function checkActivity(offline: string, originalMessage: string) {
    const activity = async (observedAt: number) => {
        const ids = await sendAlertBatch(
            sampleFields(null, observedAt, crypto.randomUUID(), device, 'SL651')
        );
        await until(() => acknowledged(ids), 'empty SL651 report was not processed');
        const [state] =
            await db`SELECT alert_message_id,alert_activity_at_ms,alert_data,alert_previous_data
            FROM telemetry_state WHERE device_id=${device}`;
        assert.equal(state.alert_message_id, originalMessage);
        assert.equal(Number(state.alert_activity_at_ms), observedAt);
        assert.equal(state.alert_data.values[point].value, 20);
        assert.equal(state.alert_previous_data.values[point].value, 20);
    };
    const at = Date.now();
    await activity(at);
    await activity(at + 500);
    assert.equal(
        (await db`SELECT status FROM alert_record WHERE rule_id=${offline}`)[0].status,
        'resolved'
    );
    await until(async () => {
        const [event] = await db`SELECT extract(epoch FROM triggered_at)*1000 AS at
            FROM alert_record WHERE rule_id=${offline} AND status='active'`;
        if (!event) return false;
        assert(Number(event.at) >= at + 1500, 'an old deadline fired after new activity');
        assert.equal(
            (await db`SELECT next_offline_at_ms FROM alert_state WHERE rule_id=${offline}`)[0]
                .next_offline_at_ms,
            null
        );
        return true;
    }, 'activity did not arm a new offline deadline');
}

async function checkAtomicAlertWave() {
    const group = 'ingest';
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
    const wave = [
        sampleFields(61, at, peerMessage, peerDevice, 'SL651'),
        sampleFields(61, at, message, device, 'SL651'),
    ];
    const fault = `reject_alert_${message.replaceAll('-', '')}`;
    await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected final alert rule failure'; END $$`);
    let ids: string[];
    try {
        await db.unsafe(`CREATE TRIGGER ${fault} BEFORE INSERT ON alert_state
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
            return Number(pending[0]?.[3]) >= 2;
        }, 'alert wave was not retried after a failure in the last rule');
        assert.equal(
            (
                await db`SELECT 1 FROM outbox_consumer_receipt WHERE consumer_name='alert' AND event_id IN (${message},${peerMessage})`
            ).length,
            0,
            'a partial rule batch committed the message receipt'
        );
        assert.equal(
            (
                await db`SELECT 1 FROM telemetry_state WHERE alert_message_id IN (${message},${peerMessage})`
            ).length,
            0,
            'a failed evaluation advanced the previous-value cursor'
        );
        assert.equal(
            (
                await db`SELECT 1 FROM alert_state s JOIN alert_rule r ON r.id=s.rule_id
            WHERE r.device_id IN (${device},${peerDevice}) AND r.deleted_at IS NULL`
            ).length,
            0
        );
        assert.equal(
            (await db`SELECT 1 FROM alert_record WHERE rule_id IN (${edges.first},${peerRule})`)
                .length,
            0
        );
        assert.equal(
            (
                await db`SELECT 1 FROM outbox_event WHERE aggregate_type='alert'
                    AND payload #>> '{data,alert,ruleId}' IN (${edges.first},${peerRule})`
            ).length,
            0
        );
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON alert_state`);
        await db.unsafe(`DROP FUNCTION ${fault}()`);
    }
    await until(() => acknowledged(ids), 'alert wave was not recovered after repairing its tail');
    assert.equal(
        (
            await db`SELECT 1 FROM outbox_consumer_receipt WHERE consumer_name='alert' AND event_id IN (${message},${peerMessage})`
        ).length,
        2
    );
    const [states] =
        await db`SELECT count(*)::int AS total, count(*) FILTER (WHERE s.matched)::int AS matched
        FROM alert_state s JOIN alert_rule r ON r.id=s.rule_id
        WHERE r.device_id=${device} AND r.deleted_at IS NULL`;
    assert.equal(states.total, 257);
    assert.equal(states.matched, 2);
    const records = await db`SELECT rule_id FROM alert_record
        WHERE rule_id IN (${edges.first},${edges.last},${peerRule}) AND status='active'`;
    assert.deepEqual(
        new Set(records.map((row) => row.rule_id)),
        new Set([edges.first, edges.last, peerRule])
    );

    // Replaying an already committed wave after resolution must not reopen it.
    const recovery = crypto.randomUUID();
    await publish(10, at + 1, recovery);
    await retransmit(wave);
    const resolved =
        await db`SELECT status FROM alert_record WHERE rule_id IN (${edges.first},${edges.last})`;
    assert.equal(resolved.length, 2);
    assert(resolved.every((row) => row.status === 'resolved'));

    // Three ordinary samples share one PEL delivery. The first two waves
    // commit trigger/recovery before the third fails; replaying those stream
    // IDs must not produce extra transitions, even after the alert recovered.
    const ordinary = [crypto.randomUUID(), crypto.randomUUID(), crypto.randomUUID()];
    await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected late wave failure'; END $$`);
    let retryIds: string[];
    try {
        await db.unsafe(`CREATE TRIGGER ${fault} BEFORE INSERT ON alert_record
            FOR EACH ROW WHEN (NEW.rule_id = '${edges.last}'::uuid AND
              NEW.detail #>> '{values,${point},value}' = '77') EXECUTE FUNCTION ${fault}()`);
        retryIds = await sendAlertBatch(
            sampleFields(65, at + 2, ordinary[0]),
            sampleFields(5, at + 3, ordinary[1]),
            sampleFields(77, at + 4, ordinary[2])
        );
        await until(async () => {
            const attempts = (await redis.send('XPENDING', [
                alertStream,
                group,
                retryIds[2],
                retryIds[2],
                '1',
            ])) as unknown[][];
            return Number(attempts[0]?.[3]) >= 2;
        }, 'ordinary alert inputs were not retried');
        const [cursor] = await db`SELECT alert_message_id, alert_previous_data
            FROM telemetry_state WHERE device_id=${device}`;
        assert.equal(cursor.alert_message_id, ordinary[1]);
        assert.equal(cursor.alert_previous_data.values[point].value, 65);
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON alert_record`);
        await db.unsafe(`DROP FUNCTION ${fault}()`);
    }
    await until(() => acknowledged(retryIds), 'ordinary alert waves did not recover');
    const outcomes = await db`SELECT status FROM alert_record WHERE rule_id=${edges.last}`;
    assert.deepEqual(outcomes.map((row) => row.status).sort(), ['active', 'resolved', 'resolved']);
    assert.equal(
        (
            await db`SELECT 1 FROM outbox_consumer_receipt WHERE consumer_name='alert' AND event_id IN ${db(ordinary)}`
        ).length,
        0
    );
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
    assert.equal((await db`SELECT id FROM alert_record WHERE device_id=${device}`).length, 0);
    const recordStream = await subscribe(`/v1/alerts/events?deviceId=${device}&status=active`);
    assert.equal((await snapshot(recordStream)).total, 0);
    const statsStream = recordStream;
    assert.equal((await snapshot(statsStream, 'stats')).total, 0);
    const triggered = await publish(61, timestamp + 10, crypto.randomUUID(), 'SL651');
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
        (await db`SELECT id FROM alert_record WHERE device_id=${device} AND status='active'`).map(
            (row) => row.id as string
        )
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
    const records = await db`SELECT rule_id,status FROM alert_record WHERE device_id=${device}`;
    assert.deepEqual(new Set(records.map((row) => row.rule_id)), new Set([threshold, rate, bit]));
    assert(records.every((row) => row.status === 'active'));
    await retransmit([triggered.fields]);
    assert.equal((await db`SELECT id FROM alert_record WHERE device_id=${device}`).length, 3);
    await publish(20, timestamp + 20);
    assert(
        (await db`SELECT status FROM alert_record WHERE device_id=${device}`).every(
            (row) => row.status === 'resolved'
        )
    );
    await until(async () => {
        const events = await db`SELECT id, event_type, payload #>> '{data,alert,id}' AS record_id,
                   payload #>> '{data,alert,status}' AS status, published_at
            FROM outbox_event WHERE aggregate_type='alert' AND aggregate_id=${device}
              AND event_type IN ('device.alert.triggered','device.alert.resolved')`;
        if (events.length !== 6 || events.some((event) => !event.published_at)) return false;
        assert.equal(new Set(events.map((event) => event.id)).size, 6);
        for (const id of activeIds) {
            const pair = events.filter((event) => event.record_id === id);
            assert(pair.every((event) => event.id !== id));
            assert.deepEqual(pair.map((event) => `${event.event_type}:${event.status}`).sort(), [
                'device.alert.resolved:resolved',
                'device.alert.triggered:active',
            ]);
        }
        return true;
    }, 'trigger and recovery did not publish distinct events linked to each alert');
    const unchanged = await publish(20, timestamp + 30);
    await until(
        async () =>
            (
                await db`SELECT points -> ${point}::text ->> 'id' AS record_id
                    FROM telemetry_state WHERE device_id=${device}`
            )[0]?.record_id === unchanged.messageId,
        'unchanged history input must still advance the latest read model'
    );
    assert.equal(
        Number(
            (await db`SELECT count(*) AS count FROM telemetry_frame WHERE device_id=${device}`)[0]
                .count
        ),
        3,
        'change storage must persist changed samples once and skip unchanged samples'
    );
    const latest =
        await db`SELECT points -> ${point}::text AS value FROM telemetry_state WHERE device_id=${device}`;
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
            (await db`SELECT id FROM alert_record WHERE rule_id=${offline} AND status='active'`)
                .length === 1,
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
    const template = (await db`SELECT id FROM alert_template WHERE name=${templateName}`)[0].id;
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
        await db`SELECT id FROM alert_record WHERE rule_id=${offline} AND status='active'`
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
        (await db`SELECT acknowledged_by FROM alert_record WHERE id=${offlineRecord.id}`)[0]
            .acknowledged_by,
        admin
    );
    await request('POST', `/v1/alerts/records/${offlineRecord.id}/ack`, undefined, 20002);
    await request('POST', '/v1/alerts/records/batch-ack', { ids: [offlineRecord.id] });
    const batchOffline = await rule('batch-offline', { type: 'offline', duration: 1 });
    await until(
        async () =>
            (
                await db`SELECT id FROM alert_record WHERE rule_id=${batchOffline} AND status='active'`
            ).length === 1,
        'batch acknowledgement fixture did not trigger'
    );
    const batchRecord = (
        await db`SELECT id FROM alert_record WHERE rule_id=${batchOffline} AND status='active'`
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
    await checkActivity(offline, unchanged.messageId);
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
    await checkWaitAndLateDetail();
    await checkAtomicAlertWave();
    console.log(
        'PASS alert HTTP/SSE: rules/templates CRUD, trigger and acknowledgement pushes, shared records/stats SSE, pagination, thresholds, recovery, rule activation baselines, atomic multi-device replay and change storage'
    );
} finally {
    for (const stream of streams) await stream.close();
    await db`UPDATE alert_rule SET deleted_at=NOW() WHERE device_id IN (${device},${peerDevice}) AND deleted_at IS NULL`;
    await db`UPDATE alert_template SET deleted_at=NOW() WHERE protocol_config_id=${model}`;
    await db`UPDATE device SET deleted_at=NOW() WHERE id IN (${device},${peerDevice})`;
    await db`UPDATE link SET deleted_at=NOW() WHERE id=${link}`;
    await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
    await db`DELETE FROM sys_user WHERE id=${deniedUser}`;
    await db.close();
    redis.close();
}
