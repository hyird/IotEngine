// Run against the disposable architecture fixture, never a deployed database.
import assert from 'node:assert/strict';
import { openTelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import {
    apiBase,
    collectorInstanceId,
    databaseUrl,
    publishFixtureEvent,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const base = apiBase;
const admin = ADMIN_USER_ID;
const id = () => crypto.randomUUID();
const link = id(),
    secondLink = id(),
    device = id(),
    secondDevice = id(),
    protocol = id(),
    point = id();
const route = `iot:v3:device:connection:${device}`;
const queue = `architecture-command:${id()}`;
const token = await issueAccessToken(db, admin, { username: 'admin' });
async function api(path: string, body?: unknown) {
    const response = await fetch(base + path, {
        method: body ? 'POST' : 'GET',
        headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
            Accept: 'text/event-stream',
        },
        body: body ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(10000),
    });
    if (response.headers.get('content-type')?.includes('text/event-stream')) {
        const reader = response.body!.getReader();
        const decoder = new TextDecoder();
        let pending = '';
        try {
            for (;;) {
                const chunk = await reader.read();
                if (chunk.done) throw new Error('SSE ended before first snapshot');
                pending += decoder.decode(chunk.value, { stream: true });
                if (!pending.includes('\n\n') && !pending.includes('\r\n\r\n')) continue;
                const data = pending.match(/^data: ?(.+)$/m);
                if (data) return { status: response.status, body: JSON.parse(data[1]) };
            }
        } finally {
            await reader.cancel();
        }
    }
    return { status: response.status, body: await response.json() };
}

try {
    const config = {
        registers: [
            {
                id: point,
                name: 'switch',
                registerType: 'COIL',
                dataType: 'BOOL',
                address: 0,
                quantity: 1,
                writable: true,
            },
        ],
        readInterval: 60,
        storagePolicy: 'report',
    };
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${protocol},${protocol},'Modbus',${config}::jsonb,${admin})`;
    for (const item of [link, secondLink])
        await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution)
            VALUES(${item},${item},'Modbus','{"transport":"tcp","mode":"TCP Client","targets":[{"id":"00000000-0000-7000-8000-000000000099","ip":"127.0.0.1","port":1,"status":"disabled"}]}'::jsonb,${admin},'collector')`;
    for (const [item, owner] of [
        [device, link],
        [secondDevice, secondLink],
    ])
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
            VALUES(${item},${item},${owner},${protocol},'{"device_code":"0000000001","modbus_mode":"TCP","remote_control":true}'::jsonb,${admin})`;
    let duplicateBlocked = false;
    try {
        const duplicate = id();
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
            VALUES(${duplicate},${duplicate},${link},${protocol},'{"device_code":"0000000001"}'::jsonb,${admin})`;
    } catch (error) {
        duplicateBlocked = (error as { errno: string }).errno === '23505';
    }
    assert(duplicateBlocked, 'same-link station/address duplicate must be rejected');
    console.log('PASS same address across links; duplicate on same link rejected');

    // A crashed process can leave an unexpired route and the last online sample behind.
    const telemetry = await openTelemetrySource(db);
    try {
        await telemetry.attach(device);
        await telemetry.report([{ device, values: { [point]: true } }]);
    } finally {
        await telemetry.close();
    }
    const instance = await collectorInstanceId(redis);
    const worker = await redis.send('HGET', [
        `iot:runtime:collector:${instance}:0`,
        'worker_instance_id',
    ]);
    assert(typeof worker === 'string' && worker.length > 0);
    await redis.send('HSET', [
        route,
        'device_id',
        device,
        'link_id',
        link,
        'instance_id',
        id(),
        'worker_id',
        '0',
        'worker_instance_id',
        worker,
        'connection_id',
        'isolated-test-connection',
        'session_epoch',
        '1',
    ]);
    await redis.send('PEXPIRE', [route, '120000']);
    const request = { idempotency_key: id(), elements: [{ elementId: point, value: '1' }] };
    const gatewayRow = async () => {
        const snapshot = await api(`/v1/modbus-server/events?deviceIds=${device}`);
        assert.equal(snapshot.status, 200, JSON.stringify(snapshot));
        const row = snapshot.body.data.list[0];
        assert.equal(row.id, device);
        return row;
    };
    const detail = await api(`/v1/devices/${device}`);
    assert.equal(detail.status, 200, JSON.stringify(detail));
    assert.equal(detail.body.data.connected, false);
    assert.equal(detail.body.data.connectionState, 'disconnected');
    assert.equal(
        detail.body.data.runtimeState,
        'online',
        'fresh telemetry is independent of routing'
    );
    const stale = await gatewayRow();
    assert.equal(stale.connected, false);
    assert.equal(stale.runtimeState, 'offline');
    assert.equal(stale.runtimeReason, 'no_connection');
    assert.deepEqual(stale.elements, detail.body.data.elements);
    assert.equal(stale.elements[0].id, point);
    assert.equal(stale.elements[0].value, '1');
    const rejected = await api(`/v1/devices/${device}/commands`, request);
    assert.equal(rejected.status, 409, JSON.stringify(rejected));
    assert.equal(rejected.body.code, 24003);
    // This fixture runs only slot zero, even though higher slots are configurable.
    await redis.send('HSET', [route, 'instance_id', instance, 'worker_id', '1']);
    assert.equal((await gatewayRow()).connected, false, 'out-of-range Collector slot was live');
    const invalid = await api(`/v1/devices/${device}/commands`, request);
    assert.equal(invalid.status, 409, JSON.stringify(invalid));
    assert.equal(invalid.body.code, 24003);
    assert.equal((await db`SELECT id FROM command_request WHERE device_id=${device}`).length, 0);
    await redis.send('HSET', [route, 'worker_id', '0']);
    const recovered = await gatewayRow();
    assert.equal(recovered.connected, true);
    assert.equal(recovered.runtimeState, 'online');
    assert.equal(recovered.connectionState, 'connected');
    assert.deepEqual(recovered.elements, stale.elements);
    console.log('PASS stale process and invalid Collector slot rejected; local route restored');
    const responses = await Promise.all(
        Array.from({ length: 8 }, () => api(`/v1/devices/${device}/commands`, request))
    );
    assert(
        responses.every((response) => response.status === 200),
        JSON.stringify(responses)
    );
    const routedId = responses[0].body.data.command_ids[0];
    assert(responses.every((response) => response.body.data.command_ids[0] === routedId));
    const count =
        await db`SELECT count(*)::int AS count FROM command_operation WHERE device_id=${device}`;
    assert.equal(count[0].count, 1);
    const conflict = await api(`/v1/devices/${device}/commands`, {
        ...request,
        elements: [{ elementId: point, value: '0' }],
    });
    assert.equal(conflict.status, 409, JSON.stringify(conflict));
    const missing = await api(`/v1/devices/${device}/commands`, { elements: request.elements });
    assert.equal(missing.status, 400);
    // The real Collector must see the command once, but has no matching socket.
    await until(
        async () =>
            (
                await db`SELECT 1 FROM command_operation WHERE id=${routedId}
                AND status='REJECTED' AND reason='stale_session_epoch'`
            ).length === 1,
        'local Collector did not reject a command for a missing session'
    );
    const deadLetters = `iot:channel:dead-letter:worker:${instance}:0`;
    const failures = (await redis.send('XRANGE', [deadLetters, '-', '+'])) as [string, string[]][];
    const rejectedTasks = failures.filter(
        ([, fields]) => fields[fields.indexOf('message_id') + 1] === routedId
    );
    assert.equal(rejectedTasks.length, 1, 'request replay must not enqueue twice');
    const [entry, task] = rejectedTasks[0];
    await redis.send('XDEL', [deadLetters, entry]);
    assert.equal(task[task.indexOf('connection_id') + 1], 'isolated-test-connection');
    assert.equal(task[task.indexOf('session_epoch') + 1], '1');
    console.log(
        'PASS concurrent HTTP idempotency, local session rejection, payload conflict and missing key'
    );

    // Replay the durable payload with a fresh ID in a private stream. No real
    // Collector can consume it before the timeout and late-result assertions.
    const commandId = id();
    const replayRequest = id();
    await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload)
        SELECT ${replayRequest},actor,${id()},device_id,payload FROM command_request
        WHERE id=(SELECT request_id FROM command_operation WHERE id=${routedId})`;
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            elements,queue_key,queue_kind,payload,max_length,deadline)
        SELECT ${commandId},${replayRequest},0,device_id,device_code,protocol,'ACCEPTED',
            elements,${queue},queue_kind,replace(payload::text,${routedId},${commandId})::jsonb,max_length,deadline
        FROM command_operation WHERE id=${routedId}`;
    await redis.send('PUBLISH', [sharedChannel(redisUrl, 'wake:command-dispatch'), '1']);
    const commandStatus = async () =>
        (await db`SELECT status::text AS status FROM command_operation WHERE id=${commandId}`)[0]
            ?.status;
    await until(
        async () => (await commandStatus()) === 'AWAITING_RESULT',
        'durable dispatcher did not publish'
    );
    await assert.rejects(
        async () => {
            await db`UPDATE command_operation SET device_id=${secondDevice} WHERE id=${commandId}`;
        },
        { errno: '23503' },
        'an operation must belong to the device of its request'
    );
    await assert.rejects(
        async () => {
            await db`UPDATE command_request SET device_id=${secondDevice}
                WHERE id=(SELECT request_id FROM command_operation WHERE id=${commandId})`;
        },
        { errno: '23503' },
        'a request cannot move its operations to another device'
    );
    await assert.rejects(
        async () => {
            await db`UPDATE command_operation SET completed_at=now() WHERE id=${commandId}`;
        },
        { errno: '23514' },
        'an in-flight command cannot disappear from expiry processing'
    );
    const tasks = (await redis.send('XRANGE', [queue, '-', '+'])) as [string, string[]][];
    assert.equal(tasks.length, 1, 'pending operation must dispatch once');
    const fields = tasks[0][1];
    assert.equal(fields[fields.indexOf('message_id') + 1], commandId);
    const createdAt = Number(fields[fields.indexOf('created_at_ms') + 1]);
    assert(Number.isSafeInteger(createdAt) && createdAt > 0);
    const [delivery] =
        await db`SELECT extract(epoch FROM deadline) * 1000 = ${createdAt + 60_000}::bigint AS aligned,
            claimed_at IS NOT NULL AND dispatched_at IS NOT NULL AND sent_at IS NULL AS published
        FROM command_operation WHERE id=${commandId}`;
    assert.equal(delivery.published, true);
    const snapshot = await api(`/v1/modbus-server/commands/events?commandIds=${commandId}`);
    const [visible] = snapshot.body.data.statuses;
    assert.equal(visible.command_id, commandId);
    assert.equal(visible.status, 'AWAITING_RESULT');
    for (const field of [
        'payload',
        'queue_key',
        'queue_kind',
        'node_id',
        'max_length',
        'deadline',
        'claimed_at',
        'dispatched_at',
        'sent_at',
    ])
        assert(!Object.hasOwn(visible, field), `command status leaked ${field}`);
    assert.equal(
        delivery.aligned,
        true,
        'database and Collector must expire at the same millisecond'
    );
    // Arm a future deadline once, then perform only reads. Expiry must wake the
    // result worker without another database mutation or result notification.
    await db`UPDATE command_operation SET deadline=clock_timestamp()+INTERVAL '2 seconds' WHERE id=${commandId}`;
    await publishFixtureEvent(
        redis,
        'iot:v3:command-result',
        ['message_id', id()],
        'command-result'
    );
    await Bun.sleep(500);
    assert.equal(await commandStatus(), 'AWAITING_RESULT');
    await until(
        async () => (await commandStatus()) === 'UNKNOWN',
        'natural deadline expiry without a new notification must become UNKNOWN'
    );
    const result = [
        'command_id',
        commandId,
        'device_id',
        device,
        'device_code',
        '0000000001',
        'success',
        '1',
        'result_state',
        'SUCCEEDED',
        'actual_value_count',
        '0',
        'message_id',
        id(),
    ];
    await publishFixtureEvent(redis, 'iot:v3:command-result', result, 'command-result');
    await until(
        async () => (await commandStatus()) === 'SUCCEEDED',
        'late confirmed result must resolve UNKNOWN'
    );
    const results = 'iot:v3:command-result';
    const waitForAck = (entry: string) =>
        until(async () => {
            const entries = (await redis.send('XRANGE', [results, entry, entry])) as unknown[];
            return entries.length === 0;
        }, 'result worker did not acknowledge the batch');
    const duplicate = await publishFixtureEvent(redis, results, result, 'command-result');
    await waitForAck(String(duplicate));
    const events = await db`SELECT count(*)::int AS count FROM outbox_event
        WHERE event_type='device.command.updated' AND payload->'data'->>'commandId'=${commandId}
        AND payload->'data'->>'status'='SUCCEEDED'`;
    assert.equal(events[0].count, 1, 'duplicate result emitted duplicate completed event');
    assert.equal(await commandStatus(), 'SUCCEEDED');
    console.log(
        'PASS durable dispatch, timeout ambiguity, late confirmation, duplicate result, DB status authority'
    );

    const expiryRequest = id(),
        locked = id(),
        unsent = id();
    await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload)
        VALUES(${expiryRequest},${admin},${id()},${device},'[]'::jsonb)`;
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            queue_key,queue_kind,payload,max_length,claimed_at,deadline)
        VALUES(${locked},${expiryRequest},0,${device},'0000000001','Modbus','DISPATCHING',
            ${queue},'stream','["field","locked"]'::jsonb,100,now(),now())`;
    const expiredAs = async (operation: string, status: string, reason: string) =>
        (
            await db`SELECT 1 FROM command_operation WHERE id=${operation} AND status=${status}
            AND reason=${reason} AND completed_at IS NOT NULL`
        ).length === 1;
    await db.begin(async (tx) => {
        const [held] =
            await tx`SELECT status FROM command_operation WHERE id=${locked} FOR NO KEY UPDATE`;
        assert.equal(held.status, 'DISPATCHING');
        await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
                queue_key,queue_kind,payload,max_length,deadline)
            VALUES(${unsent},${expiryRequest},1,${device},'0000000001','Modbus','ACCEPTED',
                ${queue},'stream','["field","unsent"]'::jsonb,100,now())`;
        await redis.send('PUBLISH', [sharedChannel(redisUrl, 'wake:command-dispatch'), '1']);
        await until(
            () => expiredAs(unsent, 'REJECTED', 'dispatch_deadline_expired'),
            'a locked command must not block expiry of another unclaimed command'
        );
    });
    await until(
        () => expiredAs(locked, 'UNKNOWN', 'result_not_confirmed'),
        'a skipped command must be reconsidered after the lock is released'
    );
    assert.equal(
        Number(await redis.send('XLEN', [queue])),
        1,
        'expired commands must not dispatch'
    );
    assert.equal(await commandStatus(), 'SUCCEEDED', 'expiry must not reopen a completed command');

    const failed = id(),
        recoveredCommand = id(),
        ambiguous = id(),
        priorUnknown = id(),
        accepted = id();
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,completed_at)
        VALUES(${failed},${expiryRequest},2,${device},'0000000001','Modbus','DISPATCHING',NULL),
              (${recoveredCommand},${expiryRequest},3,${device},'0000000001','Modbus','AWAITING_RESULT',NULL),
              (${ambiguous},${expiryRequest},4,${device},'0000000001','Modbus','AWAITING_RESULT',NULL),
              (${priorUnknown},${expiryRequest},5,${device},'0000000001','Modbus','UNKNOWN',now()),
              (${accepted},${expiryRequest},6,${device},'0000000001','Modbus','ACCEPTED',NULL)`;
    const receipt = (
        command: string,
        state: string,
        success: boolean,
        reason: string,
        owner: string = device
    ) =>
        JSON.stringify([
            'message_id',
            id(),
            'command_id',
            command,
            'device_id',
            owner,
            'result_state',
            state,
            'success',
            success ? '1' : '0',
            'reason',
            reason,
            'actual_value_count',
            '1',
            'actual_value_0_element_id',
            point,
            'actual_value_0_value',
            reason,
        ]);
    // Append atomically so all competing results are visible to the same group read.
    const last = await redis.send('EVAL', [
        `local last
         for _, fields in ipairs(ARGV) do
             last=redis.call('XADD',KEYS[1],'*',unpack(cjson.decode(fields)))
             redis.call('PUBLISH',KEYS[2],last)
         end
         redis.call('PUBLISH',KEYS[3],'1')
         return last`,
        '3',
        results,
        sharedChannel(redisUrl, `consumer:input:${results}`),
        sharedChannel(redisUrl, 'wake:command-dispatch'),
        receipt(recoveredCommand, 'SUCCEEDED', true, 'wrong device', secondDevice),
        receipt(failed, 'FAILED', false, 'first failure'),
        receipt(recoveredCommand, 'UNKNOWN', false, 'lost ack'),
        receipt(ambiguous, 'UNKNOWN', false, 'still unknown'),
        receipt(priorUnknown, 'REJECTED', false, 'not authoritative'),
        receipt(failed.toUpperCase(), 'SUCCEEDED', true, 'cannot override failure'),
        receipt(
            recoveredCommand.toUpperCase(),
            'SUCCEEDED',
            true,
            'confirmed',
            device.toUpperCase()
        ),
        receipt(recoveredCommand, 'SUCCEEDED', true, 'later confirmation'),
        receipt(ambiguous, 'SUCCEEDED', false, 'unverified'),
        receipt(ambiguous, 'FAILED', false, 'later failure'),
        receipt(priorUnknown, 'SUCCEEDED', true, 'resolved'),
        receipt(accepted, 'SUCCEEDED', true, 'not dispatched'),
        receipt(commandId, 'FAILED', false, 'already complete'),
    ]);
    await waitForAck(String(last));
    const expected = [
        [failed, 'FAILED', 'first failure'],
        [recoveredCommand, 'SUCCEEDED', 'confirmed'],
        [ambiguous, 'UNKNOWN', 'still unknown'],
        [priorUnknown, 'SUCCEEDED', 'resolved'],
    ];
    type Outcome = { id: string; status: string; reason: string; value: string };
    const outcomes: Outcome[] =
        await db`SELECT id, status, reason, actual_values->0->>'value' AS value
        FROM command_operation WHERE request_id=${expiryRequest} AND ordinal>=2
        AND completed_at IS NOT NULL ORDER BY ordinal`;
    const snapshots: Outcome[] = await db`SELECT payload->'data'->>'commandId' AS id,
        payload->'data'->>'status' AS status, payload->'data'->>'reason' AS reason,
        payload->'data'->'actualValues'->0->>'value' AS value FROM outbox_event
        WHERE aggregate_id=${device} AND event_type='device.command.updated'
        AND payload->'data'->>'commandId' IN (${failed},${recoveredCommand},${ambiguous},${priorUnknown},${accepted})
        ORDER BY outbox_event.id`;
    for (const rows of [outcomes, snapshots]) {
        assert.deepEqual(
            rows.map((row) => [row.id, row.status, row.reason, row.value]),
            expected.map(([operation, status, reason]) => [operation, status, reason, reason])
        );
    }
    assert.equal(await commandStatus(), 'SUCCEEDED');
    console.log(
        'PASS matching first receipt, confirmed late success and one ordered final event per command'
    );

    // A skipped, still-dispatchable command must be retried before its deadline
    // even when releasing its row lock does not publish a second notification.
    const marker = id();
    await assert.rejects(
        async () => {
            await db`UPDATE command_operation SET deadline=now() WHERE id=${accepted}`;
        },
        { errno: '23514' },
        'incomplete delivery data must not make an operation dispatchable'
    );
    const [pending] = await db`UPDATE command_operation SET queue_key=${queue},queue_kind='stream',
        payload='["field","pending"]'::jsonb,max_length=100,deadline=now()+interval '1 minute'
        WHERE id=${accepted} RETURNING status`;
    assert.equal(pending.status, 'ACCEPTED', 'a status-only operation must not be dispatched');
    await db.begin(async (tx) => {
        const [held] =
            await tx`SELECT status FROM command_operation WHERE id=${accepted} FOR NO KEY UPDATE`;
        assert.equal(held.status, 'ACCEPTED');
        await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
                queue_key,queue_kind,payload,max_length,deadline)
            VALUES(${marker},${expiryRequest},7,${device},'0000000001','Modbus','ACCEPTED',
                ${queue},'stream','["field","expired"]'::jsonb,100,now())`;
        await redis.send('PUBLISH', [sharedChannel(redisUrl, 'wake:command-dispatch'), '1']);
        await until(
            () => expiredAs(marker, 'REJECTED', 'dispatch_deadline_expired'),
            'dispatch did not reach the expiry phase while the pending row was locked'
        );
    });
    await until(
        async () =>
            (
                await db`SELECT 1 FROM command_operation WHERE id=${accepted} AND status='AWAITING_RESULT'`
            ).length === 1,
        'skipped pending command was left waiting for its deadline'
    );
    assert.equal(
        Number(await redis.send('XLEN', [queue])),
        2,
        'pending command must dispatch once'
    );

    const source = await Bun.file('service/features/command/command.entity.h').text();
    const script = source.match(/kPendingBatchDispatchScript = R"lua\(([\s\S]*?)\)lua"/)![1];
    const capacityQueue = `architecture-capacity:${id()}`;
    const inputChannel = sharedChannel(redisUrl, `consumer:input:${capacityQueue}`);
    const capacitySubscriber = new Bun.RedisClient(redisUrl);
    const inputs: string[] = [];
    const barriers = new Map<string, () => void>();
    const receivedInputs = async () => {
        const marker = `barrier:${id()}`;
        const ready = new Promise<void>((resolve, reject) => {
            const timer = setTimeout(
                () => reject(new Error('command input barrier timed out')),
                5000
            );
            barriers.set(marker, () => {
                clearTimeout(timer);
                resolve();
            });
        });
        await redis.send('PUBLISH', [inputChannel, marker]);
        await ready;
        return [...inputs];
    };
    try {
        assert.equal(
            await capacitySubscriber.subscribe(inputChannel, (entry) => {
                const barrier = barriers.get(entry);
                if (barrier) {
                    barriers.delete(entry);
                    barrier();
                } else {
                    inputs.push(entry);
                }
            }),
            1
        );
        assert.equal(
            await redis.send('EVAL', [
                script,
                '2',
                capacityQueue,
                inputChannel,
                'list',
                '2',
                '3',
                '1',
                'first',
                'second',
                'overflow',
            ]),
            2
        );
        assert.equal(
            await redis.send('EVAL', [
                script,
                '2',
                capacityQueue,
                inputChannel,
                'list',
                '1',
                '1',
                '1',
                'refused',
            ]),
            0
        );
        assert.deepEqual(await redis.send('LRANGE', [capacityQueue, '0', '-1']), [
            'first',
            'second',
        ]);
        assert.deepEqual(await receivedInputs(), [], 'List appends do not publish consumer input');
        await redis.send('DEL', [capacityQueue]);
        assert.equal(
            await redis.send('EVAL', [
                script,
                '2',
                capacityQueue,
                inputChannel,
                'stream',
                '2',
                '3',
                '1',
                '2',
                'command',
                'first',
                '2',
                'command',
                'second',
                '2',
                'command',
                'overflow',
            ]),
            2
        );
        assert.equal(
            await redis.send('EVAL', [
                script,
                '2',
                capacityQueue,
                inputChannel,
                'stream',
                '2',
                '1',
                '1',
                '2',
                'command',
                'third',
            ]),
            0
        );
        const rows = (await redis.send('XRANGE', [capacityQueue, '0', '+'])) as [
            string,
            string[],
        ][];
        assert.equal(rows.length, 2, 'capacity rejection preserves both accepted commands');
        assert.deepEqual(
            await receivedInputs(),
            rows.map(([entry]) => entry),
            'each accepted Stream command publishes its entry ID; rejection publishes nothing'
        );
    } finally {
        await capacitySubscriber.unsubscribe().catch(() => {});
        capacitySubscriber.close();
        await redis.send('DEL', [capacityQueue]);
    }
    console.log('PASS actual Redis Lua capacity backpressure and atomic Stream input notification');
} finally {
    await db`DELETE FROM outbox_event
        WHERE payload->'data'->>'deviceId' IN (${device}, ${secondDevice})
           OR (aggregate_type='command' AND aggregate_id IN (${device}, ${secondDevice}))`.catch(
        () => {}
    );
    await db`DELETE FROM command_operation WHERE device_id IN (${device}, ${secondDevice})`.catch(
        () => {}
    );
    await db`DELETE FROM command_request WHERE device_id IN (${device}, ${secondDevice})`.catch(
        () => {}
    );
    await db`DELETE FROM telemetry_frame WHERE device_id=${device}`.catch(() => {});
    await db`DELETE FROM device WHERE id IN (${device}, ${secondDevice})`.catch(() => {});
    await db`DELETE FROM link WHERE id IN (${link}, ${secondLink})`.catch(() => {});
    await db`DELETE FROM protocol_config WHERE id=${protocol}`.catch(() => {});
    await redis.send('DEL', [route, queue]).catch(() => {});
    await db.close();
    redis.close();
}
