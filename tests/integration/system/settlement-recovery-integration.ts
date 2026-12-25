// Interrupt the same command twice: once during expiry and once after the receiver accepted its event.
import assert from 'node:assert/strict';
import { copyFile, link } from 'node:fs/promises';
import { basename, join } from 'node:path';
import {
    apiBase,
    databaseUrl,
    fixtureDirectory,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import { issueAccessToken, until } from '../../fixtures/integration/integration-helpers-fixture';

const engine = Bun.env.IOT_TEST_ENGINE;
assert(engine, 'IOT_TEST_ENGINE is required');
const executable = join(fixtureDirectory, basename(engine));
await link(engine, executable).catch(() => copyFile(engine, executable));
const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const gate = await db.reserve();
const device = crypto.randomUUID();
const command = crypto.randomUUID();
const key = crypto.randomUUID();
const deliveries: string[] = [];
const receiver = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request) {
        deliveries.push(await request.text());
        return new Response('accepted');
    },
});

function launch() {
    const child = Bun.spawn([executable], {
        cwd: fixtureDirectory,
        stdout: 'pipe',
        stderr: 'pipe',
    });
    const log = Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text()]);
    return { child, log };
}
let running = launch();
async function ready() {
    if (running.child.exitCode !== null) throw new Error((await running.log).join('\n'));
    const health = await fetch(`${apiBase}/internal/health/ready`, {
        signal: AbortSignal.timeout(1000),
    }).catch(() => undefined);
    await health?.body?.cancel();
    return health?.status === 200;
}
async function stop() {
    const { child, log } = running;
    child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 10000);
    try {
        const code = await child.exited;
        const text = (await log).join('\n');
        assert.equal(code, 0, text);
        assert.doesNotMatch(text, /(?:command |open access delivery |outbox ).*cancelled/i);
    } finally {
        clearTimeout(timer);
    }
}

async function waitForWrite(table: string) {
    await until(async () => {
        const rows = await gate`SELECT pid FROM pg_locks l
            WHERE relation=${table}::regclass AND mode='RowExclusiveLock'
              AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
              AND (relation='open_access_log'::regclass OR EXISTS (
                  SELECT FROM pg_locks WHERE pid=l.pid AND relation='command_operation'::regclass
                    AND mode='RowExclusiveLock' AND granted))`;
        return rows.length === 1;
    }, `no in-flight write to ${table}`);
}

// A disconnected PostgreSQL client can still have a statement waiting on our lock.
// Force the uncommitted side of that race before unlocking the isolated fixture.
async function abortBlockedWrites() {
    return gate`SELECT pg_terminate_backend(pid, 3000) AS stopped FROM pg_stat_activity
        WHERE datname=current_database() AND usename=current_user
          AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`;
}

try {
    // Bootstrap the schema and administrator, then seed an overdue command offline.
    await until(ready, 'initial startup failed');
    await stop();
    const [{ id: admin }] = await db`SELECT id FROM sys_user WHERE username='admin'`;
    const other = crypto.randomUUID();
    const ordered = crypto.randomUUID();
    const independent = crypto.randomUUID();
    const point = crypto.randomUUID();
    const token = await issueAccessToken(db, admin, { username: 'admin' });
    const seed = async (target: string) => {
        const id = crypto.randomUUID();
        const key = crypto.randomUUID();
        await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload)
            VALUES(${id},${admin},${key},${target},jsonb_build_array(jsonb_build_array(${point}::text,'1'::text)))`;
        const replay = async () => {
            const response = await fetch(`${apiBase}/v1/devices/${target}/commands`, {
                method: 'POST',
                headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    idempotency_key: key,
                    elements: [{ elementId: point, value: '1' }],
                }),
            });
            const text = await response.text();
            assert.equal(response.status, 200, text);
            assert.deepEqual(JSON.parse(text).data.command_ids, [id]);
        };
        return { id, replay };
    };
    const protocol = crypto.randomUUID();
    const channel = crypto.randomUUID();
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${protocol},${protocol},'Modbus','{"registers":[],"storagePolicy":"report"}',${admin})`;
    await db`INSERT INTO link(id,name,protocol,execution,status,endpoint,created_by)
        VALUES(${channel},${channel},'Modbus','collector','disabled',
            '{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55291}',${admin})`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${device},${channel},${protocol},'{"device_code":"D1","slave_id":1,"modbus_mode":"TCP"}',${admin}),
              (${other},${other},${channel},${protocol},'{"device_code":"D2","slave_id":2,"modbus_mode":"TCP","remote_control":true}',${admin}),
              (${ordered},${ordered},${channel},${protocol},'{"device_code":"D3","slave_id":3,"modbus_mode":"TCP","remote_control":true}',${admin}),
              (${independent},${independent},${channel},${protocol},'{"device_code":"D4","slave_id":4,"modbus_mode":"TCP","remote_control":true}',${admin})`;
    await db`INSERT INTO open_access_key(id,name,access_key_prefix,access_key_hash,scopes,created_by)
        VALUES(${key},${key},'test',${key},'["device:command"]',${admin})`;
    await db`INSERT INTO open_access_key_device(access_key_id,device_id) VALUES(${key},${device})`;
    await db`INSERT INTO open_delivery_target(id,access_key_id,kind,name,url,event_types)
        VALUES(gen_random_uuid(),${key},'webhook','receiver',${`http://127.0.0.1:${receiver.port}/`},'["device.command.updated"]')`;
    await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload)
        VALUES(${command},${admin},gen_random_uuid(),${device},'[]')`;

    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            queue_key,queue_kind,payload,max_length,claimed_at,deadline)
        VALUES(${command},${command},0,${device},'D1','Modbus','AWAITING_RESULT','0','local','{}',100,now(),now())`;

    const pendingLocal = async (target: string, code: string) => {
        const request = await seed(target);
        await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
                queue_key,queue_kind,payload,max_length,deadline)
            VALUES(${request.id},${request.id},0,${target},${code},'Modbus','ACCEPTED',
                '0','local','{}',100,now()+interval '1 minute')`;
        return request;
    };
    const rejected = async (id: string) => {
        const [row] = await db`SELECT status,reason FROM command_operation WHERE id=${id}`;
        return row.status === 'REJECTED' && row.reason === 'command_invalid';
    };

    // The first device has a locked queue head. SKIP LOCKED may bypass that
    // device, not promote its second operation. Unlocking does not publish a wake.
    const first = crypto.randomUUID();
    const second = crypto.randomUUID();
    await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload)
        VALUES(${first},${admin},gen_random_uuid(),${ordered},'[]')`;
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            queue_key,queue_kind,payload,max_length,created_at,deadline)
        VALUES(${first},${first},0,${ordered},'D3','Modbus','ACCEPTED','0','local','{}',
                   100,now()-interval '1 second',now()+interval '1 minute'),
              (${second},${first},1,${ordered},'D3','Modbus','ACCEPTED','0','local','{}',
                   100,now(),now()+interval '1 minute')`;

    // Hold only the command event insert. Other startup work must be able to
    // claim and clean up outbox rows without exhausting the connection pools.
    await db.unsafe(`CREATE FUNCTION test_hold_command_event() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(hashtextextended('test_hold_command_event', 0));
            RETURN NEW;
        END $$`);
    try {
        await db.unsafe(`CREATE TRIGGER test_hold_command_event BEFORE INSERT ON outbox_event
            FOR EACH ROW WHEN (NEW.aggregate_type = 'command' AND NEW.aggregate_id = '${device}')
            EXECUTE FUNCTION test_hold_command_event()`);
        await gate`BEGIN`;
        await gate`SELECT pg_advisory_xact_lock(hashtextextended('test_hold_command_event', 0))`;
        await gate`SAVEPOINT locked_head`;
        await gate`SELECT id FROM command_operation WHERE id=${first} FOR UPDATE`;
        running = launch();
        await until(ready, 'expiry recovery startup failed');
        await waitForWrite('outbox_event');

        // This unrelated row has no submission, deadline registration or release
        // notification. Neither replay nor the locked-head retry may claim it.
        const silent = await pendingLocal(independent, 'D4');
        // The ACCEPTED write committed after startup, but the original reply and wake
        // were lost. The old payload has all transport fields except executionVersion.
        const pending = await seed(other);
        await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
                queue_key,queue_kind,payload,max_length,deadline)
            VALUES(${pending.id},${pending.id},0,${other},'D2','Modbus','ACCEPTED','0','local',
                jsonb_build_object('instanceId','old','connectionId','socket','sessionEpoch',1,
                    'linkId',${channel}::text,'transport','tcp','mqttMessageId','','createdAtMs',
                    floor(extract(epoch FROM now())*1000)::bigint,'high',false),
                100,now()+interval '30 seconds')`;
        await pending.replay();
        await until(async () => {
            const [row] =
                await db`SELECT status,reason FROM command_operation WHERE id=${pending.id}`;
            return row.status === 'REJECTED' && row.reason === 'command_invalid';
        }, 'blocked expiry prevented replay recovery or an unversioned command reached a device');
        await pending.replay();
        const terminal =
            await db`SELECT id FROM outbox_event WHERE event_type='device.command.updated'
            AND payload->'data'->>'commandId'=${pending.id}`;
        assert.equal(terminal.length, 1, 'replay duplicated the terminal event');
        const blocked = await db`SELECT status FROM command_operation WHERE request_id=${first}`;
        assert.deepEqual(
            blocked.map((row) => row.status),
            ['ACCEPTED', 'ACCEPTED'],
            'a locked queue head was bypassed by the same device'
        );
        await gate`ROLLBACK TO SAVEPOINT locked_head`;
        await until(async () => {
            const pair =
                await db`SELECT status,completed_at<=lead(claimed_at) OVER (ORDER BY ordinal) AS in_order
                FROM command_operation WHERE request_id=${first} ORDER BY ordinal`;
            return (
                pair.length === 2 &&
                pair[0].in_order &&
                pair.every((row) => row.status === 'REJECTED')
            );
        }, 'unlock without a new submission lost or reordered the waiting commands');
        const [untouched] =
            await db`SELECT status,claimed_at FROM command_operation WHERE id=${silent.id}`;
        assert.equal(untouched.status, 'ACCEPTED', 'an unrelated dispatch stole a silent command');
        assert.equal(untouched.claimed_at, null);
        await silent.replay();
        await until(() => rejected(silent.id), 'a targeted replay failed to activate its device');
        await waitForWrite('outbox_event');
        await stop();
        await abortBlockedWrites();
    } finally {
        await gate`ROLLBACK`;
        await db.unsafe('DROP TRIGGER IF EXISTS test_hold_command_event ON outbox_event');
        await db.unsafe('DROP FUNCTION test_hold_command_event()');
    }
    const status = async () =>
        (await db`SELECT status FROM command_operation WHERE id=${command}`)[0].status;
    assert.equal(await status(), 'AWAITING_RESULT', 'expiry committed without its event');

    await gate`BEGIN`;
    await gate`LOCK TABLE open_access_log IN SHARE MODE`;
    running = launch();
    await until(ready, 'command recovery startup failed');
    await waitForWrite('open_access_log');
    assert.equal(await status(), 'UNKNOWN');
    assert.equal(deliveries.length, 1);
    await stop();
    await abortBlockedWrites();
    await gate`COMMIT`;
    const events = await db`SELECT id, published_at FROM outbox_event
        WHERE event_type='device.command.updated' AND payload->'data'->>'commandId'=${command}`;
    assert.equal(events.length, 1);
    assert.equal(events[0].published_at, null, 'delivery was acknowledged without its audit row');
    const event = events[0].id;
    assert.equal(JSON.parse(deliveries[0]).deliveryId, event);
    console.log('PASS SIGTERM cancels in-flight writes, preserving command and delivery identity');

    // A previous process may have handed a command off just before dying.
    // It cannot be sent again, but its deadline must release the next operation.
    const stale = await seed(independent);
    const successor = crypto.randomUUID();
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            queue_key,queue_kind,payload,max_length,claimed_at,created_at,deadline)
        VALUES(${stale.id},${stale.id},0,${independent},'D4','Modbus','DISPATCHING','0','local','{}',
               100,now(),now()-interval '1 second',now()+interval '1 second'),
              (${successor},${stale.id},1,${independent},'D4','Modbus','ACCEPTED','0','local','{}',
               100,NULL,now(),now()+interval '1 minute')`;

    // Fail just the audit write. The running Worker must retry settlement
    // without repeating the HTTP request that the receiver already accepted.
    await gate`BEGIN`;
    await gate`LOCK TABLE open_access_log IN SHARE MODE`;
    running = launch();
    await until(ready, 'delivery recovery startup failed');
    await waitForWrite('open_access_log');
    assert.equal(deliveries.length, 2);
    assert.equal(deliveries[1], deliveries[0], 'restart changed the event identity or payload');
    const stopped = await abortBlockedWrites();
    assert.equal(stopped.length, 1);
    assert.equal(stopped[0].stopped, true);
    await waitForWrite('open_access_log');
    await gate`COMMIT`;
    await until(async () => {
        const logs = await db`SELECT l.status FROM open_access_log l JOIN outbox_event e
            ON l.request_payload->>'deliveryId'=e.id::text WHERE e.id=${event} AND e.published_at IS NOT NULL`;
        if (!logs.length) return false;
        assert.equal(logs.length, 1);
        assert.equal(logs[0].status, 'success');
        return true;
    }, 'the completed request was not settled after losing its database connection');
    assert.equal(deliveries.length, 2, 'settlement retried a completed HTTP request');
    console.log(
        'PASS restart redelivers the original event; write failure only retries settlement'
    );

    await until(
        () => rejected(successor),
        'an orphaned dispatch never released the next command on its device'
    );
    const [retired] = await db`SELECT prev.status,prev.reason,prev.dispatched_at,
            prev.deadline<=prev.completed_at AND prev.completed_at<=next.claimed_at AS ordered
        FROM command_operation prev JOIN command_operation next ON next.request_id=prev.request_id
        WHERE prev.id=${stale.id} AND next.id=${successor}`;
    assert.equal(retired.status, 'UNKNOWN');
    assert.equal(retired.reason, 'result_not_confirmed');
    assert.equal(retired.dispatched_at, null, 'restart repeated an unconfirmed handoff');
    assert(retired.ordered, 'the successor overtook the old dispatch or its deadline');

    // Restore a committed terminal report whose process died before signalling delivery.
    const done = await seed(device);
    const report = crypto.randomUUID();
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            reason,completed_at)
        VALUES(${done.id},${done.id},0,${device},'D1','Modbus','REJECTED','command_invalid',now())`;
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload)
        SELECT ${report},event_type,aggregate_type,aggregate_id,action,schema_version,
            jsonb_set(jsonb_set(payload,'{data,commandId}',to_jsonb(${done.id}::text)),
                '{data,status}','"REJECTED"'::jsonb)
        FROM outbox_event WHERE id=${event}`;
    await done.replay();
    await until(
        () => deliveries.some((body) => JSON.parse(body).deliveryId === report),
        'idempotent replay did not activate the existing terminal report'
    );

    // A live timer must use the database deadline, not a reconnect or a heartbeat.
    // No gateway is registered; cleanup must match the original frame including NUL.
    const queued = await seed(other);
    const node = crypto.randomUUID();
    const queue = `iot:v2:edge:commands:${node}`;
    await redis.send('RPUSH', [queue, 'before']);
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            queue_key,queue_kind,payload,node_id,max_length,deadline)
        VALUES(${queued.id},${queued.id},0,${other},'D2','Modbus','ACCEPTED',
            ${queue},'list','["410042"]',${node},100,clock_timestamp()+interval '2 seconds')`;
    await queued.replay();
    await until(async () => {
        const [row] = await db`SELECT status FROM command_operation WHERE id=${queued.id}`;
        return row.status === 'AWAITING_RESULT';
    }, 'replaying a committed request left the operation unclaimed');
    assert.equal(
        Number(
            await redis.send('EVAL', [
                "return redis.call('LINDEX',KEYS[1],1)==string.char(65,0,66) and 1 or 0",
                '1',
                queue,
            ])
        ),
        1,
        'recovered queue frame changed bytes'
    );
    await redis.send('RPUSH', [queue, 'after']);
    await queued.replay();
    assert.equal(Number(await redis.send('LLEN', [queue])), 3, 'replay requeued a claimed frame');
    await until(async () => {
        const [row] = await db`SELECT status,reason,completed_at>=deadline AS due,sent_at
            FROM command_operation WHERE id=${queued.id}`;
        if (row.status !== 'REJECTED') return false;
        assert.equal(row.reason, 'dispatch_deadline_expired');
        assert.equal(row.due, true, 'the command expired before its deadline');
        assert.equal(row.sent_at, null, 'cleanup acquired a send claim');
        return Number(await redis.send('LLEN', [queue])) === 2;
    }, 'an unsent command remained in the offline node queue past its deadline');
    assert.deepEqual(await redis.send('LRANGE', [queue, '0', '-1']), ['before', 'after']);
    await redis.send('DEL', [queue]);
    console.log('PASS replay recovers committed work, unsent frames expire without a gateway');

    // Hold two different dispatch settlements, then interrupt both writes. A
    // fresh third device must still run, but a successor may not bypass either.
    const a = await pendingLocal(other, 'D2');
    const b = await pendingLocal(ordered, 'D3');
    let holdingDispatch = false;
    await db.unsafe(`CREATE FUNCTION test_hold_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock_shared(hashtextextended('test_hold_dispatch', 0));
            RETURN NEW;
        END $$`);
    try {
        await db.unsafe(`CREATE TRIGGER test_hold_dispatch BEFORE UPDATE OF status ON command_operation
            FOR EACH ROW WHEN (NEW.id IN ('${a.id}', '${b.id}') AND NEW.status = 'REJECTED')
            EXECUTE FUNCTION test_hold_dispatch()`);
        await gate`BEGIN`;
        holdingDispatch = true;
        await gate`SELECT pg_advisory_xact_lock(hashtextextended('test_hold_dispatch', 0))`;
        const blocked = async () =>
            (
                await gate`SELECT pid FROM pg_locks WHERE locktype='advisory' AND NOT granted
                AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
            ).length;
        await a.replay();
        await until(async () => (await blocked()) === 1, 'first settlement did not start');
        await b.replay();
        await until(async () => (await blocked()) === 2, 'one blocked device stalled its peer');
        const interrupted = await abortBlockedWrites();
        assert.equal(interrupted.length, 2);
        assert(interrupted.every((row) => row.stopped));
        await until(async () => (await blocked()) === 2, 'both settlements did not resume');
        const behind = await pendingLocal(other, 'D2');
        await behind.replay();
        const fresh = await pendingLocal(independent, 'D4');
        await fresh.replay();
        await until(() => rejected(fresh.id), 'settlement retries starved a fresh notification');
        const [waiting] =
            await db`SELECT status,claimed_at FROM command_operation WHERE id=${behind.id}`;
        assert.equal(waiting.status, 'ACCEPTED');
        assert.equal(waiting.claimed_at, null, 'a failed settlement released its device early');
        await gate`COMMIT`;
        holdingDispatch = false;
        await until(
            async () => (await rejected(behind.id)) && (await rejected(b.id)),
            'settling a failed dispatch did not release its pending successor'
        );
        const [order] = await db`SELECT prev.completed_at<=next.claimed_at AS ok
            FROM command_operation prev, command_operation next
            WHERE prev.id=${a.id} AND next.id=${behind.id}`;
        assert(order.ok);
        console.log(
            'PASS isolated settlement retries preserve device order without starving new work'
        );
    } finally {
        if (holdingDispatch) await gate`ROLLBACK`;
        await db.unsafe('DROP TRIGGER IF EXISTS test_hold_dispatch ON command_operation');
        await db.unsafe('DROP FUNCTION test_hold_dispatch()');
    }
} finally {
    try {
        if (running.child.exitCode === null) await stop();
    } finally {
        gate.release();
        receiver.stop(true);
        redis.close();
        await db.close();
    }
}
