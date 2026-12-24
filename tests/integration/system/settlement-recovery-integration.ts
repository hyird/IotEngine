// Interrupt the same command twice: once during expiry and once after the receiver accepted its event.
import assert from 'node:assert/strict';
import { copyFile, link } from 'node:fs/promises';
import { basename, join } from 'node:path';
import {
    apiBase,
    databaseUrl,
    fixtureDirectory,
} from '../../fixtures/integration/architecture-fixture';
import { until } from '../../fixtures/integration/integration-helpers-fixture';

const engine = Bun.env.IOT_TEST_ENGINE;
assert(engine, 'IOT_TEST_ENGINE is required');
const executable = join(fixtureDirectory, basename(engine));
await link(engine, executable).catch(() => copyFile(engine, executable));
const db = new Bun.SQL(databaseUrl);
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
    const protocol = crypto.randomUUID();
    const channel = crypto.randomUUID();
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${protocol},${protocol},'Modbus','{"registers":[],"storagePolicy":"report"}',${admin})`;
    await db`INSERT INTO link(id,name,protocol,execution,status,endpoint,created_by)
        VALUES(${channel},${channel},'Modbus','collector','disabled',
            '{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55291}',${admin})`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${device},${channel},${protocol},'{"device_code":"D1","slave_id":1,"modbus_mode":"TCP"}',${admin})`;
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

    // Hold only the command event insert. Other startup work must be able to
    // claim and clean up outbox rows without exhausting the connection pools.
    await db.unsafe(`CREATE FUNCTION test_hold_command_event() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(hashtextextended('test_hold_command_event', 0));
            RETURN NEW;
        END $$`);
    try {
        await db.unsafe(`CREATE TRIGGER test_hold_command_event BEFORE INSERT ON outbox_event
            FOR EACH ROW WHEN (NEW.aggregate_type = 'command')
            EXECUTE FUNCTION test_hold_command_event()`);
        await gate`BEGIN`;
        await gate`SELECT pg_advisory_xact_lock(hashtextextended('test_hold_command_event', 0))`;
        running = launch();
        await until(ready, 'expiry recovery startup failed');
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
} finally {
    try {
        if (running.child.exitCode === null) await stop();
    } finally {
        gate.release();
        receiver.stop(true);
        await db.close();
    }
}
