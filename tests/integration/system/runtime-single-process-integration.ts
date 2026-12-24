// The managed fixture owns an isolated database, Redis DB and media/VPN configuration.
import assert from 'node:assert/strict';
import { copyFile, link } from 'node:fs/promises';
import { basename, join } from 'node:path';
import type { Subprocess } from 'bun';
import {
    apiBase as base,
    databaseUrl,
    fixtureDirectory,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import {
    assertTwoWorkers,
    collectorPeers,
} from '../../fixtures/integration/collector-links.fixture';
import { until } from '../../fixtures/integration/integration-helpers-fixture';

async function verifyReady() {
    const health = await fetch(`${base}/internal/health/ready`, {
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(health.status, 200, 'Single process is not ready');
    const state = await health.json();
    const workerIds = Object.keys(state.workers);
    assert.deepEqual(workerIds, ['0', '1']);
    for (const index of workerIds) {
        assert.equal(state.workers[index].components.collector.state, 'ready');
        assert.equal(state.workers[index].components.telemetry.state, 'ready');
    }
    for (const name of ['outbox', 'firmware-cleanup']) {
        assert.equal(
            workerIds.filter((index) => state.workers[index].components[name]?.state === 'ready')
                .length,
            1,
            `expected a single ready ${name} owner`
        );
    }
    const metrics = await fetch(`${base}/internal/metrics`, { signal: AbortSignal.timeout(5000) });
    assert.equal(metrics.status, 200);
    const text = await metrics.text();
    assert.equal(text.match(/^# TYPE iot_engine_ready gauge$/gm)?.length, 1);
    assert.deepEqual(
        [...text.matchAll(/^iot_engine_ready\{worker="(\d+)"\} 1$/gm)].map((m) => m[1]).sort(),
        ['0', '1']
    );
    for (const component of [
        'collector',
        'telemetry',
        'edge-dispatcher',
        'outbox',
        'gb28181-projector',
        'vpn',
    ]) {
        assert.equal(
            state.components?.[component]?.state,
            'ready',
            `${component} must run in the same process`
        );
    }
    for (const path of ['/v1/devices', '/v1/gb28181/health', '/v1/vpn/networks']) {
        const response = await fetch(base + path, { signal: AbortSignal.timeout(5000) });
        assert.equal(
            response.status,
            401,
            `Expected authenticated route on the shared listener: ${path}`
        );
        await response.body?.cancel();
    }
    console.log('PASS single-process readiness and shared API/media/VPN listener');
}

async function stopChild(child: Subprocess): Promise<number> {
    child.kill('SIGTERM');
    const timeout = setTimeout(() => child.kill('SIGKILL'), 10000);
    try {
        return await child.exited;
    } finally {
        clearTimeout(timeout);
    }
}

const engine = Bun.env.IOT_TEST_ENGINE;
assert(engine, 'IOT_TEST_ENGINE is required');
const executable = join(fixtureDirectory, basename(engine));
await link(engine, executable).catch(() => copyFile(engine, executable));

async function runToExit(...args: string[]) {
    const proc = Bun.spawn([executable, ...args], {
        cwd: fixtureDirectory,
        stdout: 'pipe',
        stderr: 'pipe',
    });
    const timer = setTimeout(() => proc.kill('SIGKILL'), 15000);
    try {
        const [code, stdout, stderr] = await Promise.all([
            proc.exited,
            new Response(proc.stdout).text(),
            new Response(proc.stderr).text(),
        ]);
        return { code, log: stdout + stderr };
    } finally {
        clearTimeout(timer);
    }
}

async function verifyConnectionBudget() {
    const [pg] = await coordinator`SELECT
        count(*) FILTER (WHERE application_name <> 'iot-outbox-listener')::int AS pooled,
        count(*) FILTER (WHERE application_name = 'iot-outbox-listener')::int AS listeners
        FROM pg_stat_activity WHERE datname=current_database() AND pid <> pg_backend_pid()
            AND backend_type='client backend'`;
    assert.deepEqual(pg, { pooled: 6, listeners: 1 }, 'two Workers must share one LISTEN session');
    const redis = new Bun.RedisClient(redisUrl);
    try {
        const probe = String(await redis.send('CLIENT', ['ID']));
        const db = new URL(redisUrl).pathname.slice(1);
        const clients = String(await redis.send('CLIENT', ['LIST']))
            .trim()
            .split('\n')
            .filter((line) => line.includes(` db=${db} `) && !line.startsWith(`id=${probe} `));
        assert.equal(clients.length, 4, 'collecting must not open a second Redis command pool');
        assert.equal(
            clients.filter((line) => / (?:p?sub)=[1-9]/.test(line)).length,
            2,
            'one shared subscription per Worker'
        );
    } finally {
        redis.close();
    }
    console.log('PASS shared collection and HTTP connection budgets');
}

async function verifyExclusive() {
    for (const args of [[], ['--migrate-only']]) {
        const duplicate = await runToExit(...args);
        assert.notEqual(duplicate.code, 0);
        assert.match(
            duplicate.log,
            /another IotEngine instance is already running on this database/
        );
    }
    console.log('PASS second process and online migration rejected before startup');
}

const migrated = await runToExit('--migrate-only');
assert.equal(migrated.code, 0, migrated.log);
const coordinator = new Bun.SQL(databaseUrl, { max: 1 });
const peers = collectorPeers();
const creator = crypto.randomUUID();
const linkId = crypto.randomUUID();
const camera = crypto.randomUUID();
let child: Subprocess<'ignore', 'pipe', 'pipe'> | undefined;
let output: Promise<string> | undefined;
let locked = false;
try {
    // --migrate-only does not bootstrap the administrator. An archived owner lets
    // us seed an existing link without preventing normal startup bootstrap.
    await coordinator`INSERT INTO sys_user(id,username,password_hash,status,deleted_at)
        VALUES(${creator},${creator},'!','disabled',now())`;
    await coordinator`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by)
        VALUES(${linkId},${linkId},'Modbus',${peers.endpoint}::jsonb,'enabled','collector',${creator})`;
    // Simulate a previous process exiting without receiving SIP logout or stream-close events.
    await coordinator`INSERT INTO gb28181_device(id,last_seen_at,online) VALUES(${camera},now(),true)`;
    await coordinator`INSERT INTO gb28181_channel(device_id,id,online) VALUES(${camera},${camera},true)`;
    await coordinator`INSERT INTO gb28181_stream(app,stream,schema,online,reader_count)
        VALUES('live',${camera},'rtsp',true,3)`;
    // The projection retains its link read lock while reading devices in the same
    // snapshot. TimescaleDB's size checks can wait on either table independently.
    await coordinator`BEGIN`;
    locked = true;
    await coordinator`LOCK TABLE device IN ACCESS EXCLUSIVE MODE`;
    const projections = () => coordinator`
        SELECT d.pid FROM pg_locks d JOIN pg_locks l USING (pid, database, locktype, mode)
        WHERE locktype='relation' AND mode='AccessShareLock'
          AND l.relation='link'::regclass AND l.granted
          AND d.relation='device'::regclass AND NOT d.granted
          AND pg_backend_pid()=ANY(pg_blocking_pids(d.pid))`;
    child = Bun.spawn([executable], { cwd: fixtureDirectory, stdout: 'pipe', stderr: 'pipe' });
    output = Promise.all([
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
    ]).then((parts) => parts.join('\n'));
    const deadline = Date.now() + 20000;
    for (;;) {
        if (child.exitCode !== null) throw new Error(`startup process exited: ${await output}`);
        if ((await projections()).length) break;
        assert(Date.now() < deadline, 'startup did not reach the configuration projection');
        await Bun.sleep(25);
    }
    const premature = await fetch(`${base}/internal/health/ready`, {
        signal: AbortSignal.timeout(200),
    }).catch(() => undefined);
    assert.notEqual(premature?.status, 200, 'readers became ready before configuration projection');
    await premature?.body?.cancel();
    assert.equal((await projections()).length, 1, 'expected exactly one startup projection');
    assert(peers.disconnected(), 'Collector started on an incomplete startup projection');
    await coordinator`COMMIT`;
    locked = false;
    for (;;) {
        if (child.exitCode !== null) throw new Error(`startup process exited: ${await output}`);
        const ready = await fetch(`${base}/internal/health/ready`, {
            signal: AbortSignal.timeout(500),
        }).catch(() => undefined);
        const status = ready?.status;
        await ready?.body?.cancel();
        if (status === 200) break;
        assert(Date.now() < deadline + 20000, 'Workers did not become ready after projection');
        await Bun.sleep(25);
    }
    await verifyReady();
    const [previous] = await coordinator`SELECT d.online AS device, c.online AS channel,
            s.online AS stream, s.reader_count AS readers
        FROM gb28181_device d JOIN gb28181_channel c ON c.device_id=d.id
        JOIN gb28181_stream s ON s.stream=c.id AND s.app='live' AND s.schema='rtsp'
        WHERE d.id=${camera}`;
    assert.deepEqual(
        previous,
        { device: false, channel: false, stream: false, readers: 0 },
        'readiness must clear stale GB28181 sessions without removing the catalog'
    );
    await assertTwoWorkers();
    await until(peers.connected, 'startup projection did not connect all configured targets');
    await verifyConnectionBudget();
    await verifyExclusive();
    assert(peers.connected(), 'a rejected second process disturbed active connections');
    console.log('PASS both Workers start collecting on the completed projection');
    assert.equal(child.exitCode, null, 'Startup child exited before SIGTERM');
    const exitCode = await stopChild(child);
    assert.equal(
        exitCode,
        0,
        `All Workers must retire before graceful SIGTERM exit:\n${await output}`
    );
    await until(peers.disconnected, 'SIGTERM left Collector TCP connections open', 3000);
    console.log('PASS graceful SIGTERM joins the shared Worker pool');
} finally {
    if (locked) await coordinator`ROLLBACK`;
    if (child && child.exitCode === null) await stopChild(child);
    await output;
    peers.stop();
    await coordinator`DELETE FROM gb28181_stream WHERE app='live' AND stream=${camera} AND schema='rtsp'`;
    await coordinator`DELETE FROM gb28181_device WHERE id=${camera}`;
    await coordinator`DELETE FROM link WHERE id=${linkId}`;
    await coordinator`DELETE FROM sys_user WHERE id=${creator}`;
    await coordinator.close();
}
