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

async function verifyReady() {
    const health = await fetch(`${base}/internal/health/ready`, {
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(health.status, 200, 'Single process is not ready');
    const state = await health.json();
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
const redis = new Bun.RedisClient(redisUrl);
let child: Subprocess<'ignore', 'pipe', 'pipe'> | undefined;
let output: Promise<string> | undefined;
let locked = false;
try {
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
    await verifyExclusive();
    const collectors = (await redis.send('KEYS', ['iot:runtime:collector:*'])) as string[];
    assert.equal(collectors.length, 2, 'expected two Collector Workers');
    const active = await redis.get('iot:config:runtime:active-version');
    assert(active, 'readiness preceded the required startup projection');
    for (const key of collectors) {
        assert.equal(await redis.send('HGET', [key, 'version']), active);
    }
    console.log('PASS both Collector Workers start on the same completed projection');
    const snapshotsObservedAt = performance.now();
    const ttl = await Promise.all(collectors.map((key) => redis.send('PTTL', [key])));
    const minTtl = Math.min(...ttl.map(Number));
    assert(minTtl > 0, 'Both Collector Workers must publish their own snapshot');
    assert.equal(child.exitCode, null, 'Startup child exited before SIGTERM');
    const exitCode = await stopChild(child);
    assert.equal(
        exitCode,
        0,
        `Service and Collector Workers must retire before graceful SIGTERM exit:\n${await output}`
    );
    assert.equal(
        await redis.send('EXISTS', collectors),
        0,
        'Both Collector Workers must retire their snapshots before exit'
    );
    assert(
        performance.now() - snapshotsObservedAt < minTtl,
        'Collector snapshots must be removed, not expire'
    );
    console.log('PASS graceful SIGTERM joins Service and Collector Workers');
} finally {
    if (locked) await coordinator`ROLLBACK`;
    if (child && child.exitCode === null) await stopChild(child);
    await output;
    redis.close();
    await coordinator.close();
}
