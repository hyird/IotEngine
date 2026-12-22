// One disposable local process must already be running with media and VPN enabled.
import assert from 'node:assert/strict';
import { copyFile, link, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { basename, join } from 'node:path';
import type { Subprocess } from 'bun';
import {
    apiBase as base,
    databaseUrl,
    fixtureDirectory,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';

const health = await fetch(`${base}/internal/health/ready`, { signal: AbortSignal.timeout(5000) });
assert.equal(health.status, 200, 'Single process is not ready');
const state = await health.json();
for (const component of [
    'collector',
    'telemetry',
    'edge-projector',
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

async function stopChild(child: Subprocess): Promise<number> {
    child.kill('SIGTERM');
    const timeout = setTimeout(() => child.kill('SIGKILL'), 10000);
    try {
        return await child.exited;
    } finally {
        clearTimeout(timeout);
    }
}

// Hold the first projection read. Only the claimant should reach PostgreSQL;
// the other Worker must await the same result without holding a transaction.
const engine = Bun.env.IOT_TEST_ENGINE;
assert(engine, 'IOT_TEST_ENGINE is required');
const directory = await mkdtemp(join(fixtureDirectory, 'startup-claim-'));
const coordinator = new Bun.SQL(databaseUrl, { max: 1 });
const redis = new Bun.RedisClient(redisUrl);
let child: Subprocess<'ignore', 'pipe', 'pipe'> | undefined;
let output: Promise<string> | undefined;
let locked = false;
try {
    const socket = createServer();
    await new Promise<void>((resolve, reject) => {
        socket.once('error', reject);
        socket.listen(0, '127.0.0.1', resolve);
    });
    const address = socket.address();
    assert(address && typeof address === 'object');
    const port = address.port;
    await new Promise<void>((resolve, reject) =>
        socket.close((error) => (error ? reject(error) : resolve()))
    );
    const executable = join(directory, basename(engine));
    await link(engine, executable).catch(() => copyFile(engine, executable));
    const original = await readFile(join(fixtureDirectory, '.env'), 'utf8');
    const overrides: Record<string, string> = {
        HOST: '127.0.0.1',
        PORT: String(port),
        SERVICE_WORKERS: '2',
        COLLECTOR_WORKERS: '2',
        GB28181_ENABLED: 'false',
        VPN_HUB_ENABLED: 'false',
        EDGE_FIRMWARE_DIR: join(directory, 'firmware'),
        PACKET_LOG_DIRECTORY: join(directory, 'logs'),
    };
    const settings = original
        .split('\n')
        .filter((line) => !Object.hasOwn(overrides, line.split('=', 1)[0] ?? ''));
    for (const [name, value] of Object.entries(overrides)) settings.push(`${name}=${value}`);
    await writeFile(join(directory, '.env'), settings.join('\n'));
    const prefix = 'iot:v3:startup:configuration:';
    const before = new Set((await redis.send('KEYS', [prefix + '*'])) as string[]);
    await coordinator`BEGIN`;
    locked = true;
    await coordinator`LOCK TABLE link IN ACCESS EXCLUSIVE MODE`;
    child = Bun.spawn([executable], { cwd: directory, stdout: 'pipe', stderr: 'pipe' });
    output = Promise.all([
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
    ]).then((parts) => parts.join('\n'));
    const deadline = Date.now() + 20000;
    for (;;) {
        if (child.exitCode !== null) throw new Error(`startup process exited: ${await output}`);
        const [waiting] = await coordinator`
            SELECT count(*)::int AS count FROM pg_locks
            WHERE locktype='relation' AND NOT granted AND relation='link'::regclass
              AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`;
        const keys = (await redis.send('KEYS', [prefix + '*'])) as string[];
        const claim = keys.find((key) => !before.has(key));
        if (claim && (await redis.get(claim)) === 'running' && waiting?.count === 1) break;
        assert(Date.now() < deadline, 'startup did not elect a single projection reader');
        await Bun.sleep(25);
    }
    const premature = await fetch(`http://127.0.0.1:${port}/internal/health/ready`, {
        signal: AbortSignal.timeout(200),
    }).catch(() => undefined);
    assert.notEqual(premature?.status, 200, 'readers became ready before configuration projection');
    await premature?.body?.cancel();
    await coordinator`COMMIT`;
    locked = false;
    for (;;) {
        if (child.exitCode !== null) throw new Error(`startup process exited: ${await output}`);
        const ready = await fetch(`http://127.0.0.1:${port}/internal/health/ready`, {
            signal: AbortSignal.timeout(500),
        }).catch(() => undefined);
        const status = ready?.status;
        await ready?.body?.cancel();
        if (status === 200) break;
        assert(
            Date.now() < deadline + 20000,
            'Workers did not become ready after claim completion'
        );
        await Bun.sleep(25);
    }
    const after = (await redis.send('KEYS', [prefix + '*'])) as string[];
    const added = after.filter((key) => !before.has(key));
    assert.equal(added.length, 1, 'Workers must share one completed startup projection');
    const instance = added[0]!.slice(prefix.length);
    for (const key of [
        added[0]!,
        `iot:v3:startup:latest:${instance}`,
        `iot:v3:edge:projector:startup:${instance}`,
    ]) {
        assert.equal(
            await redis.get(key),
            'ready',
            'readiness preceded a required startup projection'
        );
        assert(Number(await redis.send('TTL', [key])) > 0, 'startup metadata must expire');
    }
    console.log('PASS two Workers wait for claimed projections before readiness');

    const collectors = [0, 1].map((index) => `iot:runtime:collector:${instance}:${index}`);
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
    await rm(directory, { recursive: true, force: true });
}
