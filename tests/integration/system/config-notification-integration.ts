import assert from 'node:assert/strict';
import { databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const active = 'iot:config:runtime:active-version';
const link = crypto.randomUUID();
const collectors = (await redis.send('KEYS', ['iot:runtime:collector:*'])) as string[];
assert(collectors.length >= 2, 'local-workers requires multiple Collector Workers');
assert.equal(new Set(collectors.map((key) => key.slice(0, key.lastIndexOf(':')))).size, 1);

async function applied(version: string) {
    const versions = await Promise.all(
        collectors.map((key) => redis.send('HGET', [key, 'version']))
    );
    return versions.every((value) => value === version);
}

async function waitForLink(name: string | null) {
    let version = '';
    await until(
        async () => {
            version = (await redis.get(active)) ?? '';
            if (!version) return false;
            const key = `iot:config:runtime:${version}:link:${link}`;
            return (await redis.send('HGET', [key, 'name'])) === name && (await applied(version));
        },
        `not all Collectors applied the projected link ${name ?? 'deletion'}`
    );
    return version;
}

try {
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by)
        VALUES(${link},${link},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":59887,"targets":[]}'::jsonb,'disabled','collector',${ADMIN_USER_ID})`;
    const first = await waitForLink(link);
    console.log(`PASS committed link reached ${collectors.length} Collector Workers`);

    // Block the device read after the projector has taken its repeatable-read
    // snapshot. A second commit must survive completion of that older read.
    const latest = `${link}-latest`;
    await db.begin(async (tx) => {
        await tx`LOCK TABLE device IN ACCESS EXCLUSIVE MODE`;
        await db`UPDATE link SET name=${link + '-intermediate'} WHERE id=${link}`;
        await until(async () => {
            const [row] = await tx`SELECT EXISTS (
                SELECT 1 FROM pg_locks
                WHERE relation='device'::regclass AND NOT granted AND mode='AccessShareLock'
                  AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
            ) AS waiting`;
            return row.waiting;
        }, 'runtime projection did not reach the device read');
        await db`UPDATE link SET name=${latest} WHERE id=${link}`;
    });
    const current = await waitForLink(latest);
    assert.notEqual(current, first);
    console.log('PASS a change during projection reached every Collector Worker');

    // Point at an intact version without publishing. Only re-confirmation of
    // each Collector subscription can repair the missed notification.
    const clients = String(await redis.send('CLIENT', ['LIST', 'TYPE', 'PUBSUB']));
    const fixtureDb = String(Number(new URL(redisUrl).pathname.slice(1) || 0));
    const subscribers = clients
        .trim()
        .split('\n')
        .map((line) =>
            Object.fromEntries(
                line
                    .trim()
                    .split(' ')
                    .map((field) => field.split('='))
            )
        )
        .filter((client) => client.db === fixtureDb && client.psub === '0');
    assert.equal(
        subscribers.length,
        collectors.length,
        'expected one Pub/Sub client per Collector'
    );
    await redis.set(active, first);
    for (const { id } of subscribers) {
        assert.equal(Number(await redis.send('CLIENT', ['KILL', 'ID', id])), 1);
    }
    await until(() => applied(first), 'reconnected Collectors did not reload the snapshot', 5000);
    console.log('PASS reconnect reloads the active version without a notification');
} finally {
    try {
        await db`DELETE FROM link WHERE id=${link}`;
        await waitForLink(null);
    } finally {
        redis.close();
        await db.close();
    }
}
