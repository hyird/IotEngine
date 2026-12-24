import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    assertTwoWorkers,
    collectorPeers,
} from '../../fixtures/integration/collector-links.fixture';
import { issueAccessToken, until } from '../../fixtures/integration/integration-helpers-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';

const db = new Bun.SQL(databaseUrl);
const token = await issueAccessToken(db);
const first = collectorPeers();
const latest = collectorPeers();
const configuration = {
    name: crypto.randomUUID(),
    protocol: 'Modbus',
    execution: 'collector',
    endpoint: first.endpoint,
    status: 'enabled',
};
const links: string[] = [];

async function request(method: string, path: string, body?: typeof configuration) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(reply.code, 0, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert(response.ok);
}

async function createLink(body: typeof configuration): Promise<string> {
    await request('POST', '/v1/links', body);
    const [{ id }] = await db`SELECT id FROM link WHERE name=${body.name}`;
    links.push(id);
    return id;
}

try {
    await assertTwoWorkers();
    const link = await createLink(configuration);
    const path = `/v1/links/${link}`;
    await until(first.connected, 'not every committed target got one TCP connection');
    console.log('PASS committed link reached all TCP targets');

    // Block the device read after the projector has taken its repeatable-read
    // snapshot. A second commit must survive completion of that older read.
    await db.begin(async (tx) => {
        await tx`LOCK TABLE device IN ACCESS EXCLUSIVE MODE`;
        await request('PUT', path, { ...configuration, status: 'disabled' });
        await until(async () => {
            const [row] = await tx`SELECT EXISTS (
                SELECT 1 FROM pg_locks d JOIN pg_locks l USING (pid, database, locktype, mode)
                WHERE locktype='relation' AND mode='AccessShareLock'
                  AND l.relation='link'::regclass AND l.granted
                  AND d.relation='device'::regclass AND NOT d.granted
                  AND pg_backend_pid() = ANY(pg_blocking_pids(d.pid))
            ) AS waiting`;
            return row.waiting;
        }, 'runtime projection did not reach the device read');
        assert(first.connected(), 'an incomplete snapshot retired live connections');
        await request('PUT', path, { ...configuration, endpoint: latest.endpoint });
        assert(first.connected() && latest.disconnected(), 'published a partial configuration');
    });
    await until(
        () => first.disconnected() && latest.connected(),
        'a commit during projection left targets on an old configuration'
    );
    console.log('PASS all TCP connections moved to the latest configuration');

    // SQL alone must not refresh either the live view or the running collector.
    const changes = await watchTopic(redisUrl, 'link');
    try {
        await changes.settled();
        const before = changes.payloads.length;
        await db`UPDATE link SET endpoint=${first.endpoint}::jsonb WHERE id=${link}`;
        await changes.settled();
        assert.equal(changes.payloads.length, before, 'raw SQL published a link change');
        assert(latest.connected() && first.disconnected(), 'raw SQL reconfigured the collector');

        // A different link takes over the old targets. Only a full snapshot can
        // also move the original link back to its silently committed endpoint.
        const other = { ...configuration, name: crypto.randomUUID(), endpoint: latest.endpoint };
        const id = await createLink(other);
        await changes.changed();
        assert(changes.payloads.slice(before).some((ids) => ids.split(',').includes(id)));
        await until(
            () => first.connected() && latest.connected(),
            'an application change did not publish the complete link snapshot'
        );
        await request('PUT', `/v1/links/${id}`, { ...other, status: 'disabled' });
        await until(
            () => latest.disconnected() && first.connected(),
            'disabling the second link did not retire only its targets'
        );
    } finally {
        await changes.close();
    }
    console.log('PASS only application changes publish the complete configuration');
} finally {
    try {
        for (const id of links) await request('DELETE', `/v1/links/${id}`);
        await until(
            () => first.disconnected() && latest.disconnected(),
            'deleted link retained TCP connections'
        );
    } finally {
        first.stop();
        latest.stop();
        await db.close();
    }
}
