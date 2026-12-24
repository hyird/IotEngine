import assert from 'node:assert/strict';
import { databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    assertTwoWorkers,
    collectorPeers,
} from '../../fixtures/integration/collector-links.fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const link = crypto.randomUUID();
const first = collectorPeers();
const latest = collectorPeers();

try {
    await assertTwoWorkers();
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by)
        VALUES(${link},${link},'Modbus',${first.endpoint}::jsonb,'enabled','collector',${ADMIN_USER_ID})`;
    await until(first.connected, 'not every committed target got one TCP connection');
    console.log('PASS committed link reached all TCP targets');

    // Block the device read after the projector has taken its repeatable-read
    // snapshot. A second commit must survive completion of that older read.
    await db.begin(async (tx) => {
        await tx`LOCK TABLE device IN ACCESS EXCLUSIVE MODE`;
        await db`UPDATE link SET status='disabled' WHERE id=${link}`;
        await until(async () => {
            const [row] = await tx`SELECT EXISTS (
                SELECT 1 FROM pg_locks
                WHERE relation='device'::regclass AND NOT granted AND mode='AccessShareLock'
                  AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
            ) AS waiting`;
            return row.waiting;
        }, 'runtime projection did not reach the device read');
        assert(first.connected(), 'an incomplete snapshot retired live connections');
        await db`UPDATE link SET endpoint=${latest.endpoint}::jsonb,status='enabled' WHERE id=${link}`;
    });
    await until(
        () => first.disconnected() && latest.connected(),
        'a commit during projection left targets on an old configuration'
    );
    console.log('PASS all TCP connections moved to the latest configuration');

    // Commit silently, then drop LISTEN. Recovery must not depend on a race
    // between the commit and subscription, or on a new notification.
    await db.begin(async (tx) => {
        await tx`ALTER TABLE link DISABLE TRIGGER live`;
        await tx`UPDATE link SET endpoint=${first.endpoint}::jsonb WHERE id=${link}`;
        await tx`ALTER TABLE link ENABLE TRIGGER live`;
    });
    const stopped = await db`SELECT pg_terminate_backend(pid, 3000) AS stopped
        FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user
          AND application_name='iot-outbox-listener'`;
    assert.equal(stopped.length, 1, 'expected one configuration listener');
    assert.equal(stopped[0].stopped, true);
    await until(
        () => latest.disconnected() && first.connected(),
        'LISTEN reconnect did not recover a missed configuration update'
    );
    console.log('PASS reconnect reapplies configuration without a notification');
} finally {
    try {
        await db`DELETE FROM link WHERE id=${link}`;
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
