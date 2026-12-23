// Only the disposable architecture fixture, never a deployed database.
import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const ids: string[] = [];
const sessionStream = 'iot:channel:open-access:session-change';
const savedSessionStream = `iot:test:outbox:session:${crypto.randomUUID()}`;
let liveStreamPaused = false;
async function restoreSessionStream() {
    if (!liveStreamPaused) return;
    await redis.send('EVAL', [
        "redis.call('DEL', KEYS[1]); if redis.call('EXISTS', KEYS[2]) == 1 then redis.call('RENAME', KEYS[2], KEYS[1]) end; return 1",
        '2',
        sessionStream,
        savedSessionStream,
    ]);
    liveStreamPaused = false;
}
async function published(id: string) {
    const rows = await db`SELECT published_at IS NOT NULL AS done FROM outbox_event WHERE id=${id}`;
    return rows[0]?.done === true;
}
async function listenerPids() {
    const rows = await db`SELECT pid FROM pg_stat_activity
        WHERE datname=current_database() AND usename=current_user
          AND application_name='iot-outbox-listener' AND state='idle'`;
    return rows.map((row) => Number(row.pid));
}
async function insert(delaySeconds = 0) {
    const id = crypto.randomUUID();
    ids.push(id);
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at)
        VALUES(${id},'config.changed','test',${id},'test',1,clock_timestamp()+make_interval(secs=>${delaySeconds}))`;
    return id;
}
async function coordinatorActive() {
    const response = await fetch(apiBase + '/internal/metrics', {
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200);
    const text = await response.text();
    const matches = [
        ...text.matchAll(/^iot_engine_outbox_coordinator_active(?:\{[^}]*\})?\s+(\d+)/gm),
    ];
    return matches.reduce((sum, match) => sum + Number(match[1]), 0) >= 1;
}
async function checks() {
    const response = await fetch(apiBase + '/internal/metrics', {
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200);
    const text = await response.text();
    const matches = [
        ...text.matchAll(/^iot_engine_outbox_dispatch_checks_total(?:\{[^}]*\})?\s+(\d+)/gm),
    ];
    assert(matches.length > 0, 'outbox dispatch counter is missing');
    return matches.reduce((sum, match) => sum + Number(match[1]), 0);
}

try {
    await until(() => coordinatorActive(), 'outbox coordinator lease not established');
    await until(
        async () =>
            (
                await db`SELECT count(*)::int AS n FROM outbox_event
        WHERE published_at IS NULL AND dead_lettered_at IS NULL`
            )[0].n === 0,
        'fixture outbox did not drain'
    );
    // Statistics timers still run, but an empty queue must not cause dispatch SQL.
    // Worker metrics are exported in five-second snapshots.
    await Bun.sleep(5500);
    const idle = await checks();
    await Bun.sleep(5500);
    assert.equal(await checks(), idle, 'empty outbox is still periodically dispatched');
    console.log('PASS empty queue does not poll for dispatch work');

    const rolledBack = crypto.randomUUID();
    const rollback = new Error('intentional rollback');
    try {
        await db.begin(async (tx) => {
            await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
                VALUES(${rolledBack},'config.changed','test',${rolledBack},'test',1)`;
            await Bun.sleep(500);
            assert.equal(await checks(), idle, 'uncommitted INSERT woke dispatch');
            throw rollback;
        });
    } catch (error) {
        if (error !== rollback) throw error;
    }
    assert.equal((await db`SELECT id FROM outbox_event WHERE id=${rolledBack}`).length, 0);
    const immediate = await insert();
    await until(() => published(immediate), 'commit did not wake dispatch');
    console.log('PASS commit wakes dispatch; rollback does not publish');

    // Cut just the coordinator's LISTEN session, not its database/Redis pools.
    const listeners = await listenerPids();
    assert.equal(listeners.length, 1, 'expected one listener across all workers');
    const missed = crypto.randomUUID();
    ids.push(missed);
    const devices = await watchTopic(redisUrl, 'device');
    await db.begin(async (tx) => {
        const [result] = await tx`SELECT pg_terminate_backend(pid, 3000) AS stopped
            FROM pg_stat_activity WHERE pid=${listeners[0]} AND datname=current_database()
              AND usename=current_user AND application_name='iot-outbox-listener'`;
        assert.equal(result?.stopped, true);
        await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
            VALUES(${missed},'config.changed','test',${missed},'test',1)`;
    });
    await until(async () => {
        const reconnected = await listenerPids();
        return reconnected.length === 1 && reconnected[0] !== listeners[0];
    }, 'coordinator did not re-establish its only LISTEN session');
    await until(() => published(missed), 'LISTEN reconnect did not catch up missed commits');
    await devices.changed();
    assert(devices.payloads.includes(''), 'LISTEN reconnect did not refresh missed query changes');
    await devices.close();
    console.log('PASS listener reconnect catches up commits and refreshes every view');

    const auth = await watchTopic(redisUrl, 'auth');
    const key = crypto.randomUUID();
    try {
        await db`INSERT INTO open_access_key(id,name,access_key_prefix,access_key_hash,created_by)
            VALUES(${key},${key},'audit',${key},${ADMIN_USER_ID})`;
        await auth.changed();
        const created = auth.payloads.length;
        await db`UPDATE open_access_key SET last_used_at=now(),last_used_ip='127.0.0.1' WHERE id=${key}`;
        await db`UPDATE sys_department SET name=name WHERE id=${crypto.randomUUID()}`;
        await auth.settled();
        assert.equal(auth.payloads.length, created, 'usage or an empty update refreshed grants');
        await db`UPDATE open_access_key SET status='disabled',last_used_at=now() WHERE id=${key}`;
        await auth.changed();
    } finally {
        await db`DELETE FROM open_access_key WHERE id=${key}`;
        await auth.close();
    }
    console.log('PASS only authorization changes refresh grants');

    const topic = `test-${crypto.randomUUID()}`;
    const changes = await watchTopic(redisUrl, topic);
    try {
        const [first, second] = [crypto.randomUUID(), crypto.randomUUID()].sort();
        await db`SELECT notify_query_change(${topic}, ARRAY[${second},${first},${second}]::text[])`;
        await changes.changed();
        assert.deepEqual(changes.payloads.splice(0), [`${first},${second}`]);
        await db
            .begin(async (tx) => {
                await tx`SELECT notify_query_change(${topic}, ARRAY[${first}]::text[])`;
                throw rollback;
            })
            .catch((error) => assert.equal(error, rollback));
        await db`SELECT notify_query_change(${topic}, array_agg(gen_random_uuid()::text)) FROM generate_series(1,1000)`;
        await until(() => changes.payloads.length > 0, 'an oversized change was not published');
        assert.deepEqual(
            changes.payloads,
            [''],
            'an oversized change must refresh the whole topic'
        );
    } finally {
        await changes.close();
    }
    console.log('PASS query changes publish distinct entities or the whole topic');

    const abandoned = crypto.randomUUID();
    ids.push(abandoned);
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,claim_id,available_at)
        VALUES(${abandoned},'config.changed','test','d','test',1,${crypto.randomUUID()},now()+interval '1 second')`;
    await until(() => published(abandoned), 'abandoned claim was not recovered at expiry');
    console.log('PASS a crashed holder releases its claim at expiry');

    // Reverse the physical insertion order. Claiming updates available_at to
    // the lease deadline, but publication must still use the original order.
    const sessions = Array.from({ length: 5 }, () => crypto.randomUUID());
    const received: string[] = [];
    const subscriber = new Bun.RedisClient(redisUrl);
    try {
        await subscriber.subscribe(sharedChannel(redisUrl, 'auth:revoke'), (event) => {
            const session = event.replace('session:', '');
            if (sessions.includes(session)) received.push(session);
        });
        const batch = await db`INSERT INTO outbox_event
            (id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at)
            SELECT gen_random_uuid(),'auth.revoked','session',s.id,'revoke',1,
                   now() - make_interval(secs => (10 - s.n)::float8)
            FROM jsonb_array_elements_text(${JSON.stringify(sessions)}::text::jsonb) WITH ORDINALITY AS s(id,n)
            ORDER BY s.n DESC RETURNING id`;
        ids.push(...batch.map((row) => row.id));
        await until(() => received.length >= sessions.length, 'ordered delivery did not drain');
        assert.deepEqual(received, sessions);
    } finally {
        await subscriber.unsubscribe().catch(() => {});
        subscriber.close();
    }

    const future = await insert(2);
    await Bun.sleep(500);
    assert.equal(await published(future), false, 'future event published before its deadline');
    await until(() => published(future), 'future event stranded without a new notification');
    console.log('PASS durable future deadline wakes dispatch without another insert');

    const locked = await insert(1);
    await db.begin(async (tx) => {
        await tx`SELECT id FROM outbox_event WHERE id=${locked} FOR UPDATE`;
        await Bun.sleep(1500);
        assert.equal(await published(locked), false);
    });
    await until(() => published(locked), 'row skipped while locked was stranded after unlock');
    console.log('PASS concurrent row lock release does not strand pending work');

    const lease = 'iot:coordinator:outbox:lease';
    const temporaryHolder = crypto.randomUUID();
    let recovering: string;
    const expiredTopic = `expired-${crypto.randomUUID()}`;
    const expiredEvents = async () =>
        Number(
            (
                await db`SELECT count(*) AS n FROM outbox_event WHERE aggregate_type=${expiredTopic}`
            )[0].n
        );
    await redis.send('SET', [lease, temporaryHolder, 'PX', '15000']);
    try {
        await until(
            async () => !(await coordinatorActive()) && (await listenerPids()).length === 0,
            'former holder did not yield the lease and close LISTEN',
            10000
        );
        recovering = await insert();
        await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,published_at)
            SELECT gen_random_uuid(),'config.changed',${expiredTopic},n::text,'test',1,
                   CASE WHEN n=0 THEN now() ELSE now()-interval '40 days' END
            FROM generate_series(0,2001) n`;
        const [cleanup] = await db`SELECT prune_outbox(30) AS delay`;
        assert.equal(Number(cleanup.delay), 100, 'overdue backlog must be resumed');
        assert.equal(await expiredEvents(), 1002, 'one cleanup must remove only a bounded batch');
    } finally {
        await redis.send('EVAL', [
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end; return 0",
            '1',
            lease,
            temporaryHolder,
        ]);
    }
    await until(
        () => published(recovering),
        'reacquired coordinator did not catch up durable work',
        15000
    );
    await until(() => coordinatorActive(), 'coordinator lease did not recover', 10000);
    assert.equal((await listenerPids()).length, 1, 'lease handover leaked a LISTEN session');
    await until(
        async () => (await expiredEvents()) === 1,
        'coordinator must resume expired events without another delivery'
    );
    await db`DELETE FROM outbox_event WHERE aggregate_type=${expiredTopic}`;
    console.log('PASS coordinator failover/reacquire catches up committed events');

    // This fixture owns Redis. Temporarily make the destination reject XADD to
    // exercise the actual failure update, backoff and terminal attempt boundary.
    await redis.send('EVAL', [
        "if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('RENAME', KEYS[1], KEYS[2]) end; redis.call('SET', KEYS[1], 'outbox-test'); return 1",
        '2',
        sessionStream,
        savedSessionStream,
    ]);
    liveStreamPaused = true;
    const retryId = crypto.randomUUID();
    ids.push(retryId);
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
        VALUES(${retryId},'config.changed','access_key',${retryId},'test',1)`;
    await until(async () => {
        const rows = await db`SELECT attempts, last_error, published_at,
            extract(epoch FROM (available_at - occurred_at))::float8 AS delay
            FROM outbox_event WHERE id=${retryId}`;
        if (rows[0].attempts === 0) return false;
        assert.equal(rows[0].attempts, 1);
        assert.equal(rows[0].published_at, null);
        assert.match(rows[0].last_error, /WRONGTYPE/);
        assert(rows[0].delay >= 1 && rows[0].delay < 3, 'first retry must wait one second');
        return true;
    }, 'failed publish did not persist its retry');
    const exhaustedId = crypto.randomUUID();
    ids.push(exhaustedId);
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,attempts)
        VALUES(${exhaustedId},'config.changed','access_key',${exhaustedId},'test',1,19)`;
    await until(async () => {
        const rows = await db`SELECT attempts, published_at, dead_lettered_at,
            extract(epoch FROM (available_at - dead_lettered_at))::float8 AS delay
            FROM outbox_event WHERE id=${exhaustedId}`;
        if (rows[0].dead_lettered_at === null) return false;
        assert.equal(rows[0].attempts, 20);
        assert.equal(rows[0].published_at, null);
        assert.equal(rows[0].delay, 256);
        return true;
    }, 'twentieth failed attempt was not dead-lettered');
    await restoreSessionStream();
    await until(
        () => published(retryId),
        'recovered destination did not publish the retried event'
    );
    const retried = await db`SELECT attempts, last_error FROM outbox_event WHERE id=${retryId}`;
    assert(retried[0].attempts >= 2);
    assert.equal(retried[0].last_error, null);
    assert.equal(await published(exhaustedId), false);
    await db.begin(async (tx) => {
        await tx`UPDATE outbox_event SET published_at=now()-interval '40 days' WHERE id=${immediate}`;
        await tx`UPDATE outbox_event SET dead_lettered_at=now()-interval '40 days' WHERE id=${exhaustedId}`;
        const pendingId = crypto.randomUUID();
        await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,occurred_at,available_at,attempts)
            VALUES(${pendingId},'config.changed','device',${pendingId},'test',1,now()-interval '40 days',now()+interval '1 day',4)`;
        await tx`SELECT prune_outbox(30)`;
        const retained =
            await tx`SELECT id FROM outbox_event WHERE id IN (${immediate},${retryId},${exhaustedId},${pendingId})`;
        assert.deepEqual(
            retained.map((row) => row.id).sort(),
            [retryId, exhaustedId, pendingId].sort()
        );
        await tx`DELETE FROM outbox_event WHERE id=${pendingId}`;
    });
    console.log('PASS retention protects retries and dead letters');
    console.log('PASS publish retry, exponential backoff, recovery and dead-letter boundary');
} finally {
    await restoreSessionStream();
    if (ids.length) await db`DELETE FROM outbox_event WHERE id IN ${db(ids)}`;
    await db.close();
    redis.close();
}
