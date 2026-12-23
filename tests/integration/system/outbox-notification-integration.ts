// Only the disposable architecture fixture, never a deployed database.
import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';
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
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,lane,available_at)
        VALUES(${id},'query.changed','test',${id},'test',2,1,clock_timestamp()+make_interval(secs=>${delaySeconds}))`;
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
    await db`UPDATE sys_department SET name=name WHERE id=${crypto.randomUUID()}`;
    await Bun.sleep(5500);
    assert.equal(await checks(), idle, 'zero-row UPDATE emitted a false query change');
    console.log('PASS empty queue does not poll for dispatch work');

    const rolledBack = crypto.randomUUID();
    const rollback = new Error('intentional rollback');
    try {
        await db.begin(async (tx) => {
            await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,lane)
                VALUES(${rolledBack},'query.changed','test',${rolledBack},'test',2,1)`;
            await Bun.sleep(500);
            assert.equal(await checks(), idle, 'uncommitted INSERT woke dispatch');
            throw rollback;
        });
    } catch (error) {
        if (error !== rollback) throw error;
    }
    assert.equal((await db`SELECT id FROM outbox_event WHERE id=${rolledBack}`).length, 0);
    // Commit directly on a drained queue: the producer dies before Redis PUBLISH.
    const immediate = await insert();
    await until(() => published(immediate), 'commit without Redis PUBLISH did not wake dispatch');
    console.log('PASS commit wakes dispatch without Redis PUBLISH; rollback does not publish');

    // Cut just the coordinator's LISTEN session, not its database/Redis pools.
    const listeners = await listenerPids();
    assert.equal(listeners.length, 1, 'expected one listener across all workers');
    const missed = crypto.randomUUID();
    ids.push(missed);
    await db.begin(async (tx) => {
        const [result] = await tx`SELECT pg_terminate_backend(pid, 3000) AS stopped
            FROM pg_stat_activity WHERE pid=${listeners[0]} AND datname=current_database()
              AND usename=current_user AND application_name='iot-outbox-listener'`;
        assert.equal(result?.stopped, true);
        await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,lane)
            VALUES(${missed},'query.changed','test',${missed},'test',2,1)`;
    });
    await until(async () => {
        const reconnected = await listenerPids();
        return reconnected.length === 1 && reconnected[0] !== listeners[0];
    }, 'coordinator did not re-establish its only LISTEN session');
    await until(() => published(missed), 'LISTEN reconnect did not catch up missed commits');
    console.log('PASS listener reconnect catches up commits without Redis PUBLISH');

    // Keep the dirty row locked in this transaction so the dispatcher cannot race the assertions.
    try {
        await db.begin(async (tx) => {
            const key = crypto.randomUUID();
            const claim = crypto.randomUUID();
            await tx`INSERT INTO open_access_key(id,name,access_key_prefix,access_key_hash,created_by)
                VALUES(${key},${key},'audit',${key},${ADMIN_USER_ID})`;
            const [event] = await tx`UPDATE outbox_event SET claim_id=${claim}
                WHERE lane=1 AND aggregate_type='auth' AND aggregate_id=''
                  AND published_at IS NULL AND dead_lettered_at IS NULL RETURNING id`;
            assert(event, 'creating a key did not publish an authorization change');
            const activeClaim = async () =>
                (await tx`SELECT claim_id FROM outbox_event WHERE id=${event.id}`)[0].claim_id;
            await tx`UPDATE open_access_key SET last_used_at=now(),last_used_ip='127.0.0.1' WHERE id=${key}`;
            assert.equal(
                await activeClaim(),
                claim,
                'usage alone invalidated an authorization claim'
            );
            await tx`UPDATE open_access_key SET status='disabled',last_used_at=now() WHERE id=${key}`;
            assert.equal(
                await activeClaim(),
                null,
                'revocation did not invalidate the authorization claim'
            );
            throw rollback;
        });
    } catch (error) {
        if (error !== rollback) throw error;
    }

    const topic = `coalesce-${crypto.randomUUID()}`;
    const oldClaim = crypto.randomUUID();
    const dirty = await db.begin(async (tx) => {
        await tx`SELECT enqueue_query_change(${topic}, ARRAY['b','a','b'], 'INSERT')`;
        await tx`UPDATE outbox_event SET attempts=1,available_at=now()+interval '1 minute'
            WHERE aggregate_type=${topic} AND aggregate_id='b'`;
        await tx`SELECT enqueue_query_change(${topic}, ARRAY['c','b','c'], 'UPDATE') FROM generate_series(1,1000)`;
        const rows =
            await tx`SELECT id,aggregate_id,attempts,available_at=now()+interval '1 minute' AS delayed
            FROM outbox_event WHERE aggregate_type=${topic} ORDER BY aggregate_id`;
        assert.deepEqual(
            rows.map((row) => row.aggregate_id),
            ['a', 'b', 'c']
        );
        assert.equal(rows[1].attempts, 1);
        assert.equal(rows[1].delayed, true, 'coalescing bypassed retry backoff');
        await tx`UPDATE outbox_event SET claim_id=${oldClaim},available_at=now()+interval '60 seconds'
            WHERE aggregate_type=${topic}`;
        return rows;
    });
    ids.push(...dirty.map((row) => row.id));
    // The claim is committed before the next writer invalidates it. A late
    // acknowledgement can still complete its neighbours, but not the new change.
    await db`SELECT enqueue_query_change(${topic}, ARRAY['b','b'], 'DELETE')`;
    const stale = await db`UPDATE outbox_event SET published_at=now(),claim_id=NULL
        WHERE aggregate_type=${topic} AND claim_id=${oldClaim} RETURNING aggregate_id`;
    assert.deepEqual(stale.map((row) => row.aggregate_id).sort(), ['a', 'c']);
    await until(() => published(dirty[1].id), 'new change was lost to a stale claim');
    const abandoned = crypto.randomUUID();
    ids.push(abandoned);
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,lane,claim_id,available_at)
        VALUES(${abandoned},'query.changed',${topic},'d','test',2,1,${oldClaim},now()+interval '1 second')`;
    await until(() => published(abandoned), 'abandoned claim was not recovered at expiry');
    console.log('PASS duplicate ids, retry backoff, stale claim and worker crash recovery');

    const entityTopic = `test-${crypto.randomUUID()}`;
    const wholeTopic = `test-${crypto.randomUUID()}`;
    const entityId = crypto.randomUUID();
    const liveSubscriber = new Bun.RedisClient(redisUrl);
    const receivedTopics: Record<string, string> = {};
    try {
        for (const name of [entityTopic, wholeTopic]) {
            const channel = sharedChannel(redisUrl, `live:topic:${name}`);
            await liveSubscriber.subscribe(channel, (payload) => {
                receivedTopics[name] = payload;
            });
        }
        const events = await db.begin(async (tx) => {
            await tx`SELECT enqueue_query_change(${entityTopic}, ARRAY[${entityId},${entityId}]::text[], 'UPDATE')`;
            await tx`SELECT enqueue_query_change(${wholeTopic}, ARRAY['',''], 'DELETE')`;
            return tx`SELECT id FROM outbox_event WHERE aggregate_type IN (${entityTopic},${wholeTopic})`;
        });
        ids.push(...events.map((row) => row.id));
        assert.equal(events.length, 2);
        await until(
            async () =>
                entityTopic in receivedTopics &&
                wholeTopic in receivedTopics &&
                (await published(events[0].id)) &&
                (await published(events[1].id)),
            'query changes were not dispatched'
        );
        assert.equal(receivedTopics[entityTopic], entityId);
        assert.equal(receivedTopics[wholeTopic], '');
    } finally {
        await liveSubscriber.unsubscribe().catch(() => {});
        liveSubscriber.close();
    }
    console.log('PASS query changes publish one entity or the whole topic');

    // Reverse the physical insertion order. Claiming updates available_at to
    // the lease deadline, but publication must still use the original order.
    const orderedTopic = `ordered-${crypto.randomUUID()}`;
    const received: string[] = [];
    const subscriber = new Bun.RedisClient(redisUrl);
    try {
        await subscriber.subscribe(sharedChannel(redisUrl, `live:topic:${orderedTopic}`), (id) => {
            received.push(id);
        });
        const batch = await db`INSERT INTO outbox_event
            (id,event_type,aggregate_type,aggregate_id,action,schema_version,lane,available_at)
            SELECT gen_random_uuid(),'query.changed',${orderedTopic},n::text,'test',2,1,
                   now() - make_interval(secs => 10 - n)
            FROM generate_series(5,1,-1) AS n RETURNING id`;
        ids.push(...batch.map((row) => row.id));
        await until(() => received.length >= batch.length, 'ordered delivery did not drain');
        assert.deepEqual(received, ['1', '2', '3', '4', '5']);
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
    const receiptConsumer = `alert-test:${crypto.randomUUID()}`;
    await redis.send('SET', [lease, temporaryHolder, 'PX', '15000']);
    try {
        await until(
            async () => !(await coordinatorActive()) && (await listenerPids()).length === 0,
            'former holder did not yield the lease and close LISTEN',
            10000
        );
        recovering = await insert();
        await db`INSERT INTO outbox_consumer_receipt(event_id,consumer_name,processed_at)
            SELECT gen_random_uuid(),${receiptConsumer},
                   CASE WHEN n=0 THEN now() ELSE now()-interval '40 days' END
            FROM generate_series(0,2001) n`;
        const [cleanup] = await db`SELECT prune_outbox(30) AS delay`;
        assert.equal(Number(cleanup.delay), 100, 'overdue receipt backlog must be resumed');
        assert.equal(
            Number(
                (
                    await db`SELECT count(*) AS remaining FROM outbox_consumer_receipt WHERE consumer_name=${receiptConsumer}`
                )[0].remaining
            ),
            1002,
            'one cleanup must remove only a bounded batch'
        );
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
    await until(async () => {
        const remaining = await db`SELECT processed_at > now()-interval '30 days' AS fresh
            FROM outbox_consumer_receipt WHERE consumer_name=${receiptConsumer}`;
        return remaining.length === 1 && remaining[0].fresh;
    }, 'coordinator must resume expired receipts without another delivery');
    await db`DELETE FROM outbox_consumer_receipt WHERE consumer_name=${receiptConsumer}`;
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
        await tx`INSERT INTO outbox_consumer_receipt(consumer_name,event_id,processed_at)
            VALUES('test',${immediate},now()-interval '40 days'),('test',${retryId},now())`;
        await tx`SELECT prune_outbox(30)`;
        const retained =
            await tx`SELECT id FROM outbox_event WHERE id IN (${immediate},${retryId},${exhaustedId},${pendingId})`;
        assert.deepEqual(
            retained.map((row) => row.id).sort(),
            [retryId, exhaustedId, pendingId].sort()
        );
        const receipts =
            await tx`SELECT event_id FROM outbox_consumer_receipt WHERE consumer_name='test'`;
        assert.deepEqual(
            receipts.map((row) => row.event_id),
            [retryId]
        );
        const [counts] = await tx`SELECT
            (SELECT sum(pending) FROM outbox_count) = count(*) FILTER(WHERE dead_lettered_at IS NULL) AS pending,
            (SELECT sum(dead) FROM outbox_count) = count(*) FILTER(WHERE dead_lettered_at IS NOT NULL) AS dead
            FROM outbox_event WHERE published_at IS NULL`;
        assert.equal(counts.pending, true);
        assert.equal(counts.dead, true);
        await tx`DELETE FROM outbox_consumer_receipt WHERE consumer_name='test' AND event_id=${retryId}`;
        await tx`DELETE FROM outbox_event WHERE id=${pendingId}`;
    });
    console.log('PASS retention protects retries and dead letters; counters reconcile');
    console.log('PASS publish retry, exponential backoff, recovery and dead-letter boundary');
} finally {
    await restoreSessionStream();
    if (ids.length) await db`DELETE FROM outbox_event WHERE id IN ${db(ids)}`;
    await db.close();
    redis.close();
}
