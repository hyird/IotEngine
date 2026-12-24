// Only the disposable architecture fixture, never a deployed database.
import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID, until } from '../../fixtures/integration/integration-helpers-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const ids: string[] = [];
const activeSessionKey = 'iot:open-access:session:active';
const savedSessionKey = `iot:test:outbox:session:${crypto.randomUUID()}`;
let sessionKeyReplaced = false;
async function restoreSessionKey() {
    if (!sessionKeyReplaced) return;
    await redis.send('EVAL', [
        "redis.call('DEL', KEYS[1]); if redis.call('EXISTS', KEYS[2]) == 1 then redis.call('RENAME', KEYS[2], KEYS[1]) end; return 1",
        '2',
        activeSessionKey,
        savedSessionKey,
    ]);
    sessionKeyReplaced = false;
}
async function published(id: string) {
    const rows = await db`SELECT published_at IS NOT NULL AS done FROM outbox_event WHERE id=${id}`;
    return rows[0]?.done === true;
}
async function listeners() {
    return db`SELECT a.pid, EXISTS (
        SELECT FROM pg_locks l WHERE l.pid=a.pid AND l.locktype='advisory'
          AND l.granted AND l.mode='ExclusiveLock' AND l.objsubid=1
          AND ((l.classid::bigint << 32) | l.objid::bigint)=5282804697543808083
    ) AS locked FROM pg_stat_activity a
    WHERE a.datname=current_database() AND a.usename=current_user
      AND a.application_name='iot-outbox-listener' AND a.state='idle'`;
}
async function insert(delaySeconds = 0) {
    const id = crypto.randomUUID();
    ids.push(id);
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at)
        VALUES(${id},'config.changed','test',${id},'test',1,clock_timestamp()+make_interval(secs=>${delaySeconds}))`;
    return id;
}
async function dispatchActive() {
    const response = await fetch(apiBase + '/internal/metrics', {
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200);
    const text = await response.text();
    const matches = [
        ...text.matchAll(/^iot_engine_outbox_dispatch_active(?:\{[^}]*\})?\s+(\d+)/gm),
    ];
    return matches.reduce((sum, match) => sum + Number(match[1]), 0) === 1;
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
    await until(dispatchActive, 'expected one active outbox dispatcher');
    await until(
        async () =>
            (
                await db`SELECT count(*)::int AS n FROM outbox_event
        WHERE published_at IS NULL AND dead_lettered_at IS NULL`
            )[0].n === 0,
        'fixture outbox did not drain'
    );
    // A local heartbeat must not dispatch or poll an empty queue.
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

    // Cut just the LISTEN session. Its replacement must also hold the process lock
    // before resuming delivery, refreshing views and pruning the overdue backlog.
    const initial = await listeners();
    assert.equal(initial.length, 1, 'expected one listener across all workers');
    assert.equal(initial[0].locked, true, 'LISTEN session does not hold the process lock');
    const missed = crypto.randomUUID();
    ids.push(missed);
    const expiredTopic = `expired-${crypto.randomUUID()}`;
    const devices = await watchTopic(redisUrl, 'device');
    const targets = await watchTopic(redisUrl, 'delivery-target');
    try {
        await db.begin(async (tx) => {
            await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,published_at)
                SELECT gen_random_uuid(),'config.changed',${expiredTopic},n::text,'test',1,
                       CASE WHEN n=0 THEN now() ELSE now()-interval '40 days' END
                FROM generate_series(0,2001) n`;
            const [cleanup] = await tx`SELECT prune_outbox(30) AS delay`;
            assert.equal(Number(cleanup.delay), 100, 'overdue backlog must be resumed');
            const [remaining] = await tx`SELECT count(*)::int AS n FROM outbox_event
                WHERE aggregate_type=${expiredTopic}`;
            assert.equal(remaining.n, 1002, 'one cleanup must remove only a bounded batch');

            const [result] = await tx`SELECT pg_terminate_backend(pid, 3000) AS stopped
                FROM pg_stat_activity WHERE pid=${initial[0].pid} AND datname=current_database()
                  AND usename=current_user AND application_name='iot-outbox-listener'`;
            assert.equal(result?.stopped, true);
            await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
                VALUES(${missed},'config.changed','test',${missed},'test',1)`;
        });
        await until(async () => {
            const next = await listeners();
            return next.length === 1 && next[0].pid !== initial[0].pid && next[0].locked;
        }, 'dispatcher did not restore its only LISTEN session and process lock');
        await until(() => published(missed), 'LISTEN reconnect did not catch up missed commits');
        await Promise.all([devices.changed(), targets.changed()]);
        assert(devices.payloads.includes(''), 'LISTEN reconnect did not refresh devices');
        assert(targets.payloads.includes(''), 'LISTEN reconnect did not refresh delivery targets');
        await until(async () => {
            const [remaining] = await db`SELECT count(*)::int AS n FROM outbox_event
                WHERE aggregate_type=${expiredTopic}`;
            return remaining.n === 1;
        }, 'dispatcher did not resume expired events without another delivery');
        await until(dispatchActive, 'dispatcher did not recover after reconnect');
        const health = await fetch(`${apiBase}/internal/health/ready`, {
            signal: AbortSignal.timeout(5000),
        });
        assert.equal(health.status, 200);
        assert.equal((await health.json()).components.outbox.state, 'ready');
    } finally {
        await Promise.all([devices.close(), targets.close()]);
        await db`DELETE FROM outbox_event WHERE aggregate_type=${expiredTopic}`;
    }
    console.log('PASS listener reconnect restores exclusivity, delivery, views and cleanup');

    const auth = await watchTopic(redisUrl, 'auth');
    const access = await watchTopic(redisUrl, 'access');
    const key = crypto.randomUUID();
    try {
        await db`INSERT INTO open_access_key(id,name,access_key_prefix,access_key_hash,created_by)
            VALUES(${key},${key},'audit',${key},${ADMIN_USER_ID})`;
        await auth.changed();
        const created = auth.payloads.length;
        await access.settled();
        const grants = access.payloads.length;
        await db`INSERT INTO open_delivery_target(id,access_key_id,kind,name,url)
            VALUES(${key},${key},'webhook','audit','http://127.0.0.1/test')`;
        await db`UPDATE open_delivery_target SET last_triggered_at=now() WHERE id=${key}`;
        await db`INSERT INTO open_access_log(id,access_key_id,direction,action,status)
            VALUES(${key},${key},'pull','device-list','success')`;
        await db`UPDATE open_access_key SET last_used_at=now(),last_used_ip='127.0.0.1' WHERE id=${key}`;
        await db`UPDATE sys_department SET name=name WHERE id=${crypto.randomUUID()}`;
        await Promise.all([auth.settled(), access.settled()]);
        assert.equal(auth.payloads.length, created, 'usage or an empty update refreshed grants');
        assert.equal(access.payloads.length, grants, 'audit or delivery refreshed access sessions');
        await db`UPDATE open_access_key SET status='disabled',last_used_at=now() WHERE id=${key}`;
        await auth.changed();
    } finally {
        await db`DELETE FROM open_access_log WHERE id=${key}`;
        await db`DELETE FROM open_access_key WHERE id=${key}`;
        await Promise.all([auth.close(), access.close()]);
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
    console.log('PASS unfinished delivery returns to the queue at its deadline');

    // Reverse the physical insertion order. Claiming updates available_at to
    // the lease deadline, but publication must still use the original order.
    const sessions = Array.from({ length: 213 }, () => crypto.randomUUID());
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
                   now() - make_interval(secs => (${sessions.length + 1}::bigint - s.n)::float8)
            FROM jsonb_array_elements_text(${JSON.stringify(sessions)}::text::jsonb) WITH ORDINALITY AS s(id,n)
            ORDER BY s.n DESC RETURNING id`;
        const batchIds = batch.map((row) => row.id);
        ids.push(...batchIds);
        await until(() => received.length >= sessions.length, 'ordered delivery did not drain');
        assert.deepEqual(received, sessions);
        await until(async () => {
            const [pending] = await db`SELECT count(*)::int AS n FROM outbox_event
                WHERE id IN ${db(batchIds)} AND published_at IS NULL`;
            return pending.n === 0;
        }, 'last ordered batch was not acknowledged');
        const unsettled = await db`SELECT id FROM outbox_event WHERE id IN ${db(batchIds)}
            AND (attempts <> 1 OR claim_id IS NOT NULL OR last_error IS NOT NULL)`;
        assert.equal(unsettled.length, 0, 'delivery left a claim or counted a duplicate attempt');
        console.log('PASS ordered delivery and settlement across batches');

        // Hold a real debug expiry after publication of two earlier revocations.
        // The claim must already be committed. Change one owner and expire the
        // other before the old batch can ACK, with no artificial dispatch hooks.
        const replaced = crypto.randomUUID();
        const elapsed = crypto.randomUUID();
        const barrier = crypto.randomUUID();
        const vpn = crypto.randomUUID();
        const newOwner = crypto.randomUUID();
        ids.push(replaced, elapsed, barrier, vpn);
        sessions.push(replaced, elapsed);
        received.length = 0;
        await db.begin(async (tx) => {
            await tx`SELECT pg_advisory_xact_lock(5282804697543808077)`;
            await db`INSERT INTO outbox_event
                (id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at) VALUES
                (${replaced},'auth.revoked','session',${replaced},'revoke',1,now()-interval '2 seconds'),
                (${elapsed},'auth.revoked','session',${elapsed},'revoke',1,now()-interval '1 second'),
                (${barrier},'debug.expire','device',${barrier},'expire',1,now())`;
            await until(async () => {
                const waiting = await tx`SELECT 1 FROM pg_locks WHERE locktype='advisory'
                    AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`;
                return waiting.length > 0 && received.length === 2;
            }, 'expiry did not reach the acquisition fence after both revocations');
            const claimed =
                await tx`SELECT id FROM outbox_event WHERE id IN (${replaced},${elapsed},${barrier})
                AND published_at IS NULL AND claim_id IS NOT NULL FOR UPDATE NOWAIT`;
            assert.equal(claimed.length, 3, 'claim was not committed before the external actions');
            await tx`UPDATE outbox_event SET claim_id=${newOwner},available_at=now()+interval '1 hour'
                WHERE id=${replaced}`;
            await tx`UPDATE outbox_event SET available_at=clock_timestamp()-interval '1 second'
                WHERE id=${elapsed}`;

            // A new VPN notification cannot wait behind the blocked business lane.
            await db`INSERT INTO outbox_event
                (id,event_type,aggregate_type,aggregate_id,action,schema_version,attempts)
                VALUES(${vpn},'edge-capability','vpn',${vpn},'test',1,19)`;
            await until(
                async () => {
                    const [row] =
                        await db`SELECT attempts,dead_lettered_at FROM outbox_event WHERE id=${vpn}`;
                    return row.attempts === 20 && row.dead_lettered_at !== null;
                },
                'business delivery blocked an independent VPN action',
                3000
            );
        });
        await until(
            async () =>
                (await published(barrier)) && (await published(elapsed)) && received.length >= 3,
            'expired item did not return to delivery alongside its previous settlement'
        );
        assert.deepEqual(received, [replaced, elapsed, elapsed]);
        const [untouched] =
            await db`SELECT claim_id,attempts,published_at FROM outbox_event WHERE id=${replaced}`;
        assert.equal(untouched.claim_id, newOwner);
        assert.equal(untouched.attempts, 0);
        assert.equal(untouched.published_at, null);
        await db`UPDATE outbox_event SET available_at=now() WHERE id=${replaced}`;
        await until(() => published(replaced), 'replacement claim did not recover at expiry');
        console.log('PASS stale and expired settlements are fenced; VPN progresses independently');
    } finally {
        await subscriber.unsubscribe().catch(() => {});
        subscriber.close();
    }

    // A mixed commit must arm both lanes. Advancing only the VPN item later
    // must replace its old timer without a business notification to help it.
    const future = crypto.randomUUID();
    const vpnFirst = crypto.randomUUID();
    const vpnFuture = crypto.randomUUID();
    ids.push(future, vpnFirst, vpnFuture);
    await db`INSERT INTO outbox_event
        (id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at) VALUES
        (${future},'config.changed','test',${future},'test',1,clock_timestamp()+interval '2 seconds'),
        (${vpnFirst},'config.changed','vpn',${vpnFirst},'test',1,clock_timestamp()+interval '1 second'),
        (${vpnFuture},'config.changed','vpn',${vpnFuture},'test',1,clock_timestamp()+interval '1 hour')`;
    await Bun.sleep(500);
    assert.equal(await published(future), false, 'future event published before its deadline');
    await until(() => published(vpnFirst), 'mixed commit did not wake its first VPN deadline');
    await until(() => published(future), 'future event stranded without a new notification');
    assert.equal(
        await published(vpnFuture),
        false,
        'business deadline published a future VPN event'
    );
    const [advanced] =
        await db`UPDATE outbox_event SET available_at=clock_timestamp()+interval '1 second'
        WHERE id=${vpnFuture} RETURNING available_at::text AS due`;
    await until(() => published(vpnFuture), 'advanced VPN deadline did not wake its own lane');
    const [delivered] = await db`SELECT published_at >= ${advanced.due}::timestamptz AS on_time,
        attempts,claim_id FROM outbox_event WHERE id=${vpnFuture}`;
    assert.equal(delivered.on_time, true, 'VPN event published before its updated deadline');
    assert.equal(delivered.attempts, 1);
    assert.equal(delivered.claim_id, null);
    console.log('PASS independent business and VPN deadlines wake without another insert');

    const locked = await insert(1);
    await db.begin(async (tx) => {
        await tx`SELECT id FROM outbox_event WHERE id=${locked} FOR UPDATE`;
        await Bun.sleep(1500);
        assert.equal(await published(locked), false);
    });
    await until(() => published(locked), 'row skipped while locked was stranded after unlock');
    console.log('PASS concurrent row lock release does not strand pending work');

    // A list in place of the active session version makes the real projection GET
    // fail with WRONGTYPE. Restore the original pointer before the retry.
    await redis.send('EVAL', [
        "if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('RENAME', KEYS[1], KEYS[2]) end; return redis.call('RPUSH', KEYS[1], 'outbox-test')",
        '2',
        activeSessionKey,
        savedSessionKey,
    ]);
    sessionKeyReplaced = true;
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
    await restoreSessionKey();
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
    await restoreSessionKey();
    if (ids.length) await db`DELETE FROM outbox_event WHERE id IN ${db(ids)}`;
    await db.close();
    redis.close();
}
