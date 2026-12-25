// Only the disposable architecture fixture, never a deployed database.
import assert from 'node:assert/strict';
import { connectProbe, field, seedNode } from '../../fixtures/edge/session-probe.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const ids: string[] = [];
const logouts: string[] = [];
const admin = await issueAccessToken(db);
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
async function request(method: string, path: string, body?: object, token = admin) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(10000),
    });
    const reply = await response.json();
    assert.equal(response.ok, true, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(reply.code, 0);
    return reply.data;
}

// SQL only prepares queue boundaries. A real session revocation commits a new
// business event and reconsiders only the ordinary delivery deadline.
async function logout() {
    const sessionId = crypto.randomUUID();
    logouts.push(sessionId);
    const token = await issueAccessToken(db, ADMIN_USER_ID, { sessionId });
    await request('POST', '/v1/auth/logout', undefined, token);
    const [event] = await db`SELECT id FROM outbox_event
        WHERE event_type='auth.revoked' AND aggregate_id=${sessionId}`;
    assert(event, 'logout did not commit its revocation');
    ids.push(event.id);
    return event.id as string;
}
async function insert(delaySeconds = 0) {
    const id = crypto.randomUUID();
    ids.push(id);
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at)
        VALUES(${id},'config.changed','test',${id},'test',1,clock_timestamp()+make_interval(secs=>${delaySeconds}))`;
    return id;
}
async function metrics() {
    const response = await fetch(apiBase + '/internal/metrics', {
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200);
    return response.text();
}
async function checks() {
    const text = await metrics();
    const matches = [
        ...text.matchAll(/^iot_engine_outbox_dispatch_checks_total(?:\{[^}]*\})?\s+(\d+)/gm),
    ];
    assert(matches.length > 0, 'outbox dispatch counter is missing');
    return matches.reduce((sum, match) => sum + Number(match[1]), 0);
}

async function pending(count: number) {
    const text = await metrics();
    const values = [...text.matchAll(/^iot_engine_outbox_pending\{[^}]*\}\s+(\d+)/gm)];
    assert.equal(values.length, 1, 'expected a single process-wide pending gauge');
    return Number(values[0][1]) === count && readAlert(text, 'outbox_pending') === count > 0;
}

async function alertActive(name: string) {
    return readAlert(await metrics(), name);
}

function readAlert(text: string, name: string) {
    const pattern = new RegExp(
        `^iot_engine_alert_active\\{[^}]*alert="${name}"[^}]*\\} (\\d+)`,
        'gm'
    );
    const states = [...text.matchAll(pattern)];
    assert.equal(states.length, 1, `expected exactly one queue alert metric: ${name}`);
    return states[0][1] === '1';
}

async function seedCollector(protocol: string, link: string, device: string) {
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${protocol},${protocol},'Modbus','{"registers":[],"storagePolicy":"report"}'::jsonb,${ADMIN_USER_ID})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${link},${link},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55291}'::jsonb,${ADMIN_USER_ID},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${device},${link},${protocol},'{"device_code":"D001","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${ADMIN_USER_ID})`;
}

async function debugRetirements() {
    const protocol = crypto.randomUUID();
    const link = crypto.randomUUID();
    const device = crypto.randomUUID();
    try {
        await seedCollector(protocol, link, device);
        for (const [kind, id] of [
            ['device', device],
            ['link', link],
        ]) {
            const path = `/v1/${kind}s/${id}`;
            const enable = async () => {
                const before = await checks();
                await request('PUT', `${path}/debug`, { enabled: true });
                await until(async () => (await checks()) > before, 'missing debug expiry deadline');
                await until(() => pending(1), `${kind} debug was not counted`);
                const rows = await db`SELECT id FROM outbox_event
                    WHERE aggregate_id=${id} AND event_type='debug.expire'
                    AND published_at IS NULL AND dead_lettered_at IS NULL`;
                assert.equal(rows.length, 1, 'duplicate debug deadline');
                return rows[0].id as string;
            };
            const first = await enable();
            const renewed = await enable();
            assert.notEqual(first, renewed);
            assert(await published(first), 'renewal did not retire the previous deadline');
            for (const remove of [false, true]) {
                const event = remove ? await enable() : renewed;
                const before = await checks();
                if (remove) await request('DELETE', path);
                else await request('PUT', `${path}/debug`, { enabled: false });
                assert(await published(event), `${path} did not retire its deadline`);
                await until(() => pending(0), `${path} left the pending alert active`);
                assert.equal(
                    await checks(),
                    before,
                    'retiring a deadline dispatched unrelated work'
                );
            }
        }
    } finally {
        await db`DELETE FROM device WHERE id=${device}`;
        await db`DELETE FROM link WHERE id=${link}`;
        await db`DELETE FROM protocol_config WHERE id=${protocol}`;
        await db`DELETE FROM outbox_event WHERE event_type='debug.expire' AND aggregate_id IN (${device},${link})`;
        await redis.send('DEL', [
            `iot:debug:lease:device:${device}`,
            `iot:debug:lease:link:${link}`,
        ]);
    }
}

async function directSnapshot() {
    const { node } = await seedNode(db);
    try {
        await db`UPDATE edge_node SET capability='{"deviceConfig":true}' WHERE id=${node}`;
        // Let the metric reader observe the committed event before the HTTP path can ACK it.
        const locked = Promise.withResolvers<void>();
        const blocker = db.begin(async (tx) => {
            await tx`LOCK TABLE edge_config_revision IN ACCESS EXCLUSIVE MODE`;
            locked.resolve();
            await until(() => pending(1), 'unsettled snapshot was not counted');
        });
        await Promise.race([locked.promise, blocker]);
        await Promise.all([blocker, request('POST', `/v1/edge-nodes/${node}/sync`)]);
        const events = await db`SELECT published_at,attempts,claim_id FROM outbox_event
            WHERE aggregate_id=${node} AND event_type='edge.snapshot'`;
        assert.equal(events.length, 1);
        assert(events[0].published_at);
        assert.equal(events[0].attempts, 1);
        assert.equal(events[0].claim_id, null);
        await until(() => pending(0), 'direct snapshot ACK did not clear the alert');
    } finally {
        await db`DELETE FROM outbox_event WHERE aggregate_id=${node} AND event_type='edge.snapshot'`;
        await db`DELETE FROM edge_node WHERE id=${node}`;
        await redis.send('DEL', [
            `iot:edge:config:${node}`,
            `iot:edge:config-revision:${node}`,
            `iot:edge:config-delivery:${node}`,
            `iot:edge:config-generation:${node}`,
        ]);
    }
}

const vpnSeed = await seedNode(db);
const vpnNode = vpnSeed.node;
const vpnProbe = connectProbe(vpnSeed, true);
async function vpnCapability() {
    const key = crypto.getRandomValues(Buffer.alloc(32)).toString('base64');
    vpnProbe.send(26, field(6, Buffer.concat([field(1, 1), field(4, key)])));
    await until(async () => {
        const [row] = await db`SELECT published_at FROM outbox_event WHERE aggregate_id=${vpnNode}
            AND event_type='edge-capability' AND payload#>>'{data,publicKey}'=${key}`;
        return !!row?.published_at;
    }, 'a changed VPN capability did not wake its own queue');
}

try {
    await vpnProbe.expectOpen(vpnProbe.helloAck, 'VPN capability Hello', 5000);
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
    // Direct retirement is the first settlement. No dispatch ACK or old cleanup
    // deadline can mask a missing notification.
    let immediate: string;
    const expiredTopic = `expired-${crypto.randomUUID()}`;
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
        });
        await debugRetirements();
        await until(async () => {
            const [remaining] = await db`SELECT count(*)::int AS n FROM outbox_event
                WHERE aggregate_type=${expiredTopic}`;
            return remaining.n === 1;
        }, 'debug retirement did not start and resume bounded cleanup');
        const quiet = await checks();
        immediate = await insert();
        await Bun.sleep(500);
        assert.equal(await checks(), quiet, 'raw SQL woke delivery');
        assert.equal(await published(immediate), false);
        const revocation = await logout();
        await until(() => published(immediate), 'logout commit did not drain the queued event');
        await until(() => published(revocation), 'logout revocation was not delivered');
        assert((await checks()) > quiet, 'commit did not dispatch');
        await until(() => pending(0), 'logout ACK was not counted');
        await directSnapshot();
        const health = await fetch(`${apiBase}/internal/health/ready`, {
            signal: AbortSignal.timeout(5000),
        });
        assert.equal(health.status, 200);
        assert.equal((await health.json()).components.outbox.state, 'ready');
    } finally {
        await db`DELETE FROM outbox_event WHERE aggregate_type=${expiredTopic}`;
    }
    console.log('PASS only application commits wake delivery; cleanup resumes in bounded batches');

    const auth = await watchTopic(redisUrl, 'auth');
    const access = await watchTopic(redisUrl, 'access');
    const targets = await watchTopic(redisUrl, 'delivery-target');
    const alerts = await watchTopic(redisUrl, 'alert');
    const protocol = crypto.randomUUID();
    const link = crypto.randomUUID();
    const device = crypto.randomUUID();
    const arrivals: string[] = [];
    const receiver = Bun.serve({
        hostname: '127.0.0.1',
        port: 0,
        fetch(request) {
            arrivals.push(request.headers.get('X-IOT-Delivery') ?? '');
            return new Response('accepted');
        },
    });
    let key = '';
    try {
        await seedCollector(protocol, link, device);
        const created = await request('POST', '/v1/open-access/keys', {
            name: device,
            scopes: ['device:realtime', 'alert:read'],
            deviceIds: [device],
        });
        key = created.id;
        const keyPublished = async (action: string) => {
            const rows = await db`SELECT 1 FROM outbox_event WHERE aggregate_type='access_key'
                AND aggregate_id=${key} AND action=${action} AND published_at IS NOT NULL`;
            return rows.length === 1;
        };
        await until(() => keyPublished('created'), 'key creation was not delivered');
        await Promise.all([auth.changed(), access.changed(), targets.changed()]);
        const hook = await request('POST', '/v1/open-access/webhooks', {
            accessKeyId: key,
            name: device,
            url: `http://127.0.0.1:${receiver.port}/events`,
            status: 'disabled',
            eventTypes: ['device.alert.triggered'],
        });
        await Promise.all([auth.changed(), targets.changed()]);
        await access.settled();
        const grants = auth.payloads.length;
        const projections = access.payloads.length;
        const quiet = await checks();
        const ordinary = await insert();
        const publicList = () =>
            fetch(`${apiBase}/open-api/device/list`, {
                headers: { 'X-Access-Key': created.accessKey, Accept: 'application/json' },
                signal: AbortSignal.timeout(10000),
            });
        const list = await publicList();
        assert.equal(list.status, 200);
        assert.equal((await list.json()).data.list[0].id, device);
        await until(async () => {
            const rows = await db`SELECT 1 FROM open_access_key k JOIN open_access_log l
                ON l.access_key_id=k.id WHERE k.id=${key} AND k.last_used_at IS NOT NULL
                AND l.direction='pull' AND l.action='device-list' AND l.status='success'`;
            return rows.length === 1;
        }, 'successful public read did not persist usage and audit');

        const [first, second] = [crypto.randomUUID(), crypto.randomUUID()].sort();
        await db`INSERT INTO alert_record(id,device_id,severity,status,message,triggered_at) VALUES
            (${second},${device},'warning','active','second',now()),
            (${first},${device},'warning','active','first',now())`;
        async function stageReport(record: string) {
            const id = crypto.randomUUID();
            ids.push(id);
            const payload = { device_code: 'D001', data: { alert: { id: record } } };
            await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload)
                VALUES(${id},'device.alert.triggered','alert',${device},'active',1,${payload}::jsonb)`;
            return id;
        }
        const targetReport = await stageReport(first);
        await request('PUT', `/v1/open-access/webhooks/${hook.id}`, { status: 'enabled' });
        await targets.changed();
        await until(() => published(targetReport), 'target change did not resume reporting');
        const alertReport = await stageReport(second);
        await request('POST', '/v1/alerts/records/batch-ack', { ids: [second, first, second] });
        await alerts.changed();
        assert.deepEqual(alerts.payloads, [`${first},${second}`]);
        assert.equal(await published(alertReport), false, 'a page-only ACK activated reporting');
        await request('PUT', `/v1/open-access/webhooks/${hook.id}`, { name: `${device}-updated` });
        await targets.changed();
        assert.equal(await published(alertReport), false, 'renaming a target dispatched a report');
        await request('PUT', `/v1/open-access/webhooks/${hook.id}`, { timeoutSeconds: 7 });
        await targets.changed();
        await until(() => published(alertReport), 'transport update did not resume reporting');
        assert.deepEqual(arrivals, [targetReport, alertReport]);
        const [target] =
            await db`SELECT last_triggered_at FROM open_delivery_target WHERE id=${hook.id}`;
        assert(target.last_triggered_at, 'successful delivery did not update its target');
        await request('POST', '/v1/alerts/records/batch-ack', { ids: [first] });
        await Promise.all([alerts.settled(), auth.settled(), access.settled()]);
        assert.equal(alerts.payloads.length, 1, 'an empty update refreshed alerts');
        assert.equal(auth.payloads.length, grants, 'usage or delivery refreshed grants');
        assert.equal(
            access.payloads.length,
            projections,
            'audit or delivery refreshed access sessions'
        );
        assert.equal(await checks(), quiet, 'report changes dispatched ordinary work');
        assert.equal(await published(ordinary), false);

        // Reject the durable event after the key update, rolling back the real
        // application transaction. Neither delivery nor live views may run.
        await db`ALTER TABLE outbox_event ADD CONSTRAINT reject_key_update
            CHECK (aggregate_type <> 'access_key' OR action <> 'updated') NOT VALID`;
        const path = `/v1/open-access/keys/${key}`;
        const destinations = targets.payloads.length;
        try {
            const failed = await fetch(apiBase + path, {
                method: 'PUT',
                headers: { Authorization: `Bearer ${admin}`, 'Content-Type': 'application/json' },
                body: JSON.stringify({ status: 'disabled' }),
                signal: AbortSignal.timeout(10000),
            });
            assert(!failed.ok, 'key update succeeded without its outbox event');
            await failed.text();
        } finally {
            await db`ALTER TABLE outbox_event DROP CONSTRAINT reject_key_update`;
        }
        const [stored] = await db`SELECT status FROM open_access_key WHERE id=${key}`;
        assert.equal(stored.status, 'enabled');
        await Promise.all([auth.settled(), access.settled(), targets.settled()]);
        assert.equal(auth.payloads.length, grants, 'rollback refreshed grants');
        assert.equal(access.payloads.length, projections, 'rollback refreshed access sessions');
        assert.equal(targets.payloads.length, destinations, 'rollback refreshed delivery targets');
        assert.equal(await checks(), quiet, 'rollback woke dispatch');

        await request('PUT', path, { status: 'disabled' });
        await Promise.all([auth.changed(), access.changed(), targets.changed()]);
        await until(() => keyPublished('updated'), 'key revocation was not delivered');
        await until(() => pending(1), 'the direct key ACK was not reflected in pending work');
        assert.equal(
            await published(ordinary),
            false,
            'successful key activation woke ordinary delivery'
        );
        assert.equal(await checks(), quiet, 'direct key activation dispatched unrelated work');
        await logout();
        await until(
            () => published(ordinary),
            'a real revocation did not resume ordinary delivery'
        );
        const denied = await publicList();
        assert.equal(denied.status, 403);
        assert.equal((await denied.json()).code, 19011);
    } finally {
        receiver.stop(true);
        await Promise.all([auth.close(), access.close(), targets.close(), alerts.close()]);
        if (key) {
            await db`DELETE FROM open_access_log WHERE access_key_id=${key}`;
            await db`DELETE FROM outbox_event WHERE aggregate_type='access_key' AND aggregate_id=${key}`;
            await db`DELETE FROM sys_resource_grant WHERE
                (resource_type='open_access_key' AND resource_id=${key}) OR
                (resource_type='open_webhook' AND resource_id IN
                    (SELECT id::text FROM open_delivery_target WHERE access_key_id=${key}))`;
            await db`DELETE FROM open_access_key WHERE id=${key}`;
        }
        await db`DELETE FROM device WHERE id=${device}`;
        await db`DELETE FROM link WHERE id=${link}`;
        await db`DELETE FROM protocol_config WHERE id=${protocol}`;
    }
    console.log(
        'PASS only committed grants refresh authorization; reports do not wake ordinary delivery'
    );

    // Reversing two tied nodes renumbers the entire run, changing 1001 ranks
    // in one commit even though the order endpoint accepts at most 1000 IDs.
    const platform = crypto.randomUUID();
    const changes = await watchTopic(redisUrl, 'edge');
    try {
        await db`INSERT INTO edge_node(id,platform_id,imei,sort_order)
            SELECT gen_random_uuid(),${platform},lpad(n::text,15,'0'),0 FROM generate_series(1,1002) n`;
        const [first, second] = await db`SELECT id FROM edge_node WHERE platform_id=${platform}
            ORDER BY created_at DESC,id LIMIT 2`;
        await request('PUT', '/v1/edge-nodes/order', { nodeIds: [second.id, first.id] });
        await changes.changed();
        const [updated] = await db`SELECT count(*)::int AS n FROM edge_node
            WHERE platform_id=${platform} AND sort_order > 0`;
        assert.equal(updated.n, 1001);
        assert.deepEqual(
            changes.payloads,
            [''],
            'an oversized change must refresh the whole topic'
        );
    } finally {
        await changes.close();
        await db`DELETE FROM edge_node WHERE platform_id=${platform}`;
    }
    console.log('PASS committed changes publish distinct entities or the whole topic');

    const abandoned = crypto.randomUUID();
    ids.push(abandoned);
    const [lease] = await db`INSERT INTO outbox_event
        (id,event_type,aggregate_type,aggregate_id,action,schema_version,claim_id,occurred_at,available_at)
        VALUES(${abandoned},'config.changed','test','d','test',1,${crypto.randomUUID()},
            now()-interval '298 seconds',now()+interval '4 seconds')
        RETURNING available_at::text AS due`;
    const revocation = await logout();
    await until(() => published(revocation), 'revocation behind a future claim was stranded');
    const waiting = await checks();
    assert.equal(await alertActive('outbox_oldest_age'), false);
    await until(() => alertActive('outbox_oldest_age'), 'pending age did not raise an alert');
    assert.equal(await published(abandoned), false, 'age alert reclaimed a live lease');
    assert.equal(await checks(), waiting, 'age notification polled delivery');
    await until(() => published(abandoned), 'abandoned claim was not recovered at expiry');
    const [expired] = await db`SELECT published_at >= ${lease.due}::timestamptz AS on_time
        FROM outbox_event WHERE id=${abandoned}`;
    assert(expired.on_time, 'claim was recovered before its lease expired');
    await until(async () => !(await alertActive('outbox_oldest_age')), 'age alert did not clear');
    console.log('PASS age alerts and unfinished delivery wake independently at their deadlines');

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
        await logout();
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

        // A full locked page cannot hide another resource or let a sibling overtake its head.
        const lockedPage = await db`INSERT INTO outbox_event
            (id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at)
            SELECT gen_random_uuid(),'config.changed','test',gen_random_uuid()::text,'test',1,
                   now()-interval '1 minute' FROM generate_series(1,32) RETURNING id`;
        const pageIds = lockedPage.map((row) => row.id);
        ids.push(...pageIds);
        await db.begin(async (tx) => {
            await tx`SELECT id FROM outbox_event WHERE id IN ${tx(pageIds)} FOR UPDATE`;
            const independent = await logout();
            await until(
                () => published(independent),
                'a page of locked events blocked logout',
                3000
            );
            assert.equal(await published(pageIds[0]), false);
        });
        await until(
            async () =>
                (
                    await db`SELECT 1 FROM outbox_event WHERE id IN ${db(pageIds)}
            AND published_at IS NULL`
                ).length === 0,
            'locked page did not drain on release'
        );

        const modelId = crypto.randomUUID();
        const linkId = crypto.randomUUID();
        const deviceId = crypto.randomUUID();
        const newOwner = crypto.randomUUID();
        const vpn = crypto.randomUUID();
        ids.push(vpn);
        try {
            await seedCollector(modelId, linkId, deviceId);
            for (const replace of [true, false]) {
                const expiry = crypto.randomUUID();
                const other = crypto.randomUUID();
                ids.push(expiry, other);
                sessions.push(other);
                let beforeRelease = 0;
                await db.begin(async (tx) => {
                    await tx`SELECT id FROM device WHERE id=${deviceId} FOR UPDATE`;
                    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
                        VALUES(${expiry},'debug.expire','device',${deviceId},'expire',1)`;
                    const first = await logout();
                    await until(
                        async () =>
                            (
                                await tx`SELECT 1 FROM pg_locks
                        WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
                            ).length > 0,
                        'expiry did not reach the device lock'
                    );
                    const [claim] = await tx`SELECT claim_id FROM outbox_event WHERE id=${expiry}
                        AND published_at IS NULL FOR UPDATE NOWAIT`;
                    assert(claim?.claim_id, 'expiry started before the claim was committed');
                    // Both the original and a newly triggered group must settle while expiry waits.
                    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
                        VALUES(${other},'auth.revoked','session',${other},'revoke',1)`;
                    const next = await logout();
                    await until(
                        async () =>
                            received.includes(other) &&
                            (await published(first)) &&
                            (await published(other)) &&
                            (await published(next)),
                        'slow expiry blocked independent revocations',
                        3000
                    );
                    if (replace) {
                        await tx`UPDATE outbox_event SET claim_id=${newOwner},available_at=now()+interval '1 hour'
                            WHERE id=${expiry}`;
                        await db`INSERT INTO outbox_event
                            (id,event_type,aggregate_type,aggregate_id,action,schema_version,attempts)
                            VALUES(${vpn},'edge-capability','vpn',${vpn},'test',1,19)`;
                        await vpnCapability();
                        await until(
                            async () => {
                                const [row] =
                                    await db`SELECT attempts,dead_lettered_at FROM outbox_event WHERE id=${vpn}`;
                                return row.attempts === 20 && row.dead_lettered_at !== null;
                            },
                            'business delivery blocked a VPN action',
                            3000
                        );
                        beforeRelease = await checks();
                    } else {
                        await tx`UPDATE outbox_event SET available_at=clock_timestamp()-interval '1 second' WHERE id=${expiry}`;
                    }
                });
                if (replace) {
                    await until(
                        async () => (await checks()) > beforeRelease,
                        'expiry did not release its in-flight slot'
                    );
                    const [untouched] =
                        await db`SELECT claim_id,attempts,published_at FROM outbox_event WHERE id=${expiry}`;
                    assert.equal(untouched.claim_id, newOwner);
                    assert.equal(untouched.attempts, 0);
                    assert.equal(untouched.published_at, null);
                    await db`UPDATE outbox_event SET available_at=now() WHERE id=${expiry}`;
                    await logout();
                }
                await until(() => published(expiry), 'expiry was stranded after losing its claim');
                const [result] =
                    await db`SELECT attempts,available_at > published_at AS live FROM outbox_event WHERE id=${expiry}`;
                assert.equal(result.attempts, 1);
                assert.equal(
                    result.live,
                    true,
                    'an expired claim was acknowledged without reclaiming it'
                );
                assert.equal(received.filter((id) => id === other).length, 1);
            }
        } finally {
            await db`DELETE FROM device WHERE id=${deviceId}`;
            await db`DELETE FROM link WHERE id=${linkId}`;
            await db`DELETE FROM protocol_config WHERE id=${modelId}`;
        }
        await until(() => alertActive('outbox_dead_lettered'), 'missing VPN dead-letter alert');
        console.log(
            'PASS independent ordinary delivery, stale and expired claims, and VPN dead letters'
        );
    } finally {
        await subscriber.unsubscribe().catch(() => {});
        subscriber.close();
    }

    const { node: slowNode } = await seedNode(db);
    const slow = crypto.randomUUID();
    const sibling = crypto.randomUUID();
    ids.push(slow, sibling);
    try {
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,assigned_ipv4)
            VALUES(${slowNode},'00000000-0000-7000-8000-000000000004','edge',${slowNode},'blocked','100.96.0.77')`;
        const payload = {
            data: {
                peerId: slowNode,
                configVersion: 1,
                enabled: true,
                applied: true,
                errorMessage: '',
            },
        };
        await db.begin(async (tx) => {
            await tx`SELECT id FROM vpn_peer WHERE id=${slowNode} FOR UPDATE`;
            await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload,available_at)
                VALUES(${slow},'edge-config-result','vpn',${slowNode},'result',1,${payload}::jsonb,now()-interval '2 seconds'),
                      (${sibling},'config.changed','vpn',${slowNode},'test',1,'{}',now()-interval '1 second')`;
            await vpnCapability();
            await until(
                async () =>
                    (
                        await tx`SELECT 1 FROM pg_locks
                WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
                    ).length > 0,
                'VPN result did not wait for its own peer'
            );
            assert.equal(await published(sibling), false, 'same-node VPN actions were reordered');
            await vpnCapability();
            assert.equal(await published(slow), false);
        });
        await until(
            async () => (await published(slow)) && (await published(sibling)),
            'VPN peer group did not drain'
        );
    } finally {
        await db`DELETE FROM edge_node WHERE id=${slowNode}`;
    }
    console.log('PASS a blocked VPN peer preserves its own order without blocking another peer');

    // A business event cannot discover VPN rows. A capability change must
    // advance the VPN deadline without picking up an unrelated ordinary row.
    const future = crypto.randomUUID();
    const vpnFirst = crypto.randomUUID();
    const vpnFuture = crypto.randomUUID();
    ids.push(future, vpnFirst, vpnFuture);
    const deadlines = await db`INSERT INTO outbox_event
        (id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at) VALUES
        (${future},'config.changed','test',${future},'test',1,clock_timestamp()+interval '2 seconds'),
        (${vpnFirst},'config.changed','vpn',${vpnFirst},'test',1,clock_timestamp()+interval '1 second'),
        (${vpnFuture},'config.changed','vpn',${vpnFuture},'test',1,clock_timestamp()+interval '1 hour')
        RETURNING id,available_at::text AS due`;
    await logout();
    await Bun.sleep(500);
    assert.equal(await published(future), false, 'future event published before its deadline');
    await until(() => published(future), 'future event stranded without a new notification');
    assert.equal(await published(vpnFirst), false, 'logout activated VPN delivery');
    const isolated = await insert();
    await vpnCapability();
    await until(() => published(vpnFirst), 'capability did not resume pending VPN work');
    for (const event of deadlines) {
        if (event.id === vpnFuture) continue;
        const [row] = await db`SELECT published_at >= ${event.due}::timestamptz AS on_time
            FROM outbox_event WHERE id=${event.id}`;
        assert(row.on_time, `${event.id} published before its deadline`);
    }
    assert.equal(
        await published(vpnFuture),
        false,
        'business deadline published a future VPN event'
    );
    const [advanced] =
        await db`UPDATE outbox_event SET available_at=clock_timestamp()+interval '1 second'
        WHERE id=${vpnFuture} RETURNING available_at::text AS due`;
    await vpnCapability();
    await until(() => published(vpnFuture), 'advanced VPN deadline did not wake its own lane');
    const [delivered] = await db`SELECT published_at >= ${advanced.due}::timestamptz AS on_time,
        attempts,claim_id FROM outbox_event WHERE id=${vpnFuture}`;
    assert.equal(delivered.on_time, true, 'VPN event published before its updated deadline');
    assert.equal(delivered.attempts, 1);
    assert.equal(delivered.claim_id, null);
    assert.equal(await published(isolated), false, 'VPN activity dispatched ordinary work');
    await logout();
    await until(() => published(isolated), 'logout did not resume the isolated row');
    console.log('PASS business and VPN deadlines wake independently after a committed write');

    const locked = await insert(1);
    await db.begin(async (tx) => {
        await tx`SELECT id FROM outbox_event WHERE id=${locked} FOR UPDATE`;
        const committed = await logout();
        await until(() => published(committed), 'locked row blocked the logout revocation');
        const before = await checks();
        await Bun.sleep(1500);
        assert.equal(await published(locked), false);
        assert(
            (await checks()) > before,
            'dispatch did not revisit the locked row at its deadline'
        );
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
    await logout();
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
    await logout();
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
    vpnProbe.socket.terminate();
    await vpnProbe.closed;
    await db`DELETE FROM outbox_event WHERE aggregate_id=${vpnNode}`;
    await db`DELETE FROM edge_node WHERE id=${vpnNode}`;
    if (ids.length) await db`DELETE FROM outbox_event WHERE id IN ${db(ids)}`;
    if (logouts.length) await db`DELETE FROM sys_auth_session WHERE id IN ${db(logouts)}`;
    await db.close();
    redis.close();
}
