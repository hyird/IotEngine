// Independent subscribers on the same multi-Worker service.
// Run only against the disposable architecture fixture.
import assert from 'node:assert/strict';
import { type IncomingMessage, request } from 'node:http';
import { openTelemetrySource, type TelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    issueAccessToken,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const port = Number(new URL(apiBase).port);
const db = new Bun.SQL(databaseUrl);
const admin = ADMIN_USER_ID;
const token = (user = admin) => signAccessToken(user, { username: 'live-workers-test' });
const wait = (milliseconds: number) => Bun.sleep(milliseconds);
interface LinkItem {
    id: string;
    name: string;
    debug_enabled: boolean;
    endpoint?: { targets?: { name: string }[] };
}
// A frame is either the full page or an entity delta of rows on that page.
interface LinkSnapshot {
    code: number;
    data?: { list?: LinkItem[] };
    delta?: { upsert: LinkItem[]; remove: string[] };
}
interface SnapshotStream {
    readonly sessionId: string;
    next(): Promise<LinkSnapshot>;
    close(): Promise<void>;
}
interface PausedStream {
    readLatest(
        latest: (item: LinkItem) => boolean
    ): Promise<{ snapshot: LinkSnapshot; bytes: number }>;
    close(): void;
}
const frame = (text: string): { value: LinkSnapshot | undefined; rest: string } | undefined => {
    const separator = text.includes('\r\n\r\n') ? '\r\n\r\n' : '\n\n';
    const index = text.indexOf(separator);
    if (index < 0) return undefined;
    const raw = text.slice(0, index);
    const data = raw.match(/^data:\s?(.*)$/m)?.[1];
    return data
        ? { value: JSON.parse(data), rest: text.slice(index + separator.length) }
        : { value: undefined, rest: text.slice(index + separator.length) };
};

async function open(path: string): Promise<SnapshotStream> {
    const controller = new AbortController();
    const response = await fetch(apiBase + path, {
        headers: { Authorization: `Bearer ${token()}`, Accept: 'text/event-stream' },
        signal: controller.signal,
    });
    assert.equal(response.status, 200, `API ${port} returned ${response.status}`);
    const sessionId = response.headers.get('X-SSE-Session');
    assert(sessionId, 'dynamic SSE did not expose its session id');
    assert(response.body);
    const reader = response.body.getReader();
    let pending = '';
    return {
        sessionId,
        async next() {
            const deadline = Date.now() + 10000;
            for (;;) {
                const parsed = frame(pending);
                if (parsed) {
                    pending = parsed.rest;
                    if (parsed.value !== undefined) return parsed.value;
                }
                if (Date.now() >= deadline)
                    throw new Error(`timed out waiting for snapshot from ${port}`);
                const result = await Promise.race([
                    reader.read(),
                    wait(Math.max(1, deadline - Date.now())).then(() => ({
                        timedOut: true as const,
                    })),
                ]);
                if ('timedOut' in result)
                    throw new Error(`timed out waiting for snapshot from ${port}`);
                if (result.done) throw new Error(`SSE ${port} ended before snapshot`);
                pending += new TextDecoder().decode(result.value, { stream: true });
            }
        },
        async close() {
            controller.abort();
            try {
                await ensureAuthSession(db, admin);
                await reader.cancel();
            } catch (error) {
                if (!(error instanceof Error) || error.name !== 'AbortError') throw error;
            }
        },
    };
}

async function rawPaused(path: string): Promise<PausedStream> {
    const req = request({
        host: '127.0.0.1',
        port,
        path,
        agent: false,
        headers: { Authorization: `Bearer ${token()}`, Accept: 'text/event-stream' },
    });
    const opened = new Promise<IncomingMessage>((resolve, reject) => {
        req.once('error', reject);
        req.once('response', (incoming) => {
            incoming.pause();
            resolve(incoming);
        });
        req.setTimeout(20000, () => req.destroy(new Error('paused SSE timed out')));
    });
    req.end();
    const response = await opened;
    assert.equal(response.statusCode, 200);
    // Node decodes HTTP chunks; pausing the bounded response buffer propagates
    // to the socket instead of storing an unbounded application backlog.
    return {
        async readLatest(latest: (item: LinkItem) => boolean) {
            let pending = '';
            let bytes = 0;
            const decoder = new TextDecoder();
            const timeout = setTimeout(
                () => req.destroy(new Error('latest snapshot timed out')),
                20000
            );
            try {
                await ensureAuthSession(db, admin);
                for await (const chunk of response) {
                    bytes += chunk.length;
                    assert(
                        bytes <= 24 * 1024 * 1024,
                        'slow subscriber received an unbounded backlog'
                    );
                    pending += decoder.decode(chunk, { stream: true });
                    for (;;) {
                        const parsed = frame(pending);
                        if (!parsed) break;
                        pending = parsed.rest;
                        if ((parsed.value?.data?.list ?? parsed.value?.delta?.upsert)?.some(latest))
                            return { snapshot: parsed.value, bytes };
                    }
                }
                throw new Error('SSE ended before the latest complete snapshot');
            } finally {
                clearTimeout(timeout);
            }
        },
        close() {
            response.destroy();
            req.destroy();
        },
    };
}
async function api(method: string, path: string, body?: unknown, bearer = token(), status = 200) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${bearer}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(10000),
    });
    const reply = await response.json();
    assert.equal(response.status, status, `${method} ${path} on ${port}: ${reply.message}`);
    assert.equal(reply.code, status === 401 ? 11006 : status === 404 ? 10003 : 0, reply.message);
    return reply.data;
}

async function sessionRevocation() {
    const redis = new Bun.RedisClient(redisUrl);
    const tag = `session_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
    const logoutId = crypto.randomUUID();
    const siblingId = crypto.randomUUID();
    const secondId = crypto.randomUUID();
    const laterId = crypto.randomUUID();
    let stream: SnapshotSubscription | undefined;
    const expectProfile = async (profile: SnapshotSubscription) => {
        const initial = new Set<string>();
        for (let i = 0; i < 4; ++i) initial.add((await profile.next()).event);
        assert.deepEqual(initial, new Set(['devices', 'groups', 'realtime', 'user']));
    };
    try {
        await api('POST', '/v1/roles', { name: tag, code: tag, permissions: [] });
        const [role] = await db`SELECT id FROM sys_role WHERE code=${tag}`;
        await api('POST', '/v1/users', {
            username: tag,
            password: 'local-old-password',
            role_ids: [role.id],
        });
        const [user] = await db`SELECT id FROM sys_user WHERE username=${tag}`;
        const logout = await issueAccessToken(db, user.id, { sessionId: logoutId });
        const sibling = await issueAccessToken(db, user.id, { sessionId: siblingId });
        const second = await issueAccessToken(db, user.id, { sessionId: secondId });

        // Defer only this fixture user's revocations, inside the producer's
        // transaction: no race with an already running outbox dispatcher.
        await db.unsafe(`CREATE FUNCTION test_defer_session_revoke() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN NEW.available_at := clock_timestamp() + interval '1 hour'; RETURN NEW; END $$`);
        await db.unsafe(`CREATE TRIGGER test_defer_session_revoke BEFORE INSERT ON outbox_event
            FOR EACH ROW WHEN (NEW.event_type = 'auth.revoked' AND
                NEW.aggregate_id IN ('${logoutId}', '${siblingId}', '${secondId}'))
            EXECUTE FUNCTION test_defer_session_revoke()`);

        stream = await openSnapshotSubscription('/v1/devices/events', logout, {
            includeUser: true,
        });
        await expectProfile(stream);
        const me = (bearer: string, status = 200) =>
            api('GET', '/v1/auth/me', undefined, bearer, status);
        await me(logout);
        await api('POST', '/v1/auth/logout', undefined, logout);
        await me(logout, 401);
        await me(sibling);
        // The original connection must also check its session before sending
        // another business batch, without receiving a revocation broadcast.
        await redis.send('PUBLISH', [sharedChannel(redisUrl, 'live:topic:auth'), '']);
        const denied = await stream.next();
        assert.equal(denied.event, 'error');
        assert.equal(JSON.parse(denied.data).code, 11006);
        await stream.close();
        stream = undefined;

        await me(second);
        const password = 'local-new-password';
        await api('PUT', `/v1/users/${user.id}`, { password });
        await me(sibling, 401);
        await me(second, 401);
        const held = await db`SELECT aggregate_id FROM outbox_event WHERE event_type='auth.revoked'
            AND aggregate_type='session' AND published_at IS NULL AND available_at>now()
            AND aggregate_id IN (${logoutId}, ${siblingId}, ${secondId})`;
        assert.deepEqual(
            held.map((row: { aggregate_id: string }) => row.aggregate_id).sort(),
            [logoutId, siblingId, secondId].sort()
        );

        const fresh = await api('POST', '/v1/auth/login', { username: tag, password });
        stream = await openSnapshotSubscription('/v1/devices/events', fresh.token, {
            includeUser: true,
        });
        await expectProfile(stream);
        // Only immutable session identities can be revoked by a delayed event.
        await assert.rejects(
            db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
                VALUES(gen_random_uuid(),'auth.revoked','user',${user.id},'revoke',1)`,
            { errno: '23514' }
        );
        // Only the next real logout schedules delivery of the now-due revocations.
        const later = await issueAccessToken(db, user.id, { sessionId: laterId });
        await db`UPDATE outbox_event SET available_at=clock_timestamp() WHERE event_type='auth.revoked'
            AND aggregate_id IN (${logoutId}, ${siblingId}, ${secondId})`;
        await api('POST', '/v1/auth/logout', undefined, later);
        await me(later, 401);
        await until(async () => {
            const [row] =
                await db`SELECT count(*)::int AS n FROM outbox_event WHERE event_type='auth.revoked'
                AND aggregate_id IN (${logoutId}, ${siblingId}, ${secondId}, ${laterId})
                AND published_at IS NOT NULL`;
            return row.n === 4;
        }, 'delayed session revocations were not recovered');
        const auth = await watchTopic(redisUrl, 'auth');
        try {
            await api('PUT', `/v1/users/${user.id}`, {
                nickname: tag,
                role_ids: [role.id],
                status: 'enabled',
                department_id: '',
            });
            for (;;) {
                const event = await stream.next();
                assert.notEqual(event.event, 'error', 'late revocation rejected a newer login');
                if (event.event === 'user' && JSON.parse(event.data).data.nickname === tag) break;
            }
            await auth.settled();
            assert.deepEqual(auth.payloads, [], 'a profile edit invalidated every authorization');
        } finally {
            await auth.close();
        }
        await me(fresh.token);

        // A user-wide Redis hint must recheck the committed session.
        await db`UPDATE sys_auth_session SET revoked_at=now() WHERE user_id=${user.id} AND revoked_at IS NULL`;
        await redis.send('PUBLISH', [sharedChannel(redisUrl, 'auth:revoke'), `user:${user.id}`]);
        const revoked = await stream.next();
        assert.equal(revoked.event, 'error');
        assert.equal(JSON.parse(revoked.data).code, 11006);
        console.log('PASS immediate logout/password invalidation and delayed revocation recovery');
    } finally {
        await stream?.close();
        redis.close();
        await db.unsafe('DROP TRIGGER IF EXISTS test_defer_session_revoke ON outbox_event');
        await db.unsafe('DROP FUNCTION IF EXISTS test_defer_session_revoke()');
        await db`DELETE FROM outbox_event WHERE event_type='auth.revoked' AND
            aggregate_id IN (${logoutId}, ${siblingId}, ${secondId}, ${laterId})`;
        await db`DELETE FROM sys_user_role WHERE user_id IN (SELECT id FROM sys_user WHERE username=${tag})`;
        await db`DELETE FROM sys_user WHERE username=${tag}`;
        await db`DELETE FROM sys_role WHERE code=${tag}`;
    }
}
async function telemetrySubscribers() {
    const device = crypto.randomUUID();
    const model = crypto.randomUUID();
    const point = crypto.randomUUID();
    let source: TelemetrySource | undefined;
    const views: SnapshotSubscription[] = [];
    const config = {
        registers: [
            {
                id: point,
                name: 'T',
                registerType: 'HOLDING_REGISTER',
                dataType: 'UINT16',
                address: 0,
                quantity: 1,
            },
        ],
        storagePolicy: 'report',
    };
    const read = async (view: SnapshotSubscription, expected?: string) => {
        for (;;) {
            const event = await view.next(5000);
            assert.notEqual(event.event, 'error', event.data);
            if (event.event !== 'realtime') continue;
            const { data, delta } = JSON.parse(event.data);
            const rows = delta?.upsert ?? data.list ?? data;
            const row = rows.find((value: { id: string }) => value.id === device);
            if (!row) continue;
            assert.equal(row.elements[0].id, point);
            if (expected === undefined || row.elements[0].value === expected) return;
        }
    };
    try {
        await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${model},'Modbus',${config}::jsonb,${admin})`;
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
            VALUES(${device},${device},${linkId},${model},'{"device_code":"1","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${admin})`;
        source = await openTelemetrySource(db);
        await source.attach(device);
        for (let i = 0; i < 2; ++i) {
            views.push(await openSnapshotSubscription('/v1/devices/events', token()));
        }
        await Promise.all(views.map((view) => read(view)));
        for (const value of [19, 23]) {
            await source.report([{ device, values: { [point]: value } }]);
            await Promise.all(views.map((view) => read(view, String(value))));
        }
        const detail = await api('GET', `/v1/devices/${device}`);
        assert.equal(detail.elements[0].value, '23');
        console.log('PASS both SSE subscribers and HTTP see the same committed readings');
    } finally {
        await Promise.all(views.map((view) => view.close()));
        await source?.close();
        await db`DELETE FROM telemetry_frame WHERE device_id=${device}`;
        await db`DELETE FROM device WHERE id=${device}`;
        await db`DELETE FROM protocol_config WHERE id=${model}`;
    }
}

const linkView = (snapshot: LinkSnapshot) => {
    assert.equal(snapshot?.code, 0, JSON.stringify(snapshot).slice(0, 500));
    return (snapshot.data?.list ?? snapshot.delta?.upsert)?.find((item) => item.id === linkId);
};
// A committed write reaches both link list subscribers as an entity delta.
const linkId = crypto.randomUUID();
const marker = `live-workers-${crypto.randomUUID()}`;
const eventsPath = `/v1/links/events?page=1&pageSize=10&keyword=${encodeURIComponent(marker)}`;
const target = (index: number) => ({
    id: `target-${index}`,
    name: `${marker}-${String(index).padStart(5, '0')}`.padEnd(100, 'n'),
    ip: `127.0.0.${(index % 250) + 1}`.padEnd(200, '0'),
    port: 502,
    status: 'enabled',
});
const endpoint = (targets: number) => ({
    transport: 'tcp',
    mode: 'TCP Client',
    targets: Array.from({ length: targets }, (_, index) => target(index)),
});

async function dynamicScopes() {
    const redis = new Bun.RedisClient(redisUrl);
    const lease = `iot:debug:lease:link:${linkId}`;
    const initial = await open(`${eventsPath}&debugLinkId=${linkId}`);
    let filtered: SnapshotStream | undefined;
    const expectDebug = async () => {
        assert.equal(linkView(await initial.next())?.id, linkId);
        const packets = await initial.next();
        assert.equal(packets.code, 0);
        assert(Array.isArray(packets.data), 'GET debug scope was lost before the first PUT');
    };
    try {
        await expectDebug();
        filtered = await open(eventsPath);
        assert.notEqual(filtered.sessionId, initial.sessionId);
        assert.equal(linkView(await filtered.next())?.id, linkId);
        const address = `/v1/links/events/${filtered.sessionId}`;
        await api('PUT', `/v1/devices/events/${filtered.sessionId}`, {}, token(), 404);
        // Supersede a scope while its snapshot is suspended. Only the final
        // scope may be delivered, even if both PUTs have been acknowledged.
        await db.begin(async (tx) => {
            await tx`LOCK TABLE link IN ACCESS EXCLUSIVE MODE`;
            await api('PUT', address, { pageSize: 1 });
            await until(
                async () => {
                    const [row] = await db`SELECT EXISTS (
                    SELECT 1 FROM pg_locks WHERE relation='link'::regclass AND NOT granted
                    AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                ) AS waiting`;
                    return Boolean(row.waiting);
                },
                'scope snapshot never reached the query barrier',
                5000
            );
            await api('PUT', address, { keyword: `${marker}-absent` });
        });
        assert.deepEqual((await filtered.next()).data?.list, []);
        assert.equal(
            Number(
                await redis.send('PUBLISH', [
                    sharedChannel(redisUrl, `live:session:${filtered.sessionId}`),
                    '',
                ])
            ),
            0,
            'scope updates must not have a Redis audience'
        );

        // Recover both a GET-only scope and a later PUT scope from the same
        // subscription outage. Only kill multiplexers in this fixture's DB.
        const database = Number(new URL(redisUrl).pathname.slice(1) || '0');
        const clients = String(await redis.send('CLIENT', ['LIST', 'TYPE', 'PUBSUB']));
        const workers = clients.split('\n').flatMap((line) => {
            if (
                !line.includes(` db=${database} `) ||
                Number(line.match(/ sub=(\d+)/)?.[1] ?? 0) < 2
            )
                return [];
            const id = line.match(/(?:^| )id=(\d+)(?: |$)/)?.[1];
            return id ? [id] : [];
        });
        assert(workers.length >= 2, 'missing multi-Worker LiveHub subscriptions');
        for (const id of workers) {
            assert.equal(Number(await redis.send('CLIENT', ['KILL', 'ID', id])), 1);
        }
        await expectDebug();
        assert.deepEqual((await filtered.next()).data?.list, [], 'recovery lost the last PUT');

        // Busy link deltas postpone idle comments, but must not postpone the
        // independent renewal of the packet subscription on this same stream.
        assert.equal(Number(await redis.send('PEXPIRE', [lease, '60000'])), 1);
        let revision = 0;
        await until(
            async () => {
                const name = `${marker}-${++revision}`;
                await db`UPDATE link SET name=${name} WHERE id=${linkId}`;
                await redis.send('PUBLISH', [sharedChannel(redisUrl, 'live:topic:link'), linkId]);
                const delta = await initial.next();
                assert.equal(delta.delta?.upsert[0]?.name, name);
                return Number(await redis.send('PTTL', [lease])) > 60000;
            },
            'link deltas starved the authorized debug lease',
            22000,
            1000
        );

        // An explicit empty scope removes the GET debug subscription. A
        // recovery snapshot must not fetch packets or extend its lease again.
        await api('PUT', `/v1/links/events/${initial.sessionId}`, {});
        assert.equal(Number(await redis.send('PEXPIRE', [lease, '60000'])), 1);
        await redis.send('PUBLISH', [sharedChannel(redisUrl, 'auth:revoke'), `user:${admin}`]);
        assert.equal(linkView(await initial.next())?.id, linkId);
        const remaining = Number(await redis.send('PTTL', [lease]));
        assert(remaining > 0 && remaining <= 60000, 'removed debug scope renewed its lease');
        assert.deepEqual((await filtered.next()).data?.list, []);
        await api('PUT', address, {});
        assert.equal(
            linkView(await filtered.next())?.id,
            linkId,
            'empty PUT did not restore defaults'
        );
        await api('PUT', address, { debugLinkId: linkId });
        assert(Array.isArray((await filtered.next()).data), 'added scope did not read packets');
        await api('PUT', address, { keyword: `${marker}-absent` });
        assert.deepEqual((await filtered.next()).data?.list, []);
        // A burst for the removed scope must not cause an overflow snapshot.
        await redis.send('EVAL', [
            "for i=1,100 do redis.call('PUBLISH',KEYS[1],ARGV[1]) end;return 1",
            '1',
            sharedChannel(redisUrl, 'live:topic:packet-debug'),
            linkId,
        ]);
        await api('PUT', address, {});
        assert.equal(linkView(await filtered.next())?.id, linkId);
        await filtered.close();
        filtered = undefined;
        await until(async () => {
            const response = await fetch(apiBase + address, {
                method: 'PUT',
                headers: { Authorization: `Bearer ${token()}`, 'Content-Type': 'application/json' },
                body: '{}',
                signal: AbortSignal.timeout(5000),
            });
            const body = await response.json();
            if (response.status === 200) return false;
            assert.equal(response.status, 404);
            assert.equal(body.code, 10003);
            return true;
        }, 'closed SSE retained a routable scope');
        console.log('PASS directed SSE scope, recovery, debug renewal and session teardown');
    } finally {
        await initial.close();
        await filtered?.close();
        redis.close();
        await db`UPDATE link SET name=${marker} WHERE id=${linkId}`;
    }
}

let streams: SnapshotStream[] = [];
let raw: PausedStream | undefined;
try {
    await ensureAuthSession(db, admin);
    await sessionRevocation();
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${linkId},${marker},'Modbus',${endpoint(1)}::jsonb,${admin},'collector','disabled')`;
    await telemetrySubscribers();
    streams = await Promise.all([open(eventsPath), open(eventsPath)]);
    const initial = await Promise.all(streams.map((stream) => stream.next()));
    assert(
        initial.every((snapshot) => linkView(snapshot)?.debug_enabled === false),
        'both subscribers must receive the link snapshot'
    );

    await api('PUT', `/v1/links/${linkId}/debug`, { enabled: true });
    const updates = await Promise.all(streams.map((stream) => stream.next()));
    assert(
        updates.every((snapshot) => linkView(snapshot)?.debug_enabled === true),
        'one committed write must reach both API streams'
    );
    console.log('PASS one committed write reached both SSE subscribers');

    await streams[0].close();
    streams[0] = await open(eventsPath);
    assert.equal(
        linkView(await streams[0].next())?.debug_enabled,
        true,
        'reconnect must receive current committed state'
    );
    console.log('PASS reconnect receives latest committed snapshot');

    await Promise.all(streams.map((stream) => stream.close()));
    streams = [];
    await dynamicScopes();
    // About 4 MiB of targets: one snapshot exceeds the application receive buffer.
    const targetCount = 10000;
    await db`UPDATE link SET endpoint=${endpoint(targetCount)}::jsonb WHERE id=${linkId}`;
    const complete = await open(eventsPath);
    streams.push(complete);
    const completeView = linkView(await complete.next());
    assert.equal(
        completeView?.endpoint?.targets?.length,
        targetCount,
        'large SSE snapshot must be complete and parseable'
    );
    assert.equal(completeView.endpoint.targets.at(-1).name, target(targetCount - 1).name);

    raw = await rawPaused(eventsPath);
    // Changes while the subscriber is paused: the stream must deliver the latest
    // state after resuming instead of an unbounded backlog of older snapshots.
    const latestName = `${marker}-latest`;
    await api('PUT', `/v1/links/${linkId}/debug`, { enabled: false });
    assert.equal(linkView(await complete.next())?.debug_enabled, false);
    // The stored endpoint exceeds the HTTP input budget. Stage a unique marker;
    // the next debug commit must refresh both the fast and the paused subscriber.
    await db`UPDATE link SET name=${latestName} WHERE id=${linkId}`;
    await api('PUT', `/v1/links/${linkId}/debug`, { enabled: true });
    const latest = linkView(await complete.next());
    assert.equal(latest?.name, latestName);
    assert.equal(latest.debug_enabled, true);
    // Kernel capacity varies; require a complete latest snapshot after resuming.
    await wait(Number(Bun.env.LIVE_QUERY_SLOW_PAUSE_MS ?? 1500));
    const { snapshot: rawSnapshot, bytes } = await raw.readLatest(
        (item) => item.name === latestName && item.debug_enabled
    );
    assert.equal(
        linkView(rawSnapshot)?.endpoint?.targets?.length,
        targetCount,
        'latest snapshot must be complete'
    );
    assert(bytes > 4 * 1024 * 1024, `paused snapshot stream produced only ${bytes} bytes`);
    console.log('PASS paused raw TCP receiver recovered latest large snapshot');
} finally {
    raw?.close();
    for (const stream of streams) await stream.close().catch(() => {});
    await db`UPDATE link SET deleted_at=NOW(), debug_enabled=false WHERE id=${linkId}`;
    await db.close();
}
