// Integration test for two independently running API instances.
// Run only against the disposable architecture fixture.
import assert from 'node:assert/strict';
import { type IncomingMessage, request } from 'node:http';
import { databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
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
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';
import { appendTelemetry } from '../../fixtures/redis/telemetry.fixture';

const dbUrl = databaseUrl;
const ports = (Bun.env.LIVE_QUERY_API_PORTS ?? '')
    .split(',')
    .map((value) => Number(value.trim()))
    .filter((value) => Number.isInteger(value) && value > 0);
assert.equal(ports.length, 2, 'LIVE_QUERY_API_PORTS must contain exactly two ports');
const db = new Bun.SQL(dbUrl);
const admin = ADMIN_USER_ID;
const token = (user = admin) => signAccessToken(user, { username: 'live-multi-instance-test' });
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

async function open(port: number, path: string): Promise<SnapshotStream> {
    const controller = new AbortController();
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        headers: { Authorization: `Bearer ${token()}`, Accept: 'text/event-stream' },
        signal: controller.signal,
    });
    assert.equal(response.status, 200, `API ${port} returned ${response.status}`);
    assert(response.body);
    const reader = response.body.getReader();
    let pending = '';
    return {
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

async function rawPaused(port: number, path: string): Promise<PausedStream> {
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
async function api(
    port: number,
    method: string,
    path: string,
    body?: unknown,
    bearer = token(),
    status = 200
) {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        method,
        headers: { Authorization: `Bearer ${bearer}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(10000),
    });
    const reply = await response.json();
    assert.equal(response.status, status, `${method} ${path} on ${port}: ${reply.message}`);
    assert.equal(reply.code, status === 401 ? 11006 : 0, reply.message);
    return reply.data;
}

async function sessionRevocation() {
    const redis = new Bun.RedisClient(redisUrl);
    const tag = `session_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
    const logoutId = crypto.randomUUID();
    const siblingId = crypto.randomUUID();
    const secondId = crypto.randomUUID();
    let stream: SnapshotSubscription | undefined;
    const expectProfile = async (profile: SnapshotSubscription) => {
        const initial = new Set<string>();
        for (let i = 0; i < 4; ++i) initial.add((await profile.next()).event);
        assert.deepEqual(initial, new Set(['devices', 'groups', 'realtime', 'user']));
    };
    try {
        await api(ports[1], 'POST', '/v1/roles', { name: tag, code: tag, permissions: [] });
        const [role] = await db`SELECT id FROM sys_role WHERE code=${tag}`;
        await api(ports[1], 'POST', '/v1/users', {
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
            api(ports[0], 'GET', '/v1/auth/me', undefined, bearer, status);
        await me(logout);
        await api(ports[1], 'POST', '/v1/auth/logout', undefined, logout);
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
        await api(ports[1], 'PUT', `/v1/users/${user.id}`, { password });
        await me(sibling, 401);
        await me(second, 401);
        const held = await db`SELECT aggregate_id FROM outbox_event WHERE event_type='auth.revoked'
            AND aggregate_type='session' AND published_at IS NULL AND available_at>now()
            AND aggregate_id IN (${logoutId}, ${siblingId}, ${secondId})`;
        assert.deepEqual(
            held.map((row: { aggregate_id: string }) => row.aggregate_id).sort(),
            [logoutId, siblingId, secondId].sort()
        );

        const fresh = await api(ports[1], 'POST', '/v1/auth/login', { username: tag, password });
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
        await db`UPDATE outbox_event SET available_at=clock_timestamp() WHERE event_type='auth.revoked'
            AND aggregate_id IN (${logoutId}, ${siblingId}, ${secondId})`;
        await until(async () => {
            const [row] =
                await db`SELECT count(*)::int AS n FROM outbox_event WHERE event_type='auth.revoked'
                AND aggregate_id IN (${logoutId}, ${siblingId}, ${secondId})
                AND published_at IS NOT NULL`;
            return row.n === 3;
        }, 'delayed session revocations were not recovered');
        await api(ports[1], 'PUT', `/v1/users/${user.id}`, { nickname: tag });
        for (;;) {
            const event = await stream.next();
            assert.notEqual(event.event, 'error', 'late revocation rejected a newer login');
            if (event.event === 'user' && JSON.parse(event.data).data.nickname === tag) break;
        }
        await me(fresh.token);

        // A user-wide Redis hint must recheck the committed session.
        await db`UPDATE sys_auth_session SET revoked_at=now() WHERE user_id=${user.id} AND revoked_at IS NULL`;
        await redis.send('PUBLISH', [sharedChannel(redisUrl, 'auth:revoke'), `user:${user.id}`]);
        const revoked = await stream.next();
        assert.equal(revoked.event, 'error');
        assert.equal(JSON.parse(revoked.data).code, 11006);
        console.log(
            'PASS immediate cross-instance logout/password invalidation and delayed revocation recovery'
        );
    } finally {
        await stream?.close();
        redis.close();
        await db.unsafe('DROP TRIGGER IF EXISTS test_defer_session_revoke ON outbox_event');
        await db.unsafe('DROP FUNCTION IF EXISTS test_defer_session_revoke()');
        await db`DELETE FROM outbox_event WHERE event_type='auth.revoked' AND
            aggregate_id IN (${logoutId}, ${siblingId}, ${secondId})`;
        await db`DELETE FROM sys_user_role WHERE user_id IN (SELECT id FROM sys_user WHERE username=${tag})`;
        await db`DELETE FROM sys_user WHERE username=${tag}`;
        await db`DELETE FROM sys_role WHERE code=${tag}`;
    }
}
async function telemetryAcrossInstances() {
    const device = crypto.randomUUID();
    const model = crypto.randomUUID();
    const point = crypto.randomUUID();
    const redis = new Bun.RedisClient(redisUrl);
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
        for (const port of ports) {
            views.push(
                await openSnapshotSubscription('/v1/devices/events', token(), {
                    baseUrl: `http://127.0.0.1:${port}`,
                })
            );
        }
        await Promise.all(views.map((view) => read(view)));
        for (const value of [19, 23]) {
            const id = crypto.randomUUID();
            const at = String(Date.now());
            await appendTelemetry(redis, [
                Object.entries({
                    acquisition_id: id,
                    causation_id: id,
                    device_id: device,
                    device_code: '1',
                    model_id: model,
                    link_id: linkId,
                    protocol: 'Modbus',
                    source: 'collector',
                    connection_id: crypto.randomUUID(),
                    storage_policy: 'report',
                    observed_at_ms: at,
                    occurred_at_ms: at,
                    online_window_ms: '60000',
                    raw_packet_ids: '[]',
                    raw_payload_hex: '[]',
                    values_json: JSON.stringify({ values: { [point]: { value } } }),
                }).flat(),
            ]);
            await Promise.all(views.map((view) => read(view, String(value))));
        }
        for (const port of ports) {
            const detail = await api(port, 'GET', `/v1/devices/${device}`);
            assert.equal(detail.elements[0].value, '23');
        }
        console.log('PASS both instances deliver committed readings to SSE and HTTP');
    } finally {
        await Promise.all(views.map((view) => view.close()));
        redis.close();
        await db`DELETE FROM telemetry_frame WHERE device_id=${device}`;
        await db`DELETE FROM device WHERE id=${device}`;
        await db`DELETE FROM protocol_config WHERE id=${model}`;
    }
}

const linkView = (snapshot: LinkSnapshot) => {
    assert.equal(snapshot?.code, 0, JSON.stringify(snapshot).slice(0, 500));
    return (snapshot.data?.list ?? snapshot.delta?.upsert)?.find((item) => item.id === linkId);
};
// Link list SSE: a committed write to one link reaches every API instance as an
// entity delta of that row, published through the outbox and the live stream.
const linkId = crypto.randomUUID();
const marker = `multi-instance-${crypto.randomUUID()}`;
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
let streams: SnapshotStream[] = [];
let raw: PausedStream | undefined;
try {
    await ensureAuthSession(db, admin);
    await sessionRevocation();
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${linkId},${marker},'Modbus',${endpoint(1)}::jsonb,${admin},'collector','disabled')`;
    await telemetryAcrossInstances();
    streams = await Promise.all(ports.map((port) => open(port, eventsPath)));
    const initial = await Promise.all(streams.map((stream) => stream.next()));
    assert(
        initial.every((snapshot) => linkView(snapshot)?.debug_enabled === false),
        'both instances must return the link snapshot'
    );

    // A write handled by the second instance must reach the streams of both.
    await api(ports[1], 'PUT', `/v1/links/${linkId}/debug`, { enabled: true });
    const updates = await Promise.all(streams.map((stream) => stream.next()));
    assert(
        updates.every((snapshot) => linkView(snapshot)?.debug_enabled === true),
        'one committed write must reach both API streams'
    );
    console.log('PASS one committed write reached the SSE streams of both API instances');

    await streams[0].close();
    streams[0] = await open(ports[1], eventsPath);
    assert.equal(
        linkView(await streams[0].next())?.debug_enabled,
        true,
        'reconnect must receive current committed state'
    );
    console.log('PASS reconnect receives latest committed snapshot');

    await Promise.all(streams.map((stream) => stream.close()));
    streams = [];
    // About 4 MiB of targets: one snapshot exceeds the application receive buffer.
    const targetCount = 10000;
    await db`UPDATE link SET endpoint=${endpoint(targetCount)}::jsonb WHERE id=${linkId}`;
    const complete = await open(ports[0], eventsPath);
    streams.push(complete);
    const completeView = linkView(await complete.next());
    assert.equal(
        completeView?.endpoint?.targets?.length,
        targetCount,
        'large SSE snapshot must be complete and parseable'
    );
    assert.equal(completeView.endpoint.targets.at(-1).name, target(targetCount - 1).name);

    raw = await rawPaused(ports[0], eventsPath);
    // Changes while the subscriber is paused: the stream must deliver the latest
    // state after resuming instead of an unbounded backlog of older snapshots.
    const latestName = `${marker}-latest`;
    await api(ports[1], 'PUT', `/v1/links/${linkId}/debug`, { enabled: false });
    await db`UPDATE link SET name=${latestName} WHERE id=${linkId}`;
    await api(ports[1], 'PUT', `/v1/links/${linkId}/debug`, { enabled: true });
    // Kernel capacity varies; require a complete latest snapshot after resuming.
    await wait(Number(Bun.env.LIVE_QUERY_SLOW_PAUSE_MS ?? 1500));
    // Each change re-queries committed state, so an earlier event may already
    // carry the rename; the latest state has both the rename and debug enabled.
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
