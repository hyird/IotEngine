import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
} from '../../fixtures/integration/integration-helpers-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
let actor: string | null = null;
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];
const admin = ADMIN_USER_ID;
const other = crypto.randomUUID();
const role = crypto.randomUUID();
const tag = `link_http_${crypto.randomUUID()}`;
const acquisition = crypto.randomUUID();
const packet = crypto.randomUUID();
let link = '';
const runtimeLink = crypto.randomUUID();
const runtimeOwner = crypto.randomUUID();
const runtimeTag = `link_runtime_${crypto.randomUUID()}`;
const runtimeTargets = [crypto.randomUUID(), crypto.randomUUID()];
const runtimeOwnerKey = `iot:v2:owner:link:${runtimeLink}`;
const runtimeKeys = [0, 1].map(
    (worker) => `iot:runtime:link:${runtimeLink}:worker:${runtimeOwner}:${worker}`
);
const token = (userId) => signAccessToken(userId);
async function send(method: string, path: string, data?: unknown, raw = false) {
    const headers = new Headers({ 'Content-Type': 'application/json', Accept: 'application/json' });
    if (actor) headers.set('Authorization', `Bearer ${token(actor)}`);
    const response = await fetch(apiBase + path, {
        method,
        headers,
        body: data === undefined ? undefined : raw ? String(data) : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    return { response, reply: await response.json() };
}
async function request(method: string, path: string, data?: unknown, code = 0, raw = false) {
    const { response, reply } = await send(method, path, data, raw);
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    return reply.data;
}
async function subscribe(path: string, userId = admin) {
    const stream = await openSnapshotSubscription(path, token(userId));
    streams.push(stream);
    return stream;
}
async function snapshot(stream: Awaited<ReturnType<typeof subscribe>>, eventName = 'links') {
    let event = await stream.next();
    while (event.event !== eventName && event.event !== 'error') event = await stream.next();
    assert.equal(event.event, eventName);
    assert.equal(JSON.parse(event.data).code, 0);
    return JSON.parse(event.data).data;
}
// Entity changes of a visible link arrive as `{delta:{upsert,remove}}` in the snapshot row shape.
async function delta(stream: SnapshotSubscription, eventName = 'links') {
    let event = await stream.next();
    while (event.event !== eventName && event.event !== 'error') event = await stream.next();
    assert.equal(event.event, eventName);
    const payload = JSON.parse(event.data);
    assert.equal(payload.code, 0);
    assert(payload.delta, `${eventName} must answer an entity change with a delta: ${event.data}`);
    return payload.delta as { upsert: any[]; remove: string[] };
}
function change(topic: string, ...ids: string[]) {
    return redis.send('PUBLISH', [sharedChannel(redisUrl, `live:topic:${topic}`), ids.join(',')]);
}

async function pubsubClients() {
    const fixtureDb = String(Number(new URL(redisUrl).pathname.slice(1) || '0'));
    const clients = String(await redis.send('CLIENT', ['LIST', 'TYPE', 'PUBSUB'])).trim();
    return clients
        ? clients
              .split('\n')
              .map((line) =>
                  Object.fromEntries(
                      line
                          .trim()
                          .split(' ')
                          .map((field) => {
                              const separator = field.indexOf('=');
                              return [field.slice(0, separator), field.slice(separator + 1)];
                          })
                  )
              )
              .filter((client) => client.db === fixtureDb)
        : [];
}

async function linkQueryIsBlocked() {
    const [blocked] = await db`SELECT EXISTS (
        SELECT 1 FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND relation='link'::regclass AND NOT granted
    ) AS waiting`;
    return Boolean(blocked.waiting);
}

async function verifySubscriptionRaceAndRecovery() {
    const raceId = crypto.randomUUID();
    const marker = `${tag}_subscription_race`;
    const latest = `${marker}_committed`;
    const workerSubscriptions = (await pubsubClients()).filter(
        (client) => Number(client.psub) >= 1
    );
    assert(
        workerSubscriptions.length >= 1,
        'Workers must maintain persistent LiveHub Pub/Sub subscriptions'
    );
    let opening: Promise<SnapshotSubscription> | undefined;
    let first: SnapshotSubscription | undefined;
    let second: SnapshotSubscription | undefined;
    try {
        await ensureAuthSession(db, admin);
        await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by)
            VALUES(${raceId},${marker},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":59887,"targets":[]}'::jsonb,'disabled','collector',${admin})`;
        await db.begin(async (transaction) => {
            // Block the initial business query without blocking Redis. The SSE
            // must already subscribe via LiveHub while its query waits.
            await transaction`LOCK TABLE link IN ACCESS EXCLUSIVE MODE`;
            opening = subscribe(`/v1/links/events?keyword=${marker}`);
            void opening.catch(() => {});
            const deadline = Date.now() + 10000;
            for (;;) {
                if (await linkQueryIsBlocked()) {
                    break;
                }
                if (Date.now() >= deadline) {
                    const waitingQueries = await db`SELECT left(a.query, 500) AS query
                        FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
                        WHERE a.datname=current_database() AND l.relation='link'::regclass AND NOT l.granted`;
                    assert.fail(
                        `SSE must reach the link query barrier while LiveHub holds its subscription: ${JSON.stringify(waitingQueries)}`
                    );
                }
                await Bun.sleep(10);
            }
            await transaction`UPDATE link SET name=${latest} WHERE id=${raceId}`;
            // Publish while the snapshot is suspended: it cannot disappear in
            // the subscribe/snapshot gap, even if PostgreSQL took an old view.
            assert(Number(await change('link', raceId)) > 0);
        });
        assert(opening);
        first = await opening;
        let answer = JSON.parse((await first.next()).data);
        while (
            !(answer.data?.list ?? answer.delta?.upsert ?? []).some(
                (row: { id: string; name: string }) => row.id === raceId && row.name === latest
            )
        ) {
            assert.equal(answer.code, 0);
            answer = JSON.parse((await first.next()).data);
        }
        await first.expectQuiet(1000);
        const firstClients = new Set((await pubsubClients()).map((client) => client.id));
        second = await subscribe(`/v1/links/events?keyword=${marker}`);
        const secondInitial = await snapshot(second);
        assert.equal(secondInitial.list[0].name, latest);
        const secondClients = (await pubsubClients()).filter(
            (client) => !firstClients.has(client.id)
        );
        assert.equal(
            secondClients.length,
            0,
            'SSE must multiplex over Worker LiveHub Pub/Sub without extra per-SSE Redis connections'
        );
        // Interrupt the Worker LiveHub Pub/Sub subscriptions, not Redis command pools.
        // Identical persisted state still needs ONE recovery frame.
        for (const worker of workerSubscriptions) {
            assert.equal(Number(await redis.send('CLIENT', ['KILL', 'ID', worker.id])), 1);
        }
        const recovered = JSON.parse((await first.next()).data);
        assert.equal(recovered.code, 0);
        assert(recovered.data?.list, 'recovery must be a complete snapshot, not a delta');
        assert.deepEqual(recovered.data, secondInitial);
        const recoveredSecond = JSON.parse((await second.next()).data);
        assert.equal(recoveredSecond.code, 0);
        assert.deepEqual(recoveredSecond.data, secondInitial);
        await Promise.all([first.expectQuiet(1600), second.expectQuiet(1600)]);
        console.log(
            'PASS SSE subscribes before snapshot, closes the snapshot race, and independently recovers once even for identical state'
        );
    } finally {
        if (!first && opening) first = await opening.catch(() => undefined);
        await first?.close();
        await second?.close();
        await db`DELETE FROM outbox_event WHERE aggregate_id=${raceId}`;
        await db`DELETE FROM link WHERE id=${raceId}`;
    }
}

async function verifyMqttClientIdentity() {
    const prefix = `mqtt-${crypto.randomUUID()}`;
    const clientId = `Collector-${prefix}`;
    type Broker = {
        id: string;
        name: string;
        ip: string;
        port: number;
        mqtt: { clientId: string };
    };
    const broker = (ip: string, port = 1883, client = clientId): Broker => ({
        id: crypto.randomUUID(),
        name: 'broker',
        ip,
        port,
        mqtt: { clientId: client },
    });
    const config = (suffix: string, ...targets: Broker[]) => ({
        name: `${prefix}-${suffix}`,
        protocol: 'MQTT',
        status: 'disabled',
        endpoint: { mode: 'TCP Client', targets },
    });
    const list = async () => (await request('GET', `/v1/links?keyword=${prefix}`)).list;
    try {
        const attempts = [
            config('a', broker('broker.example.test')),
            config('b', broker('BROKER.example.test.')),
        ];
        const saves = await Promise.all(attempts.map((body) => send('POST', '/v1/links', body)));
        const winner = saves.findIndex(({ response }) => response.ok);
        assert.notEqual(winner, -1);
        assert.equal(saves[winner].reply.code, 0);
        assert.equal(saves[1 - winner].response.status, 409);
        assert.equal(saves[1 - winner].reply.code, 15004);
        const [saved] = await list();
        assert.equal(saved.name, attempts[winner].name);
        assert.equal(saved.endpoint.targets[0].mqtt.clientId, clientId);
        const url = `/v1/links/${saved.id}`;
        await request('PUT', url, { ...attempts[winner], name: `${prefix}-renamed` });

        const other = config(
            'other',
            broker('broker.example.test', 1883, clientId.toLowerCase()),
            broker('broker.example.test', 1884),
            broker('2001:db8::1')
        );
        await request('POST', '/v1/links', other);
        await request(
            'PUT',
            url,
            config('rejected', broker('unrelated.test'), broker('2001:0DB8:0:0::1')),
            15004
        );
        const unchanged = (await list()).find((row: { id: string }) => row.id === saved.id);
        assert.equal(unchanged.name, `${prefix}-renamed`);
        assert.equal(unchanged.endpoint.targets[0].mqtt.clientId, clientId);
        await request('DELETE', url);
        await request('POST', '/v1/links', attempts[1 - winner]);
    } finally {
        await db`DELETE FROM outbox_event WHERE aggregate_type='link' AND aggregate_id IN (SELECT id::text FROM link WHERE starts_with(name,${prefix}))`;
        await db`DELETE FROM sys_resource_grant WHERE resource_type='link' AND resource_id IN (SELECT id::text FROM link WHERE starts_with(name,${prefix}))`;
        await db`DELETE FROM link WHERE starts_with(name,${prefix})`;
    }
}

async function verifyRuntimeAggregation() {
    await redis.send('SET', [runtimeOwnerKey, runtimeOwner, 'EX', '300']);
    const endpoint = {
        transport: 'tcp',
        mode: 'TCP Client',
        targets: runtimeTargets.map((id, index) => ({
            id,
            name: `broker-${index}`,
            ip: '127.0.0.1',
            port: 1883 + index,
            status: 'enabled',
        })),
    };
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by) VALUES(${runtimeLink},${runtimeTag},'MQTT',${endpoint}::jsonb,'disabled','collector',${admin})`;
    type State = { state: string; reason: string; error: string; last_activity_at_ms: string };
    const connected = (time: string): State => ({
        state: 'connected',
        reason: '',
        error: '',
        last_activity_at_ms: time,
    });
    const standby: State = {
        state: 'reconnecting',
        reason: 'target_owned',
        error: '目标已由其他 Collector Worker 持有',
        last_activity_at_ms: '0',
    };
    const failed: State = {
        state: 'reconnecting',
        reason: 'connection_refused',
        error: '连接被拒绝',
        last_activity_at_ms: '1000',
    };
    const fatal: State = {
        ...failed,
        state: 'error',
        reason: 'invalid_address',
        error: '目标地址无效',
    };
    async function worker(index: number, state: State, targets: State[], connections: number) {
        const fields: Record<string, string> = {
            state: state.state,
            state_reason: state.reason,
            error: state.error,
            connection_count: String(connections),
            remote_endpoints: connections ? `127.0.0.1:${1883 + index}` : '',
            last_activity_at_ms: state.last_activity_at_ms,
            updated_at_ms: String(Date.now()),
        };
        for (const [position, target] of targets.entries()) {
            for (const [name, value] of Object.entries(target))
                fields[`target:${runtimeTargets[position]}:${name}`] = value;
        }
        await redis.send('HSET', [runtimeKeys[index], ...Object.entries(fields).flat()]);
    }
    async function detail() {
        return (await request('GET', `/v1/links?keyword=${runtimeTag}`)).list[0];
    }
    function healthy(item: any) {
        assert.equal(item.runtime.state, 'connected');
        assert.equal(item.runtime.reason, '');
        assert.equal(item.runtime.error, '');
        assert.equal(item.runtime.clientCount, 2);
        for (const target of item.endpoint.targets) {
            assert.equal(target.runtime.state, 'connected');
            assert.equal(target.runtime.reason, '');
            assert.equal(target.runtime.error, '');
        }
        assert.equal(Date.parse(item.endpoint.targets[0].runtime.lastActivityAt), 1000);
        assert.equal(Date.parse(item.endpoint.targets[1].runtime.lastActivityAt), 5000);
    }
    await worker(0, connected('1234'), [connected('1234'), standby], 1);
    await worker(1, standby, [standby, connected('5678')], 1);
    healthy(await detail());
    const stream = await subscribe(`/v1/links/events?keyword=${runtimeTag}`);
    healthy((await snapshot(stream)).list[0]);
    // 换到另一 Worker 后仍取同一目标的完整有效状态，不能依赖 Redis 扫描顺序。
    await worker(0, standby, [standby, connected('5678')], 1);
    await worker(1, connected('1234'), [connected('1234'), standby], 1);
    healthy(await detail());
    async function changed() {
        const next = delta(stream);
        await change('link', runtimeLink);
        const { upsert, remove } = await next;
        assert.deepEqual(remove, []);
        assert.equal(upsert.length, 1);
        assert.equal(upsert[0].id, runtimeLink);
        return upsert[0];
    }
    await worker(0, standby, [standby, standby], 0);
    await worker(1, failed, [failed, fatal], 0);
    const disconnected = await changed();
    assert.equal(disconnected.runtime.state, 'reconnecting');
    assert.equal(disconnected.runtime.reason, 'connection_refused');
    assert.equal(disconnected.runtime.error, '连接被拒绝');
    assert.equal(disconnected.runtime.clientCount, 0);
    assert.equal(disconnected.endpoint.targets[0].runtime.reason, 'connection_refused');
    assert.equal(disconnected.endpoint.targets[1].runtime.state, 'error');
    assert.equal(disconnected.endpoint.targets[1].runtime.error, '目标地址无效');
    await redis.send('DEL', [runtimeKeys[1]]);
    const waiting = await changed();
    for (const state of [
        waiting.runtime,
        ...waiting.endpoint.targets.map((target: any) => target.runtime),
    ]) {
        assert.equal(state.state, 'connecting');
        assert.equal(state.reason, '');
        assert.equal(state.error, '');
    }
    await redis.send('DEL', [runtimeOwnerKey]);
    const stopped = await changed();
    assert.equal(stopped.runtime.state, 'stopped');
    assert.equal(stopped.runtime.clientCount, 0);
    assert(stopped.endpoint.targets.every((target: any) => target.runtime.state === 'stopped'));
    await redis.send('SET', [runtimeOwnerKey, runtimeOwner, 'EX', '300']);
    await worker(0, connected('1234'), [connected('1234'), standby], 1);
    await worker(1, standby, [standby, connected('5678')], 1);
    healthy(await changed());
    // Another link's change is not visible on this filtered page.
    await change('link', crypto.randomUUID());
    await stream.expectQuiet(1000);
    await db.begin(async (transaction) => {
        await transaction`LOCK TABLE link IN ACCESS EXCLUSIVE MODE`;
        await change('link', runtimeLink);
        const blockedBy = Date.now() + 10000;
        while (!(await linkQueryIsBlocked())) {
            assert(
                Date.now() < blockedBy,
                'link update did not reach the query cancellation barrier'
            );
            await Bun.sleep(10);
        }
        await stream.close();
        const subscribers = (await redis.send('PUBSUB', [
            'NUMSUB',
            sharedChannel(redisUrl, 'live:topic:link'),
        ])) as unknown[];
        assert(
            Number(subscribers[1]) >= 1,
            `Worker LiveHub must retain persistent link topic subscription: ${JSON.stringify(subscribers)}`
        );
        // Cancellation discards the libpq connection. PostgreSQL can retain a
        // blocked backend until its lock wait completes; it must not retain the
        // application's connection-pool lease or its subscription.
        await Promise.all(
            Array.from({ length: 8 }, () => request('GET', '/v1/roles?keyword=closed_link_view'))
        );
    });
    const drainedBy = Date.now() + 10000;
    while (await linkQueryIsBlocked()) {
        assert(
            Date.now() < drainedBy,
            'closed link query did not drain after releasing its database lock'
        );
        await Bun.sleep(10);
    }
    console.log(
        'PASS closing SSE cancels its subscription and releases query capacity during an in-flight database wait'
    );
}
try {
    await ensureAuthSession(db, admin);
    await request('GET', '/v1/links', undefined, 11004);
    actor = admin;
    await verifyMqttClientIdentity();
    await verifyRuntimeAggregation();
    await verifySubscriptionRaceAndRecovery();
    const endpoint = {
        transport: 'tcp',
        mode: 'TCP Server',
        ip: '0.0.0.0',
        port: 59888,
        targets: [],
    };
    const configuration = {
        execution: 'collector',
        name: tag,
        protocol: 'Modbus',
        endpoint,
        status: 'disabled',
    };
    const subscription = await subscribe(`/v1/links/events?keyword=${tag}`);
    assert.equal((await snapshot(subscription)).total, 0);
    const created = snapshot(subscription);
    await request('POST', '/v1/links', configuration);
    const list = await created;
    assert.equal(list.total, 1);
    link = list.list[0].id;
    const detail = list.list[0];
    assert.equal(detail.created_by, admin);
    assert.equal(detail.endpoint.port, 59888);
    assert.equal(detail.endpoint.mode, 'TCP Server');
    assert.equal(
        (
            await db`SELECT count(*)::int AS n FROM outbox_event WHERE aggregate_type='link' AND aggregate_id=${link} AND action='created'`
        )[0].n,
        1
    );
    assert((await request('GET', '/v1/links/enums')).protocols.includes('Modbus'));
    await request('PUT', `/v1/links/${link}`, {}, 10001);
    await request('PUT', `/v1/links/${link}`, { ...configuration, name: '' }, 15002);
    await request('PUT', `/v1/links/${link}`, { ...configuration, protocol: 'invalid' }, 10001);
    await request('PUT', `/v1/links/${link}`, { ...configuration, protocol: 'SL651' }, 15006);
    const renamed = delta(subscription);
    await request('PUT', `/v1/links/${link}`, { ...configuration, name: `${tag}_updated` });
    assert.deepEqual(
        (await renamed).upsert.map((row) => [row.id, row.name]),
        [[link, `${tag}_updated`]]
    );
    await subscription.close();
    await request('PUT', `/v1/links/${link}/debug`, { enabled: true });
    const debugSubscription = await subscribe(
        `/v1/links/events?keyword=${tag}&debugLinkId=${link}`
    );
    const debugLinks = await snapshot(debugSubscription);
    assert.equal(debugLinks.list[0].id, link);
    assert.equal(debugLinks.list[0].debug_enabled, true);
    assert.deepEqual(await snapshot(debugSubscription, 'packets'), []);
    const debugPush = snapshot(debugSubscription, 'packets');
    await redis.send('HSET', [
        `iot:debug:v4:acquisition:${acquisition}`,
        'state',
        'completed',
        'started_at_ms',
        '1000',
    ]);
    await redis.send('HSET', [
        `iot:debug:v4:packet:${packet}`,
        'acquisition_id',
        acquisition,
        'payload_hex',
        '00FF',
        'direction',
        'rx',
        'time_ms',
        '1001',
    ]);
    await redis.send('ZADD', [`iot:debug:v4:acquisition:${acquisition}:packets`, '1001', packet]);
    await redis.send('ZADD', [`iot:debug:v4:link:${link}`, '1000', acquisition]);
    await change('packet-debug', link);
    const debug = await debugPush;
    assert.equal(debug[0].id, acquisition);
    assert.equal(debug[0].packets[0].payload_hex, '00FF');
    await debugSubscription.expectQuiet(1000);
    // Packets of another link must not reload this debug view.
    await change('packet-debug', crypto.randomUUID());
    await debugSubscription.expectQuiet(1000);
    await request('PUT', `/v1/links/${link}`, { ...configuration, name: `${tag}_debug_open` });
    assert.equal((await delta(debugSubscription)).upsert[0].name, `${tag}_debug_open`);
    await debugSubscription.close();
    await request('GET', '/v1/links/events?debugLinkId=invalid', undefined, 10001);
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${other},${other},'unused-test-password')`;
    await ensureAuthSession(db, other);
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:link:query","iot:link:edit","iot:link:delete"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${crypto.randomUUID()},${other},${role})`;
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
        VALUES(${crypto.randomUUID()},'user',${other},'link',${link},'["read"]'::jsonb,${admin})`;
    actor = other;
    await request('POST', '/v1/links', { ...configuration, name: `${tag}_denied` }, 11007);
    await request('PUT', `/v1/links/${link}`, configuration, 15007);
    await request('DELETE', `/v1/links/${link}`, undefined, 15007);
    await db`UPDATE sys_role SET permissions='["iot:link:query"]'::jsonb WHERE id=${role}`;
    await redis.send('PUBLISH', [sharedChannel(redisUrl, 'outbox:notify'), '1']);
    const deniedDebug = await subscribe(
        `/v1/links/events?keyword=${tag}&debugLinkId=${link}`,
        other
    );
    assert.equal((await snapshot(deniedDebug)).total, 1);
    const deniedPacketEvent = await deniedDebug.next();
    assert.equal(deniedPacketEvent.event, 'packets');
    assert.equal(JSON.parse(deniedPacketEvent.data).code, 11007);
    actor = admin;
    await request('PUT', `/v1/links/${link}`, { ...configuration, name: `${tag}_query_only` });
    assert.equal((await delta(deniedDebug)).upsert[0].name, `${tag}_query_only`);
    await deniedDebug.close();
    await request(
        'POST',
        '/v1/links',
        {
            name: `${tag}_edge`,
            execution: 'edge',
            edge_node_id: crypto.randomUUID(),
            protocol: 'Modbus',
            endpoint: { transport: 'serial', interface: '/dev/ttyS0', baud_rate: 299 },
            status: 'disabled',
        },
        15002
    );
    await request('DELETE', `/v1/links/${link}`);
    assert.equal((await request('GET', `/v1/links?keyword=${tag}`)).total, 0);
    assert.equal((await fetch(apiBase + '/v1/links')).status, 401);
    console.log(
        'PASS link HTTP/SSE: multi-worker target aggregation, failure/recovery, CRUD, typed update validation, committed outbox, debug push and original owner checks'
    );
} finally {
    await redis.send('DEL', [runtimeOwnerKey, ...runtimeKeys]);
    await db`DELETE FROM outbox_event WHERE aggregate_id=${runtimeLink}`;
    await db`DELETE FROM link WHERE id=${runtimeLink}`;
    await redis.send('DEL', [
        `iot:debug:v4:link:${link}`,
        `iot:debug:v4:acquisition:${acquisition}`,
        `iot:debug:v4:acquisition:${acquisition}:packets`,
        `iot:debug:v4:packet:${packet}`,
    ]);
    if (link) {
        await db`DELETE FROM outbox_event WHERE aggregate_id=${link}`;
        await db`DELETE FROM link WHERE id=${link}`;
    }
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${other}`;
    await db`DELETE FROM sys_user_role WHERE user_id=${other}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM sys_user WHERE id=${other}`;
    for (const stream of streams) await stream.close();
    redis.close();
    await db.close();
}
