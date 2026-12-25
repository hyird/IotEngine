import assert from 'node:assert/strict';
import { LiveSubscriptions } from '../../../web/lib/live_subscriptions';
import { SseTransport } from '../../../web/lib/sse_transport';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken as token,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const platform = '00000000-0000-7000-8000-000000000001';
const node = crypto.randomUUID(),
    link = crypto.randomUUID(),
    device = crypto.randomUUID();
const deniedLink = crypto.randomUUID();
const other = crypto.randomUUID(),
    role = crypto.randomUUID();
const identity = `99${String(Date.now()).slice(-12).padStart(12, '0')}0`;
const tag = `edge_link_${crypto.randomUUID()}`;
const hiddenName = `${tag}_stored`;
const collectorLinks = [crypto.randomUUID(), crypto.randomUUID()]
    .map((id) => `ffffffff-ffff-4fff-8fff-${id.slice(-12)}`)
    .sort()
    .reverse();
let actor = admin;
let model = '';
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];

async function request(method: string, path: string, body?: unknown, code = 0) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token(actor)}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    const result = await response.json();
    assert.equal(result.code, code, `${method} ${path}: ${JSON.stringify(result)}`);
    assert.equal(response.ok, code === 0);
    return result.data;
}

async function subscribe(userId = admin, debugLinkId = link) {
    const stream = await openSnapshotSubscription(
        `/v1/links/events?keyword=${tag}&debugLinkId=${debugLinkId}`,
        token(userId)
    );
    streams.push(stream);
    return stream;
}

async function snapshot(
    stream: Awaited<ReturnType<typeof subscribe>>,
    eventName: string,
    code = 0
) {
    for (;;) {
        const event = await stream.next();
        if (event.event !== eventName) continue;
        const result = JSON.parse(event.data);
        assert.equal(result.code, code, event.data);
        return result.data;
    }
}

// Row of `id` carried by the next `links` event: a scope-wide change resends the
// page, an entity-level change sends only the changed row as a delta.
async function nextLinkRow(stream: Awaited<ReturnType<typeof subscribe>>, id: string) {
    for (;;) {
        const event = await stream.next();
        if (event.event !== 'links') continue;
        const result = JSON.parse(event.data);
        assert.equal(result.code, 0, event.data);
        const row = (result.delta ? result.delta.upsert : result.data.list).find(
            (entry: { id: string }) => entry.id === id
        );
        assert(row, event.data);
        return row;
    }
}

function decode(buffer: Buffer) {
    const fields = new Map<number, bigint | Buffer>();
    let position = 0;
    const read = () => {
        let value = 0n,
            shift = 0n;
        for (;;) {
            const byte = buffer[position++];
            assert(byte !== undefined, 'truncated edge configuration');
            value |= BigInt(byte & 127) << shift;
            if (!(byte & 128)) return value;
            shift += 7n;
        }
    };
    while (position < buffer.length) {
        const tag = Number(read());
        if ((tag & 7) === 0) fields.set(tag >> 3, read());
        else {
            assert.equal(tag & 7, 2);
            const length = Number(read());
            fields.set(tag >> 3, buffer.subarray(position, position + length));
            position += length;
        }
    }
    return fields;
}

async function queuedEndpointDebug() {
    // Redis 返回十六进制，避免把二进制 Protobuf 当 UTF-8 字符串解码。
    const wires = (await redis.send('EVAL', [
        "local r={};for _,v in ipairs(redis.call('LRANGE',KEYS[1],0,-1)) do local t={};for i=1,#v do t[i]=string.format('%02x',string.byte(v,i)) end;r[#r+1]=table.concat(t) end;return r",
        '1',
        `iot:edge:config:${node}`,
    ])) as string[];
    for (const wire of wires) {
        const envelope = decode(Buffer.from(wire, 'hex'));
        if (!envelope.has(31)) continue;
        const item = decode(envelope.get(31) as Buffer);
        if (!item.has(10)) continue;
        const endpoint = decode(item.get(10) as Buffer);
        assert.equal((endpoint.get(1) as Buffer).toString('hex'), link.replaceAll('-', ''));
        return endpoint.get(11) === 1n;
    }
    throw Error('edge configuration did not contain the link endpoint');
}

async function revisionCount() {
    return Number(
        (await db`SELECT count(*)::int AS n FROM edge_config_revision WHERE node_id=${node}`)[0].n
    );
}

try {
    await ensureAuthSession(db, admin);
    await db`INSERT INTO edge_node(id,platform_id,imei,name,hostname,enrollment_status,capability)
        VALUES(${node},${platform},${identity},${tag},'fixture-host','approved','{"deviceConfig":true}'::jsonb)`;
    await request('POST', '/v1/protocols', {
        protocol: 'Modbus',
        name: tag,
        config: {
            storagePolicy: 'report',
            readInterval: 10,
            byteOrder: 'BIG_ENDIAN',
            registers: [],
        },
    });
    model = (await db`SELECT id FROM protocol_config WHERE name=${tag}`)[0].id;
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,edge_node_id,created_by)
        VALUES(${link},${hiddenName},'Modbus','{"transport":"tcp","interface":"lo","mode":"TCP Client","ip":"127.0.0.1","port":502}'::jsonb,'enabled','edge',${node},${admin})`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${tag},${link},${model},'{"device_code":"1","remote_control":false}'::jsonb,${admin})`;

    const list = await request('GET', `/v1/links?keyword=${tag}`);
    assert.equal(list.total, 1);
    assert.equal(list.list[0].name, `${tag} · Modbus`);
    assert.equal(list.list[0].id, link);
    assert.equal((await request('GET', `/v1/links?keyword=${hiddenName}`)).total, 0);

    // 手动链路的 ID 故意大于边缘链路，验证先分组排序再分页。
    assert(collectorLinks.every((id) => id > link));
    const collectorEndpoint = (index: number) => ({
        transport: 'tcp',
        mode: 'TCP Server',
        ip: '0.0.0.0',
        port: 59889 + index,
        targets: [],
    });
    for (const [index, id] of collectorLinks.entries()) {
        await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,created_by)
            VALUES(${id},${tag + '_manual_' + id},'Modbus',${collectorEndpoint(index)}::jsonb,'disabled','collector',${admin})`;
    }
    const expectedOrder = [link, ...collectorLinks];
    const ordered = await request('GET', `/v1/links?keyword=${tag}`);
    assert.deepEqual(
        ordered.list.map((entry: { id: string }) => entry.id),
        expectedOrder
    );
    for (let page = 1; page <= expectedOrder.length; page++) {
        const path = `/v1/links?keyword=${tag}&page=${page}&pageSize=1`;
        const result = await request('GET', path);
        assert.equal(result.total, expectedOrder.length);
        assert.deepEqual(
            result.list.map((entry: { id: string }) => entry.id),
            [expectedOrder[page - 1]]
        );
        const stream = await openSnapshotSubscription(
            path.replace('/v1/links?', '/v1/links/events?'),
            token(admin)
        );
        streams.push(stream);
        assert.deepEqual(
            (await snapshot(stream, 'links')).list.map((entry: { id: string }) => entry.id),
            [expectedOrder[page - 1]]
        );
        await stream.close();
    }
    // Stage a due deadline, then open or renew debug on a different link to
    // schedule outbox delivery without replacing the event under test.
    const [expiring, sibling] = collectorLinks;
    const lease = 'iot:debug:lease:link:' + expiring;
    const originalName = `${tag}_manual_${expiring}`;
    await request('PUT', `/v1/links/${expiring}/debug`, { enabled: true });
    const expiryStream = await openSnapshotSubscription(
        `/v1/links/events?keyword=${originalName}`,
        token(admin)
    );
    streams.push(expiryStream);
    assert.equal((await nextLinkRow(expiryStream, expiring)).debug_enabled, true);
    const [deadline] = await db`UPDATE outbox_event SET available_at=clock_timestamp()
        WHERE event_type='debug.expire' AND aggregate_id=${expiring} AND published_at IS NULL RETURNING id`;
    assert(deadline);
    await request('PUT', `/v1/links/${sibling}/debug`, { enabled: true });
    await until(
        async () =>
            (
                await db`SELECT id FROM outbox_event WHERE id=${deadline.id}
        AND published_at IS NULL AND claim_id IS NULL AND available_at>clock_timestamp()+interval '2 minutes'`
            ).length === 1,
        'active debug lease did not postpone its durable deadline'
    );
    await request('PUT', `/v1/links/${expiring}/debug`, { enabled: true });
    await redis.send('DEL', [lease]);
    const due = await db`UPDATE outbox_event SET available_at=clock_timestamp()
        WHERE event_type='debug.expire' AND aggregate_id=${expiring} AND published_at IS NULL RETURNING id`;
    assert.equal(due.length, 1);
    assert.notEqual(due[0].id, deadline.id);
    await request('PUT', `/v1/links/${sibling}/debug`, { enabled: true });
    await until(
        async () =>
            (await db`SELECT id FROM link WHERE id=${expiring} AND NOT debug_enabled`).length === 1,
        'expired debug lease did not disable capture'
    );
    assert.equal((await nextLinkRow(expiryStream, expiring)).debug_enabled, false);
    await expiryStream.close();
    await request('PUT', `/v1/links/${sibling}/debug`, { enabled: false });
    // Interrupt only the first HTTP stream; the recovered connection must read a fresh page.
    const disconnect = new AbortController();
    type LinkPage = { list: { id: string; name: string }[]; total: number };
    const attempts: number[] = [];
    const errors: Error[] = [];
    const resume = Promise.withResolvers<void>();
    const interrupted = Promise.withResolvers<Error>();
    const signal = AbortSignal.timeout(15000);
    const session = { token: token(admin), userId: admin };
    const subscriptions = new LiveSubscriptions({
        session: () => session,
        refresh: async () => false,
        transport: new SseTransport({
            fetch: ((url, init) => {
                if (disconnect.signal.aborted) return fetch(apiBase + String(url), init);
                const signals = init?.signal
                    ? [init.signal, disconnect.signal]
                    : [disconnect.signal];
                return fetch(apiBase + String(url), { ...init, signal: AbortSignal.any(signals) });
            }) as typeof fetch,
            retryDelay: (attempt) => {
                attempts.push(attempt);
                return resume.promise;
            },
        }),
    });
    const page = subscriptions.create<LinkPage>(
        { path: '/v1/links/events', scope: { keyword: tag } },
        'links'
    );
    const snapshots: LinkPage[] = [];
    const deltas: LinkPage[] = [];
    const release = page.subscribe({
        next: (value) => snapshots.push(value),
        delta: (_change, value) => deltas.push(value),
        connectionError: (error) => {
            if (error) interrupted.resolve(error);
        },
        error: (error) => errors.push(error),
    });
    const rename = (name: string) =>
        request('PUT', `/v1/links/${expiring}`, {
            name,
            protocol: 'Modbus',
            endpoint: collectorEndpoint(0),
            status: 'disabled',
        });
    const recoveredName = `${tag}_recovered`;
    try {
        const initial = await page.first(signal);
        assert.equal(initial.list.find((row) => row.id === expiring)?.name, originalName);
        disconnect.abort();
        signal.throwIfAborted();
        signal.addEventListener('abort', () => interrupted.reject(signal.reason), { once: true });
        await interrupted.promise;
        await rename(recoveredName);
        const current = await request('GET', `/v1/links?keyword=${tag}`);
        const row = current.list.find((item: { id: string }) => item.id === expiring);
        assert.equal(row.runtime.state, 'stopped');
        assert.equal(row.name, recoveredName);
        const recovery = page
            .filter((value) =>
                value.list.some((item) => item.id === expiring && item.name === recoveredName)
            )
            .first(signal);
        resume.resolve();
        const restored = await recovery;
        assert.equal(restored.list.find((row) => row.id === expiring)?.name, recoveredName);
        assert.equal(
            snapshots.at(-1),
            restored,
            'failed channel must recover from a full snapshot'
        );
        await rename(originalName);
        const updated = await page
            .filter((value) =>
                value.list.some((row) => row.id === expiring && row.name === originalName)
            )
            .first(signal);
        assert.equal(
            deltas.at(-1),
            updated,
            'next entity change must merge against the recovery snapshot'
        );
        assert.equal(updated.total, initial.total);
        assert.deepEqual(attempts, [1]);
        assert.deepEqual(errors, []);
    } finally {
        release();
        resume.resolve();
    }
    const lastPage = await openSnapshotSubscription(
        `/v1/links/events?keyword=${tag}&page=3&pageSize=1`,
        token(admin)
    );
    streams.push(lastPage);
    assert.equal((await snapshot(lastPage, 'links')).list[0].id, sibling);
    await rename(`unrelated-${crypto.randomUUID()}`);
    const shifted = await snapshot(lastPage, 'links');
    assert.deepEqual(shifted.list, [], 'a previous-page rename left the old window visible');
    assert.equal(shifted.total, 2);
    await rename(originalName);
    assert.equal((await snapshot(lastPage, 'links')).list[0].id, sibling);
    await request('DELETE', `/v1/links/${expiring}`);
    const removed = await snapshot(lastPage, 'links');
    assert.deepEqual(removed.list, []);
    assert.equal(removed.total, 2);
    await lastPage.close();
    await db`DELETE FROM link WHERE id IN (${collectorLinks[0]},${collectorLinks[1]})`;
    console.log('PASS edge links precede manual links in HTTP and SSE across pagination');

    await request(
        'PUT',
        `/v1/links/${link}`,
        { name: 'forbidden', protocol: 'Modbus', endpoint: { mode: 'TCP Client', targets: [] } },
        15001
    );
    await request('DELETE', `/v1/links/${link}`, undefined, 15002);

    await request('PUT', `/v1/links/${link}/debug`, { enabled: true });
    assert.equal(await queuedEndpointDebug(), true);
    const revision = await revisionCount();
    await request('PUT', `/v1/links/${link}/debug`, { enabled: true });
    assert.equal(await revisionCount(), revision, 'same debug value created another edge revision');

    const subscription = await subscribe();
    assert.equal((await snapshot(subscription, 'links')).list[0].debug_enabled, true);
    assert.deepEqual(await snapshot(subscription, 'packets'), []);
    await redis.send('DEL', [`iot:debug:lease:link:${link}`]);
    await subscription.expectQuiet(16000);
    assert.equal(
        Number(await redis.send('EXISTS', [`iot:debug:lease:link:${link}`])),
        0,
        'SSE comment heartbeat recreated an expired debug lease'
    );
    const linkChanges = await watchTopic(redisUrl, 'link');
    const renamed = nextLinkRow(subscription, link);
    await request('PUT', `/v1/edge-nodes/${node}/name`, { name: `${tag}_renamed` });
    assert.equal((await renamed).name, `${tag}_renamed · Modbus`);
    await linkChanges.settled();
    assert.deepEqual(linkChanges.payloads, [link]);
    await request('PUT', `/v1/edge-nodes/${node}/name`, { name: `${tag}_renamed` });
    await linkChanges.settled();
    assert.deepEqual(linkChanges.payloads, [link]);
    await linkChanges.close();
    await subscription.expectQuiet(750);
    await subscription.close();
    assert.equal(
        (await db`SELECT name FROM link WHERE id=${link}`)[0].name,
        hiddenName,
        'display rename changed persisted link identity'
    );

    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${other},${other},'unused-test-password')`;
    await ensureAuthSession(db, other);
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:link:query","iot:link:edit"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${crypto.randomUUID()},${other},${role})`;
    // 未曾建立授权订阅的独立资源，避免已关闭旧 socket 的异步清理影响 TTL 证据。
    await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,edge_node_id,created_by,debug_enabled)
        VALUES(${deniedLink},${tag + '_denied'},'Modbus','{"transport":"tcp","interface":"lo","mode":"TCP Client","ip":"127.0.0.1","port":1502}'::jsonb,'disabled','edge',${node},${admin},true)`;
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
        VALUES(${crypto.randomUUID()},'user',${other},'link',${link},'["read"]'::jsonb,${admin}),
              (${crypto.randomUUID()},'user',${other},'link',${deniedLink},'["read"]'::jsonb,${admin})`;
    actor = other;
    await request('PUT', `/v1/links/${link}/debug`, { enabled: false }, 15007);
    await redis.send('SET', [`iot:debug:lease:link:${deniedLink}`, '1', 'PX', '60000']);
    const deniedTtl = Number(await redis.send('PTTL', [`iot:debug:lease:link:${deniedLink}`]));
    const denied = await subscribe(other, deniedLink);
    assert.equal((await snapshot(denied, 'links')).total, 1);
    await snapshot(denied, 'packets', 15007);
    await denied.expectQuiet(16000);
    const remainingDeniedTtl = Number(
        await redis.send('PTTL', [`iot:debug:lease:link:${deniedLink}`])
    );
    assert(
        remainingDeniedTtl > 0 && remainingDeniedTtl < deniedTtl - 10000,
        `unauthorized debug SSE renewed another owner's debug lease: before=${deniedTtl}, after=${remainingDeniedTtl}`
    );
    await denied.close();
    assert.equal(
        (await db`SELECT debug_enabled FROM link WHERE id=${link}`)[0].debug_enabled,
        true
    );
    actor = admin;
    await request('PUT', `/v1/roles/${role}`, { permissions: ['iot:link:query'] });
    actor = other;
    await request('PUT', `/v1/links/${link}/debug`, { enabled: false }, 11007);
    actor = admin;
    await db`UPDATE link SET created_by=${other} WHERE id=${link}`;
    await request('PUT', `/v1/links/${link}/debug`, { enabled: false });
    assert.equal(await queuedEndpointDebug(), false);
    assert.equal(await revisionCount(), revision + 1);
    await db`UPDATE edge_node SET capability='{}'::jsonb WHERE id=${node}`;
    await request('PUT', `/v1/links/${link}/debug`, { enabled: true }, 15009);
    await db`UPDATE link SET debug_enabled=true WHERE id=${link}`;
    await request('PUT', `/v1/links/${link}/debug`, { enabled: false });
    assert.equal(
        (await db`SELECT debug_enabled FROM link WHERE id=${link}`)[0].debug_enabled,
        false
    );
    assert.equal(
        await revisionCount(),
        revision + 1,
        'unsupported node received an inapplicable debug configuration'
    );
    await db`UPDATE edge_node SET capability='{"deviceConfig":true}'::jsonb,enrollment_status='pending' WHERE id=${node}`;
    await request('PUT', `/v1/links/${link}/debug`, { enabled: true }, 15009);
    await db`UPDATE edge_node SET enrollment_status='approved',name='',hostname='fixture-host' WHERE id=${node}`;
    assert.equal(
        (await request('GET', '/v1/links?keyword=fixture-host')).list.find(
            (entry: { id: string }) => entry.id === link
        ).name,
        'fixture-host · Modbus'
    );
    await db`UPDATE edge_node SET hostname='' WHERE id=${node}`;
    assert.equal(
        (await request('GET', `/v1/links?keyword=${identity}`)).list[0].name,
        `${identity} · Modbus`
    );
    console.log(
        'PASS edge link debug HTTP/SSE, owner authorization, snapshot wire, derived name/search and rename event idempotency'
    );
} finally {
    for (const stream of streams) await stream.close();
    await redis.send('DEL', [
        `iot:debug:lease:link:${link}`,
        `iot:debug:lease:link:${deniedLink}`,
        ...collectorLinks.map((id) => `iot:debug:lease:link:${id}`),
        `iot:edge:config:${node}`,
        `iot:edge:config-revision:${node}`,
    ]);
    await db`DELETE FROM device WHERE id=${device}`;
    await db`DELETE FROM edge_config_revision WHERE node_id=${node}`;
    await db`DELETE FROM link WHERE id IN (${link},${deniedLink},${collectorLinks[0]},${collectorLinks[1]})`;
    if (model) await db`DELETE FROM protocol_config WHERE id=${model}`;
    await db`DELETE FROM edge_node WHERE id=${node}`;
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${other}`;
    await db`DELETE FROM sys_user_role WHERE user_id=${other}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM sys_user WHERE id=${other}`;
    redis.close();
    await db.close();
}
