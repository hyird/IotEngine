import assert from 'node:assert/strict';
import { openTelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const tag = `access_http_${crypto.randomUUID()}`;
const point = crypto.randomUUID();
const peer = crypto.randomUUID();
let model = '',
    link = '',
    device = '',
    key = '',
    webhook = '';
async function request(
    method: string,
    path: string,
    data?: unknown,
    code = 0,
    actor: string | null = admin,
    raw = false
) {
    const headers = new Headers({ 'Content-Type': 'application/json', Accept: 'application/json' });
    if (actor) headers.set('Authorization', `Bearer ${signAccessToken(actor)}`);
    const response = await fetch(apiBase + path, {
        method,
        headers,
        body: data === undefined ? undefined : raw ? String(data) : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    return reply.data;
}
async function publicList(accessKey: string, status = 200, accept = 'application/json') {
    const response = await fetch(`${apiBase}/open-api/device/list`, {
        headers: { 'X-Access-Key': accessKey, Accept: accept },
        signal: AbortSignal.timeout(10000),
    });
    assert.equal(response.status, status);
    return response.json();
}
async function publicSseError(
    path: string,
    accessKey: string | undefined,
    status: number,
    code: number
) {
    const headers = new Headers({ Accept: 'text/event-stream' });
    if (accessKey !== undefined) headers.set('X-Access-Key', accessKey);
    const response = await fetch(apiBase + path, { headers, signal: AbortSignal.timeout(10000) });
    assert.equal(
        response.status,
        status,
        `initial public SSE failure changed HTTP status: ${path}`
    );
    assert(
        response.headers.get('content-type')?.includes('application/json'),
        'initial denial must be a JSON HTTP response, not an SSE frame'
    );
    assert.equal((await response.json()).code, code);
}
async function publicStream(accessKey: string, accept = 'text/event-stream') {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 10000);
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    try {
        await ensureAuthSession(db, admin);
        const response = await fetch(`${apiBase}/open-api/device/list`, {
            headers: { 'X-Access-Key': accessKey, Accept: accept },
            signal: controller.signal,
        });
        assert.equal(response.status, 200);
        assert(response.headers.get('content-type')?.includes('text/event-stream'));
        assert(response.body);
        reader = response.body.getReader();
        const decoder = new TextDecoder();
        let pending = '';
        for (;;) {
            const part: Bun.ReadableStreamDefaultReadResult<Uint8Array> = await reader.read();
            assert(!part.done, 'public SSE ended before initial data');
            pending += decoder.decode(part.value, { stream: true });
            pending = pending.replaceAll('\r\n', '\n');
            let boundary = pending.indexOf('\n\n');
            while (boundary >= 0) {
                const frame = pending.slice(0, boundary);
                pending = pending.slice(boundary + 2);
                if (frame.split('\n').includes('event: snapshot'))
                    return JSON.parse(
                        frame
                            .split('\n')
                            .filter((line) => line.startsWith('data:'))
                            .map((line) => line.slice(5).trimStart())
                            .join('\n')
                    );
                boundary = pending.indexOf('\n\n');
            }
        }
    } finally {
        clearTimeout(timeout);
        controller.abort();
        await reader?.cancel().catch(() => {});
    }
}
// Raw SSE frames of one third-party stream, parsed into event/id/data.
async function publicFrames(path: string, accessKey: string) {
    const controller = new AbortController();
    const response = await fetch(`${apiBase}${path}`, {
        headers: { 'X-Access-Key': accessKey, Accept: 'text/event-stream' },
        signal: controller.signal,
    });
    assert.equal(response.status, 200);
    assert(response.body);
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let pending = '';
    async function next(): Promise<{ event: string; id: string; data: string }> {
        const timer = setTimeout(() => controller.abort(), 20000);
        try {
            await ensureAuthSession(db, admin);
            for (;;) {
                pending = pending.replaceAll('\r\n', '\n');
                const boundary = pending.indexOf('\n\n');
                if (boundary >= 0) {
                    const lines = pending.slice(0, boundary).split('\n');
                    pending = pending.slice(boundary + 2);
                    const field = (name: string) =>
                        lines
                            .filter((line) => line.startsWith(`${name}:`))
                            .map((line) => line.slice(name.length + 1).trimStart())
                            .join('\n');
                    if (lines.every((line) => line.startsWith(':'))) continue;
                    return { event: field('event'), id: field('id'), data: field('data') };
                }
                const part = await reader.read();
                assert(!part.done, 'public SSE ended early');
                pending += decoder.decode(part.value, { stream: true });
            }
        } finally {
            clearTimeout(timer);
        }
    }
    return {
        next,
        close: () => {
            controller.abort();
            void reader.cancel().catch(() => {});
        },
    };
}
try {
    await ensureAuthSession(db, admin);
    await request('GET', '/v1/open-access/keys', undefined, 11004, null);
    await publicSseError('/open-api/device/list', undefined, 401, 19010);
    await publicSseError('/open-api/device/list', 'ak_invalid', 401, 19010);
    await request('POST', '/v1/protocols', {
        protocol: 'Modbus',
        name: tag,
        config: {
            storagePolicy: 'report',
            readInterval: 10,
            byteOrder: 'BIG_ENDIAN',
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
        },
    });
    model = (await db`SELECT id FROM protocol_config WHERE name=${tag}`)[0].id;
    await request('POST', '/v1/links', {
        execution: 'collector',
        name: tag,
        protocol: 'Modbus',
        endpoint: { transport: 'tcp', mode: 'TCP Server', ip: '0.0.0.0', port: 59963, targets: [] },
        status: 'disabled',
    });
    link = (await db`SELECT id FROM link WHERE name=${tag}`)[0].id;
    await request('POST', '/v1/devices', {
        name: tag,
        device_code: tag.replace(/[^a-zA-Z0-9]/g, ''),
        link_id: link,
        protocol_config_id: model,
        status: 'disabled',
        online_timeout: 120,
        remote_control: true,
        modbus_mode: 'TCP',
        slave_id: 1,
        timezone: '+08:00',
        heartbeat: { mode: 'OFF' },
        registration: { mode: 'ASCII', content: tag },
    });
    device = (await db`SELECT id FROM device WHERE name=${tag}`)[0].id;
    assert(
        (await request('GET', '/v1/open-access/devices/options')).some(
            (row: { id: string }) => row.id === device
        )
    );
    assert(Array.isArray(await request('GET', '/v1/open-access/keys')));
    const created = await request('POST', '/v1/open-access/keys', {
        name: tag,
        status: 'enabled',
        scopes: ['device:realtime'],
        deviceIds: [device],
        remark: 'retained',
        expiresAt: '2099-01-01T00:00:00Z',
    });
    key = created.id;
    assert.match(created.accessKey, /^ak_[0-9a-f]{48}$/);
    const active = 'iot:open-access:session:active';
    const [creation] = await db`SELECT id, attempts, published_at, claim_id FROM outbox_event
        WHERE aggregate_type='access_key' AND aggregate_id=${key} AND action='created'`;
    assert(creation.published_at, 'successful key creation left an unsettled refresh');
    assert.equal(creation.attempts, 1);
    assert.equal(creation.claim_id, null);
    const version = await redis.get(active);
    assert(version?.startsWith(`${creation.id}:`), 'key projection lost its event identity');
    const prefix = 'iot:open-access:session:version:';
    let cursor = '0';
    const snapshots = new Set<string>();
    do {
        const [next, keys] = (await redis.send('SCAN', [
            cursor,
            'MATCH',
            `${prefix}${creation.id}:*`,
            'COUNT',
            '200',
        ])) as [string, string[]];
        for (const id of keys) snapshots.add(id);
        cursor = String(next);
    } while (cursor !== '0');
    assert.deepEqual(
        [...snapshots],
        [prefix + version],
        'one key mutation built duplicate snapshots'
    );

    // Reopen only the settlement, as when the Redis activation reply is lost.
    // A compensating delivery must not even need a second database snapshot.
    const sessionId = crypto.randomUUID();
    const { tokenVersion } = await ensureAuthSession(db, admin, { sessionId });
    try {
        await db.begin(async (tx) => {
            await tx`LOCK TABLE open_access_key_device IN ACCESS EXCLUSIVE MODE`;
            await db`UPDATE outbox_event SET published_at=NULL,available_at=now() WHERE id=${creation.id}`;
            const logout = await fetch(`${apiBase}/v1/auth/logout`, {
                method: 'POST',
                headers: {
                    Authorization: `Bearer ${signAccessToken(admin, { sessionId, tokenVersion })}`,
                },
                signal: AbortSignal.timeout(5000),
            });
            assert.equal(logout.status, 200);
            await logout.arrayBuffer();
            await until(
                async () => {
                    const [event] = await tx`SELECT published_at,claim_id,attempts FROM outbox_event
                    WHERE id=${creation.id}`;
                    return event.published_at && event.claim_id === null && event.attempts === 2;
                },
                'compensation tried to rebuild the already active access snapshot',
                5000
            );
            assert.equal(await redis.get(active), version);
        });
    } finally {
        await db`DELETE FROM outbox_event WHERE event_type='auth.revoked' AND aggregate_id=${sessionId}`;
        await db`DELETE FROM sys_auth_session WHERE id=${sessionId}`;
    }
    assert(
        (await request('GET', '/v1/open-access/keys')).some((row: { id: string }) => row.id === key)
    );
    const keys = () => request('GET', '/v1/open-access/keys');
    await request('PUT', `/v1/open-access/keys/${key}`, { name: `${tag}_updated` });
    let stored = (await keys()).find((row: { id: string }) => row.id === key);
    assert.equal(stored.remark, 'retained');
    assert.equal(stored.expiresAt, '2099-01-01T00:00:00Z');
    assert.equal(
        (await db`SELECT created_by FROM open_access_key WHERE id=${key}`)[0].created_by,
        admin
    );
    await request('PUT', `/v1/open-access/keys/${key}`, { remark: null, expiresAt: null });
    stored = (await keys()).find((row: { id: string }) => row.id === key);
    assert.equal(stored.remark, null);
    assert.equal(stored.expiresAt, null);
    for (const configuration of [
        { name: 42 },
        { scopes: [] },
        { deviceIds: [] },
        { status: 'invalid' },
    ])
        await request('PUT', `/v1/open-access/keys/${key}`, configuration, 19002);
    assert.equal((await keys()).find((row: { id: string }) => row.id === key).lastUsedAt, null);
    const readLogs = () => request('GET', `/v1/open-access/logs?accessKeyId=${key}&pageSize=10`);
    assert.equal((await readLogs()).total, 0);
    const readers = await Promise.all(
        Array.from({ length: 12 }, () => publicList(created.accessKey))
    );
    for (const reader of readers) assert.equal(reader.data.list[0].id, device);
    const [logged] =
        await db`SELECT count(*)::int AS n, count(DISTINCT id)::int AS ids FROM open_access_log
        WHERE access_key_id=${key} AND direction='pull' AND action='device-list' AND status='success'
        AND http_method='GET' AND http_status=200 AND response_payload#>>'{list,0,id}'=${device}`;
    assert.equal(logged.n, readers.length, 'concurrent reads lost or duplicated audit entries');
    assert.equal(logged.ids, readers.length);
    assert((await keys()).find((row: { id: string }) => row.id === key).lastUsedAt);
    assert.equal((await readLogs()).total, readers.length);

    // This short-lived constraint affects only the disposable key. A failed
    // audit must not turn an accepted request into an API failure.
    assert.match(key, /^[0-9a-f-]{36}$/);
    const constraint = `reject_audit_${key.replaceAll('-', '')}`;
    await db.unsafe(`ALTER TABLE open_access_log ADD CONSTRAINT ${constraint}
        CHECK (direction <> 'pull' OR access_key_id <> '${key}'::uuid) NOT VALID`);
    try {
        assert.equal((await publicList(created.accessKey)).data.list[0].id, device);
        assert.equal((await readLogs()).total, readers.length);
    } finally {
        await db.unsafe(`ALTER TABLE open_access_log DROP CONSTRAINT ${constraint}`);
    }
    await publicList(created.accessKey);
    assert.equal(
        (await readLogs()).total,
        readers.length + 1,
        'audit did not recover after a failed write'
    );
    const rotated = await request('POST', `/v1/open-access/keys/${key}/rotate`);
    assert.notEqual(rotated.accessKey, created.accessKey);
    await publicList(created.accessKey, 401);
    assert.equal((await publicList(rotated.accessKey)).data.list[0].id, device);
    assert.equal((await publicStream(rotated.accessKey)).data.list[0].id, device);
    assert.equal((await publicList(rotated.accessKey, 200, '*/*')).data.list[0].id, device);
    assert.equal(
        (await publicList(rotated.accessKey, 200, 'text/event-stream, application/json')).data
            .list[0].id,
        device
    );
    assert.equal(
        (await publicStream(rotated.accessKey, 'application/json;q=0.2, text/event-stream;q=0.9'))
            .data.list[0].id,
        device
    );
    assert.equal(
        (await publicList(rotated.accessKey, 406, 'text/event-stream;q=0, application/json;q=0'))
            .code,
        10005
    );
    await publicSseError(
        `/open-api/device/history?deviceId=${device}`,
        rotated.accessKey,
        403,
        19011
    );
    await publicSseError(
        `/open-api/device/realtime?deviceId=${crypto.randomUUID()}`,
        rotated.accessKey,
        403,
        19011
    );
    const revoking = await publicFrames('/open-api/device/list', rotated.accessKey);
    try {
        await ensureAuthSession(db, admin);
        const first = await revoking.next();
        assert.equal(first.event, 'snapshot');
        assert.equal(JSON.parse(first.data).code, 0);
        await request('PUT', `/v1/open-access/keys/${key}`, { status: 'disabled' });
        let denial = await revoking.next();
        while (denial.event === 'snapshot') denial = await revoking.next();
        assert.equal(
            denial.event,
            'error',
            'an admitted stream must report later revocation as SSE error'
        );
        assert.equal(JSON.parse(denial.data).code, 19011);
    } finally {
        revoking.close();
    }
    await publicSseError('/open-api/device/list', rotated.accessKey, 403, 19011);
    await request('PUT', `/v1/open-access/keys/${key}`, { status: 'enabled' });
    const enabledDeadline = Date.now() + 10000;
    for (;;) {
        const response = await fetch(`${apiBase}/open-api/device/list`, {
            headers: { 'X-Access-Key': rotated.accessKey, Accept: 'application/json' },
        });
        const ready = response.status === 200;
        await response.arrayBuffer();
        if (ready) break;
        assert(Date.now() < enabledDeadline, 'enabled AccessKey projection did not recover');
        await Bun.sleep(25);
    }
    const webhooks = () => request('GET', `/v1/open-access/webhooks?accessKeyId=${key}`);
    assert.deepEqual(await webhooks(), []);
    webhook = (
        await request('POST', '/v1/open-access/webhooks', {
            accessKeyId: key,
            name: tag,
            url: 'https://example.test/events',
            status: 'disabled',
            timeoutSeconds: 9,
            skipTlsVerify: true,
            headers: { 'X-Trace': tag },
            eventTypes: ['device.data.reported'],
            secret: 'test-only-webhook-secret',
        })
    ).id;
    assert.equal((await webhooks())[0].id, webhook);
    const secret = async () =>
        (
            await db`SELECT secret FROM open_delivery_target WHERE kind='webhook' AND id=${webhook}`
        )[0].secret;
    const ciphertext = await secret();
    assert(typeof ciphertext === 'string' && ciphertext.startsWith('v1:'));
    assert(!ciphertext.includes('test-only-webhook-secret'));
    await request('PUT', `/v1/open-access/webhooks/${webhook}`, { name: `${tag}_updated` });
    assert.equal(await secret(), ciphertext);
    stored = (await webhooks())[0];
    assert.equal(stored.timeoutSeconds, 9);
    assert.equal(stored.skipTlsVerify, true);
    assert.equal(stored.hasSecret, true);
    assert.deepEqual(stored.headers, { 'X-Trace': tag });
    await request('PUT', `/v1/open-access/webhooks/${webhook}`, {
        secret: null,
        skipTlsVerify: false,
    });
    assert.equal((await webhooks())[0].hasSecret, false);
    assert.equal(await secret(), null);
    assert.equal((await webhooks())[0].skipTlsVerify, false);
    for (const configuration of [
        { name: 42 },
        { timeoutSeconds: '5' },
        { timeoutSeconds: 31 },
        { skipTlsVerify: 'false' },
        { eventTypes: [] },
        { eventTypes: ['unsupported'] },
        { url: 'ftp://example.test/events' },
        { url: 'mqtt://example.test' },
        { url: 'https://example.test:65536/events' },
        { headers: [] },
        { accessKeyId: 'invalid' },
    ])
        await request('PUT', `/v1/open-access/webhooks/${webhook}`, configuration, 19002);

    const reserved = [
        'host',
        'content-length',
        'connection',
        'x-iot-event',
        'x-iot-timestamp',
        'x-iot-delivery',
        'x-iot-signature',
        'content-type',
        'user-agent',
        'transfer-encoding',
        'trailer',
        'te',
        'upgrade',
        'expect',
        'proxy-connection',
    ];
    const headerCases = [
        '{}',
        '{"X-Test":"ok"}',
        '{"X-Test":42}',
        '{"X-Test":null}',
        '{"X-Test":false}',
        '{"X-Test":[]}',
        '{"X-Test":{}}',
        '{"":"ok"}',
        '{"X Test":"ok"}',
        '{"X:Test":"ok"}',
        String.raw`{"X-Test":"ok\r\nInjected"}`,
        String.raw`{"X-Test":"ok\u000aInjected"}`,
        String.raw`{"\u0048ost":"example.test"}`,
        String.raw`{"X-Test":42,"X-\u0054est":"ok"}`,
        '{"X-Test":"ok","X-Test":42}',
        '{"X-Test":42,"X-Test":"ok"}',
        '{"X-Test":"ok","x-test":"also ok"}',
        String.raw`{"X-Test":"ok","X-\u0054est":"again"}`,
        String.raw`{"X-Test":"a\tb"}`,
        ...reserved.map((name) => JSON.stringify({ [name.toUpperCase()]: 'blocked' })),
    ];
    for (const headers of headerCases) {
        const pattern = "^[!#$%&'*+.^_`|~0-9A-Za-z-]+$";
        const control = '[[:cntrl:]]';
        // json_each 保留重复成员；HTTP 字段名按解码后的 ASCII 小写值比较。
        const oracle = await db`WITH fields AS (SELECT * FROM json_each(${headers}::text::json))
                SELECT NOT EXISTS (SELECT 1 FROM fields WHERE key !~ ${pattern} OR json_typeof(value) <> 'string' OR (value #>> '{}') ~ ${control} OR lower(key) IN (SELECT jsonb_array_elements_text(${JSON.stringify(reserved)}::text::jsonb)))
                AND NOT EXISTS (SELECT 1 FROM fields GROUP BY lower(key) HAVING count(*) > 1) AS valid`;
        const before = (
            await db`SELECT headers FROM open_delivery_target WHERE kind='webhook' AND id=${webhook}`
        )[0].headers;
        await request(
            'PUT',
            `/v1/open-access/webhooks/${webhook}`,
            `{"headers":${headers}}`,
            oracle[0].valid ? 0 : 19002,
            admin,
            true
        );
        assert.deepEqual(
            (
                await db`SELECT headers FROM open_delivery_target WHERE kind='webhook' AND id=${webhook}`
            )[0].headers,
            oracle[0].valid ? JSON.parse(headers) : before
        );
    }
    const logs = await request('GET', `/v1/open-access/logs?accessKeyId=${key}&page=1&pageSize=10`);
    assert(Array.isArray(logs.list));
    assert.equal(logs.pageSize, 10);
    await request(
        'GET',
        '/v1/open-access/logs?page=9223372036854775000&pageSize=100',
        undefined,
        19002
    );
    await request('GET', '/v1/open-access/logs?deviceId=invalid', undefined, 10001);
    await request('POST', '/v1/roles', {
        name: tag,
        code: tag,
        permissions: ['iot:open-access:query', 'iot:open-access:add'],
    });
    const [role] = await db`SELECT id FROM sys_role WHERE code=${tag}`;
    await request('POST', '/v1/users', {
        username: tag,
        password: 'disposable-test-password',
        role_ids: [role.id],
    });
    const [{ id: user }] = await db`SELECT id FROM sys_user WHERE username=${tag}`;
    await ensureAuthSession(db, user);
    await request('DELETE', `/v1/open-access/keys/${key}`, undefined, 11007, user);
    await request(
        'POST',
        '/v1/open-access/keys',
        { name: `${tag}_forbidden`, scopes: ['device:realtime'], deviceIds: [device] },
        19011,
        user
    );
    assert.equal(
        (
            await db`SELECT count(*)::int AS n FROM open_access_key WHERE name=${`${tag}_forbidden`}`
        )[0].n,
        0
    );
    await request('DELETE', `/v1/open-access/webhooks/${webhook}`);
    assert.deepEqual(await webhooks(), []);
    await request('PUT', `/v1/devices/${device}`, { status: 'enabled' });
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${peer},${peer},${link},${model},'{"device_code":"D002","slave_id":2,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    const source = await openTelemetrySource(db);
    try {
        await source.attach(device, peer);
        await request('PUT', `/v1/open-access/keys/${key}`, {
            scopes: ['device:realtime', 'device:history'],
        });
        const range = `startTime=${new Date(Date.now() - 60000).toISOString()}&endTime=${new Date(Date.now() + 60000).toISOString()}`;
        const path = `/open-api/device/history?deviceId=${device}&${range}`;
        await until(async () => {
            const response = await fetch(apiBase + path, {
                headers: { 'X-Access-Key': rotated.accessKey, Accept: 'application/json' },
            });
            await response.arrayBuffer();
            return response.ok;
        }, 'history grant was not projected');
        const history = await publicFrames(path, rotated.accessKey);
        try {
            const first = await history.next();
            assert.equal(first.event, 'snapshot');
            assert.equal(JSON.parse(first.data).data.total, 0);
            await source.report([{ device, values: { [point]: 38 }, historyOnly: true }]);
            for (;;) {
                const next = await history.next();
                assert.notEqual(next.event, 'error', next.data);
                if (next.event !== 'snapshot') continue;
                const { data } = JSON.parse(next.data);
                if (!data.total) continue;
                assert.equal(data.total, 1);
                assert.equal(data.list[0].points[0].value, 38);
                break;
            }
        } finally {
            history.close();
        }
        // Use real commits on both devices. Only the granted device advances
        // the stream; its revision must carry the newly committed value.
        const realtime = `/open-api/device/realtime?deviceId=${device}`;
        await until(
            async () => {
                const response = await fetch(apiBase + realtime, {
                    headers: { 'X-Access-Key': rotated.accessKey, Accept: 'application/json' },
                });
                await response.arrayBuffer();
                return response.ok;
            },
            'device realtime projection was not published',
            15000
        );
        const frames = await publicFrames(realtime, rotated.accessKey);
        try {
            const initial = await frames.next();
            assert.equal(initial.event, 'snapshot');
            assert.equal(initial.id, '1');
            // Neither a profile edit nor a management authorization refresh
            // belongs to this key's revision sequence.
            await request('PUT', `/v1/users/${user}`, { nickname: `${tag}_edited` });
            await request('PUT', `/v1/roles/${role.id}`, {
                permissions: ['iot:open-access:query'],
            });
            await source.report([{ device: peer, values: { [point]: 77 } }]);
            // Keep the subject's update out of the peer's SSE coalescing window.
            await Bun.sleep(400);
            await source.report([{ device, values: { [point]: 39 } }]);
            let frame = await frames.next();
            while (frame.event === 'heartbeat') frame = await frames.next();
            assert.equal(frame.event, 'snapshot');
            assert.equal(frame.id, '2', 'unrelated device changes must not resend the snapshot');
            const payload = JSON.parse(frame.data);
            assert.equal(payload.code, 0);
            assert.equal(payload.data.points[0].value, 39);
        } finally {
            frames.close();
        }
    } finally {
        await source.close();
    }
    console.log('PASS a history-only commit wakes a history SSE without a realtime subscriber');
    // Expiration must close an already-open SSE without a heartbeat query.
    // The access event may refresh its cached session once, but the deadline
    // itself is enforced locally without another business notification.
    await request('PUT', `/v1/open-access/keys/${key}`, {
        expiresAt: new Date(Date.now() + 10000).toISOString(),
    });
    const expiring = await publicFrames(
        `/open-api/device/realtime?deviceId=${device}`,
        rotated.accessKey
    );
    try {
        await ensureAuthSession(db, admin);
        assert.equal((await expiring.next()).event, 'snapshot');
        let expired = await expiring.next();
        while (expired.event === 'snapshot') expired = await expiring.next();
        assert.equal(expired.event, 'error');
        assert.equal(JSON.parse(expired.data).code, 19010);
    } finally {
        expiring.close();
    }
    await request('DELETE', `/v1/open-access/keys/${key}`);
    await publicList(rotated.accessKey, 401);
    for (const path of [
        '/v1/open-access/keys',
        '/v1/open-access/webhooks',
        '/v1/open-access/logs',
        '/v1/open-access/devices/options',
    ])
        assert.equal((await fetch(apiBase + path)).status, 401, path);
    console.log(
        'PASS access HTTP/SSE: key/webhook CRUD, rotation, typed partial updates, null clearing, header SQL oracle, persisted usage/log queries, permissions, public HTTP/SSE compatibility'
    );
} finally {
    // Soft-delete like the API: late access audits and delivery results still
    // reference these rows, and a missing row would fail their persistence.
    if (webhook)
        await db`UPDATE open_delivery_target SET deleted_at=NOW() WHERE kind='webhook' AND id=${webhook}`;
    if (key) {
        await db`DELETE FROM open_access_log WHERE access_key_id=${key}`;
        await db`DELETE FROM open_access_key_device WHERE access_key_id=${key}`;
        await db`UPDATE open_access_key SET deleted_at=NOW() WHERE id=${key}`;
    }
    if (device) await db`UPDATE device SET deleted_at=NOW() WHERE id IN (${device},${peer})`;
    if (link) await db`UPDATE link SET status='disabled',deleted_at=NOW() WHERE id=${link}`;
    if (model) await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
    await db`DELETE FROM sys_user_role WHERE user_id IN (SELECT id FROM sys_user WHERE username=${tag})`;
    await db`DELETE FROM sys_user WHERE username=${tag}`;
    await db`DELETE FROM sys_role WHERE code=${tag}`;
    await db.close();
    redis.close();
}
