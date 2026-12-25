import assert from 'node:assert/strict';
import { openTelemetrySource, type TelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const admin = ADMIN_USER_ID;
const name = `delivery_${crypto.randomUUID()}`;
const device = crypto.randomUUID(),
    peer = crypto.randomUUID(),
    link = crypto.randomUUID(),
    model = crypto.randomUUID();
const readPoint = crypto.randomUUID(),
    writePoint = crypto.randomUUID();
const port = Number(Bun.env.OPEN_MQTT_BROKER_PORT ?? 18884);
const brokerUrl = Bun.env.OPEN_MQTT_BROKER_URL ?? `mqtt://127.0.0.1:${port}`;
type DeliveryBody = {
    deliveryId: string;
    time: string;
    data: {
        points?: { id: string; name: string; unit: string; value: unknown; access: string }[];
        command?: { status: string };
    };
};
const messages: { topic: string; body: DeliveryBody }[] = [];
let key = '',
    destination = '',
    webhook = '';
const webhookBodies: DeliveryBody[] = [];
let failingWebhook = '';
const receiver = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request) {
        const body = await request.json();
        webhookBodies.push(body);
        return body.deliveryId === failingWebhook
            ? new Response('unavailable', { status: 503 })
            : new Response('ok');
    },
});
let source: TelemetrySource | undefined;
let subscriber: Bun.Socket | undefined;
let buffer = Buffer.alloc(0);
let subscribed = false;
function packet(header: number, body: Buffer) {
    const bytes: number[] = [];
    for (let n = body.length; ; ) {
        const next = n % 128;
        n = Math.floor(n / 128);
        bytes.push(next | (n ? 128 : 0));
        if (!n) break;
    }
    return Buffer.concat([Buffer.from([header, ...bytes]), body]);
}
function text(value: string) {
    const bytes = Buffer.from(value),
        size = Buffer.alloc(2);
    size.writeUInt16BE(bytes.length);
    return Buffer.concat([size, bytes]);
}
function frame(bytes: Buffer) {
    let length = 0,
        offset = 1,
        multiplier = 1;
    while (offset < bytes.length && offset <= 4) {
        const byte = bytes[offset++];
        length += (byte & 127) * multiplier;
        multiplier *= 128;
        if (!(byte & 128))
            return bytes.length < offset + length
                ? undefined
                : {
                      header: bytes[0],
                      body: bytes.subarray(offset, offset + length),
                      size: offset + length,
                  };
    }
}
function connectCredentials(body: Buffer) {
    let offset = 0;
    const field = () => {
        const size = body.readUInt16BE(offset),
            value = body.subarray(offset + 2, offset + 2 + size).toString();
        offset += 2 + size;
        return value;
    };
    field();
    const flags = body[offset + 1];
    offset += 4;
    field();
    if (flags & 4) {
        field();
        field();
    }
    return {
        username: flags & 0x80 ? field() : undefined,
        password: flags & 0x40 ? field() : undefined,
    };
}
// CI 的匿名 Broker 接受任意凭据；明文 Broker 前置此网关，按配置凭据校验 CONNECT，错误时回 CONNACK=5，正确时透传到真实 Broker。
const gated = brokerUrl.startsWith('mqtt://');
let rejectedConnects = 0;
const gate = Bun.listen<{ pending: Buffer; connecting: boolean; upstream?: Bun.Socket }>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(client) {
            client.data = { pending: Buffer.alloc(0), connecting: false };
        },
        data(client, chunk) {
            const state = client.data;
            if (state.upstream) {
                state.upstream.write(chunk);
                return;
            }
            state.pending = Buffer.concat([state.pending, Buffer.from(chunk)]);
            const connect = state.connecting ? undefined : frame(state.pending);
            if (!connect) return;
            const credentials =
                connect.header === 0x10 ? connectCredentials(connect.body) : undefined;
            if (
                credentials?.username !== 'integration' ||
                credentials.password !== 'mqtt-fixture-password'
            ) {
                rejectedConnects++;
                client.end(packet(0x20, Buffer.from([0, 5])));
                return;
            }
            state.connecting = true;
            Bun.connect({
                hostname: '127.0.0.1',
                port,
                socket: {
                    open(upstream) {
                        upstream.write(state.pending);
                        state.upstream = upstream;
                    },
                    data(_, bytes) {
                        client.write(bytes);
                    },
                    close() {
                        client.end();
                    },
                    error() {
                        client.end();
                    },
                },
            }).catch(() => client.end());
        },
        close(client) {
            client.data.upstream?.end();
        },
    },
});
const token = (id: string) => signAccessToken(id);
async function request(
    method: string,
    path: string,
    data?: unknown,
    status = 200,
    actor: string | null = admin
) {
    const response = await fetch(apiBase + path, {
        method,
        headers: {
            'Content-Type': 'application/json',
            ...(actor ? { Authorization: `Bearer ${token(actor)}` } : {}),
        },
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const body = await response.json();
    assert.equal(response.status, status, `${path}: ${JSON.stringify(body)}`);
    return body.data;
}
function payload(deviceId = device) {
    return JSON.stringify({
        device_code: deviceId === peer ? 'D002' : 'D001',
        data: {
            severity: 'critical',
            alert: { id: crypto.randomUUID() },
            commandId: 'command-1',
            status: 'SUCCEEDED',
            elements: [],
            actualValues: [],
        },
    });
}

async function waitForPublication(eventId: string) {
    await until(async () => {
        const [row] = await db`SELECT published_at FROM outbox_event WHERE id=${eventId}`;
        return !!row?.published_at;
    }, 'delivery event was not acknowledged');
}

// SQL prepares durable queue states; a committed target change starts dispatch.
const setWebhookTrace = (id: string) =>
    request('PUT', `/v1/open-access/webhooks/${webhook}`, { headers: { 'X-Trace': id } });

async function publishAlert(id: string) {
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload)
        VALUES(${id},'device.alert.triggered','alert',${device},'active',1,${payload()}::text::jsonb)`;
    await setWebhookTrace(id);
    await waitForPublication(id);
}

async function pendingRetry(id: string, target: string) {
    return (
        (
            await db`SELECT 1 FROM open_delivery_progress WHERE event_id=${id} AND target_id=${target}
        AND retry_at IS NOT NULL AND expires_at IS NOT NULL AND body IS NOT NULL`
        ).length > 0
    );
}

async function assertRetrySettled(event: string, id: string, target: string) {
    await until(
        async () =>
            (
                await db`SELECT 1 FROM open_delivery_progress p JOIN open_access_log l ON l.target_id=p.target_id
        WHERE p.event_id=${id} AND p.target_id=${target} AND p.retry_at IS NULL AND p.body IS NULL
        AND l.status='success' AND l.request_payload->>'deliveryId'=${id} AND l.event_type=${event}`
            ).length > 0,
        `delivery ${event}:${id}:${target} never settled after recovery`
    );
}

async function publishOrderedPair() {
    const alert = crypto.randomUUID();
    const command = crypto.randomUUID();
    const other = crypto.randomUUID();
    failingWebhook = alert;
    // Two device heads and a same-device successor. The peer already completed HTTP.
    await db.begin(async (tx) => {
        await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload,occurred_at)
            VALUES(${alert},'device.alert.triggered','alert',${device},'active',1,${payload()}::text::jsonb,now()),
                  (${other},'device.alert.triggered','alert',${peer},'active',1,${payload(peer)}::text::jsonb,now()),
                  (${command},'device.command.updated','command',${device},'updated',2,${payload()}::text::jsonb,now()+interval '1 millisecond')`;
        await tx`INSERT INTO open_delivery_progress(event_id,target_id,access_key_id,kind,attempts)
            VALUES(${other},${webhook},${key},'webhook',1)`;
    });
    await setWebhookTrace(alert);
    await until(
        () =>
            webhookBodies.some((body) => body.deliveryId === command) &&
            messages.some((row) => row.body.deliveryId === command),
        'a failed HTTP target blocked the next event on the device'
    );
    const attempts = webhookBodies.filter(
        (body) => body.deliveryId === alert || body.deliveryId === command
    );
    assert.deepEqual([...new Set(attempts.map((body) => body.deliveryId))], [alert, command]);
    assert(await pendingRetry(alert, webhook));
    failingWebhook = '';
    await assertRetrySettled('device.alert.triggered', alert, webhook);
    await waitForPublication(other);
    const peerLogs = await db`SELECT status FROM open_access_log
         WHERE target_id=${destination} AND request_payload->>'deliveryId'=${other}
             AND event_type='device.alert.triggered'`;
    assert.deepEqual(
        peerLogs.map((row) => row.status),
        ['success']
    );
    assert(!(await pendingRetry(other, destination)));
    assert(
        !webhookBodies.some((body) => body.deliveryId === other),
        'peer replayed completed HTTP'
    );
    const copies = webhookBodies.filter((body) => body.deliveryId === alert);
    assert(copies.length >= 2, 'HTTP 503 was not retried');
    for (const copy of copies) assert.deepEqual(copy, copies[0], 'retry changed the payload');
    await until(
        async () =>
            (
                await db`SELECT 1 FROM open_access_log WHERE target_id=${webhook} AND action='webhook'
                    AND request_payload->>'deliveryId'=${alert}
                    HAVING bool_or(status='failed' AND http_status=503)
                       AND bool_or(status='success' AND http_status=200)`
            ).length > 0,
        'HTTP failure and recovery did not both reach the delivery log'
    );
    assert.deepEqual(
        messages.map(({ body }) => body.deliveryId).filter((id) => id === alert || id === command),
        [alert, command],
        'ordered MQTT events were reordered or replayed during HTTP recovery'
    );
    return { alert, command };
}

// Recreate a published event with an outstanding target, without an in-memory timer.
async function recoverAbandonedRetry() {
    const event = 'device.alert.triggered';
    const deliveryId = crypto.randomUUID();
    const time = new Date().toISOString();
    const body = { event, time, deliveryId, data: { device: { id: device } } };
    await db.begin(async (tx) => {
        await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload,published_at)
            VALUES(${deliveryId},${event},'alert',${device},'active',1,${payload()}::text::jsonb,now())`;
        await tx`INSERT INTO open_delivery_progress(event_id,target_id,access_key_id,kind,attempts,retry_at,expires_at,body)
            VALUES(${deliveryId},${webhook},${key},'webhook',1,now()+interval '400 milliseconds',now()+interval '1 minute',${JSON.stringify(body)})`;
    });
    await setWebhookTrace(deliveryId);
    await assertRetrySettled(event, deliveryId, webhook);
    assert.deepEqual(
        webhookBodies.filter((row) => row.deliveryId === deliveryId),
        [body]
    );
}
try {
    subscriber = await Bun.connect({
        hostname: '127.0.0.1',
        port,
        socket: {
            open(socket) {
                socket.write(
                    packet(
                        0x10,
                        Buffer.concat([
                            text('MQTT'),
                            Buffer.from([4, 0xc2, 0, 0]),
                            text(`test-${Date.now()}`),
                            text('integration'),
                            text('mqtt-fixture-password'),
                        ])
                    )
                );
            },
            data(socket, data) {
                buffer = Buffer.concat([buffer, Buffer.from(data)]);
                for (let next = frame(buffer); next; next = frame(buffer)) {
                    const { header, body } = next;
                    buffer = buffer.subarray(next.size);
                    if (header === 0x20) {
                        assert.equal(body[1], 0);
                        socket.write(
                            packet(
                                0x82,
                                Buffer.concat([
                                    Buffer.from([0, 1]),
                                    text(`iot/${device}`),
                                    Buffer.from([1]),
                                ])
                            )
                        );
                    } else if (header === 0x90) subscribed = true;
                    else if (header >> 4 === 3) {
                        const size = body.readUInt16BE(),
                            topic = body.subarray(2, 2 + size).toString();
                        const qos = (header >> 1) & 3;
                        const payloadOffset = 2 + size + (qos ? 2 : 0);
                        messages.push({
                            topic,
                            body: JSON.parse(body.subarray(payloadOffset).toString()),
                        });
                        if (qos === 1)
                            socket.write(packet(0x40, body.subarray(2 + size, 4 + size)));
                    }
                }
            },
        },
    });
    await until(() => subscribed, 'MQTT subscriber did not connect');
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${name},'Modbus','{"registers":[],"storagePolicy":"report"}'::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status) VALUES(${link},${name},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55199,"targets":[]}'::jsonb,${admin},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by) VALUES
        (${device},${name},${link},${model},'{"device_code":"D001","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${admin}),
        (${peer},${`${name}_peer`},${link},${model},'{"device_code":"D002","slave_id":2,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    const modelConfig = {
        storagePolicy: 'report',
        readInterval: 10,
        byteOrder: 'BIG_ENDIAN',
        registers: [
            {
                id: readPoint,
                name: '温度',
                registerType: 'INPUT_REGISTER',
                dataType: 'UINT16',
                address: 0,
                quantity: 1,
                writable: false,
                unit: 'C',
            },
            {
                id: writePoint,
                name: '设定值',
                registerType: 'HOLDING_REGISTER',
                dataType: 'UINT16',
                address: 1,
                quantity: 1,
                writable: true,
                unit: 'C',
            },
        ],
    };
    await ensureAuthSession(db, admin);
    await request('PUT', `/v1/protocols/${model}`, { config: modelConfig });
    const telemetry = await openTelemetrySource(db);
    source = telemetry;
    await telemetry.attach(device, peer);
    const report = async (point: string, value: number) =>
        (await telemetry.report([{ device, values: { [point]: value } }]))[0];
    // The first point must come from the device state, not the delivery's partial report.
    await report(readPoint, 25.6);
    const initial = await request('GET', `/v1/devices/${device}`);
    assert.deepEqual(
        initial.elements.map(({ id, value }: { id: string; value: string }) => [id, value]),
        [
            [readPoint, '25.6'],
            [writePoint, '-'],
        ]
    );
    await request('GET', '/v1/open-access/mqtt-configs', undefined, 401, null);
    await request('POST', '/v1/roles', {
        name,
        code: name,
        permissions: ['iot:open-access:query'],
    });
    const [role] = await db`SELECT id FROM sys_role WHERE code=${name}`;
    await request('POST', '/v1/users', {
        username: name,
        password: 'disposable-test-password',
        role_ids: [role.id],
    });
    const [{ id: user }] = await db`SELECT id FROM sys_user WHERE username=${name}`;
    await ensureAuthSession(db, user);
    await request('POST', '/v1/open-access/mqtt-configs', {}, 403, user);
    key = (
        await request('POST', '/v1/open-access/keys', {
            name,
            scopes: ['device:realtime', 'device:command', 'alert:read'],
            deviceIds: [device],
        })
    ).id;
    const config = {
        accessKeyId: key,
        name,
        brokerUrl: gated ? `mqtt://127.0.0.1:${gate.port}` : brokerUrl,
        status: 'enabled',
        timeoutSeconds: 2,
        username: 'integration',
        password: 'mqtt-fixture-password',
        eventTypes: ['device.data.reported', 'device.alert.triggered', 'device.command.updated'],
    };
    await request(
        'POST',
        '/v1/open-access/mqtt-configs',
        { ...config, brokerUrl: 'http://example.com' },
        400
    );
    // Adding subscriptions must not reload unrelated synchronization routes.
    await db.begin(async (tx) => {
        await tx`LOCK TABLE data_sync_rule IN ACCESS EXCLUSIVE MODE`;
        await request('POST', '/v1/open-access/mqtt-configs', config);
        webhook = (
            await request('POST', '/v1/open-access/webhooks', {
                accessKeyId: key,
                name,
                url: `http://127.0.0.1:${receiver.port}/events`,
                eventTypes: config.eventTypes,
            })
        ).id;
        await report(writePoint, 30);
    });
    // Compare authorization views only after delivery has finished updating the target.
    await until(async () => {
        const [row] =
            await db`SELECT last_success_at FROM open_delivery_target WHERE id=${webhook}`;
        return !!row?.last_success_at;
    }, 'the first subscribed report did not reach the webhook');
    const listed = await request('GET', '/v1/open-access/mqtt-configs');
    const item = listed.find((row: { name: string }) => row.name === name);
    assert(item?.hasPassword);
    assert(!Object.hasOwn(item, 'topic'), 'MQTT configuration must not expose a custom Topic');
    assert(!JSON.stringify(item).includes('mqtt-fixture-password'));
    destination = item.id;
    assert.notEqual(destination, webhook);
    assert.equal(item.brokerUrl, config.brokerUrl);
    assert.deepEqual(
        listed.filter((row: { accessKeyId: string }) => row.accessKeyId === key),
        [item]
    );
    const hooksUrl = `/v1/open-access/webhooks?accessKeyId=${key}`;
    const mqttUrl = `/v1/open-access/mqtt-configs?accessKeyId=${key}`;
    const hooks = await request('GET', hooksUrl);
    assert.deepEqual(
        hooks.map((row: { id: string }) => row.id),
        [webhook]
    );
    assert(!Object.hasOwn(hooks[0], 'username'));
    assert(!Object.hasOwn(item, 'secret'));
    assert.equal(
        (await request('GET', '/v1/open-access/keys')).find((row: { id: string }) => row.id === key)
            .webhookCount,
        1
    );
    await request('POST', '/v1/open-access/mqtt-configs', config, 409);
    await request(
        'POST',
        '/v1/open-access/webhooks',
        { accessKeyId: key, name, url: hooks[0].url },
        409
    );
    await request('PUT', `/v1/open-access/webhooks/${destination}`, { name }, 404);
    await request('PUT', `/v1/open-access/mqtt-configs/${webhook}`, config, 404);
    await request('DELETE', `/v1/open-access/webhooks/${destination}`, undefined, 404);
    await request('DELETE', `/v1/open-access/mqtt-configs/${webhook}`, undefined, 404);
    // Even an open_webhook grant naming an MQTT UUID cannot authorize MQTT reads.
    for (const target of [webhook, destination]) {
        await request('PUT', '/v1/auth/grants', {
            subject_type: 'user',
            subject_id: user,
            resource_type: 'open_webhook',
            resource_id: target,
            actions: ['read'],
        });
    }
    assert.deepEqual(await request('GET', hooksUrl, undefined, 200, user), hooks);
    assert.deepEqual(await request('GET', mqttUrl, undefined, 200, user), []);
    await assert.rejects(
        async () => {
            await db`UPDATE open_delivery_target SET username='forbidden' WHERE id=${webhook}`;
        },
        { errno: '23514' },
        'a webhook must not accept MQTT credentials'
    );
    await assert.rejects(
        async () => {
            await db`UPDATE open_delivery_target SET skip_tls_verify=true WHERE id=${destination}`;
        },
        { errno: '23514' },
        'MQTT must not inherit a webhook TLS bypass'
    );
    // 目标提交后的第一条上报即须投递，内容取完整实时视图。
    const published = (value: number) =>
        messages.find((row) =>
            row.body.data.points?.some((point) => point.id === writePoint && point.value === value)
        );
    // While MQTT is unavailable the successful webhook carries the real report ID.
    async function reportForRetry(value: number) {
        await report(writePoint, value);
        let id = '';
        await until(() => {
            const report = webhookBodies.find((body) =>
                body.data.points?.some((point) => point.id === writePoint && point.value === value)
            );
            if (!report) return false;
            id = report.deliveryId;
            return true;
        }, 'missing webhook for the failed MQTT report');
        return id;
    }
    await until(() => !!published(30), 'the first subscribed report was lost', 25000, 250);
    const delivered = published(30);
    assert(delivered?.body.data.points, 'telemetry event did not include points');
    const event = delivered.body.deliveryId;
    assert.equal(delivered.topic, `iot/${device}`);
    assert.deepEqual(
        delivered.body.data.points.map(({ id, name, unit, value, access }) => [
            id,
            name,
            unit,
            value,
            access,
        ]),
        [
            [readPoint, '温度', 'C', 25.6, 'ro'],
            [writePoint, '设定值', 'C', 30, 'rw'],
        ]
    );
    await until(
        () => webhookBodies.some((body) => body.deliveryId === event),
        'Webhook copy was not delivered'
    );
    assert.deepEqual(
        delivered.body,
        webhookBodies.find((body) => body.deliveryId === event),
        'MQTT and Webhook JSON differ'
    );
    assert.match(delivered.body.time, /Z$/);
    await until(
        async () =>
            (
                await db`SELECT 1 FROM open_access_log WHERE target_id=${destination} AND action='mqtt' AND status='success'`
            ).length > 0,
        'MQTT success was not persisted'
    );
    // Wait until management authorization has finished, then block any attempted
    // subscription reload. A rename or transport edit cannot stall acquisition.
    for (const [id, path, body, value] of [
        [webhook, `webhooks/${webhook}`, { name: `${name}_renamed` }, 26],
        [webhook, `webhooks/${webhook}`, { timeoutSeconds: 8, name }, 27],
        [
            destination,
            `mqtt-configs/${destination}`,
            { ...config, password: undefined, name: `${name}_renamed` },
            28,
        ],
        [
            destination,
            `mqtt-configs/${destination}`,
            { ...config, password: undefined, timeoutSeconds: 3 },
            24,
        ],
    ] as const) {
        const gate = await db.reserve();
        try {
            await gate`BEGIN`;
            await gate`SELECT id FROM open_delivery_target WHERE id=${id} FOR UPDATE`;
            const change = request('PUT', `/v1/open-access/${path}`, body);
            await until(
                async () =>
                    (
                        await gate`SELECT 1 FROM pg_locks WHERE NOT granted
                AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
                    ).length > 0,
                'target edit did not reach the row lock',
                4000
            );
            await db.begin(async (tx) => {
                await tx`LOCK TABLE open_access_key_device IN ACCESS EXCLUSIVE MODE`;
                await gate`COMMIT`;
                await change;
                await report(writePoint, value);
                const readers = await tx`SELECT 1 FROM pg_stat_activity
                    WHERE datname=current_database() AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
                    AND query LIKE '%data_until%' AND query LIKE '%image_until%'`;
                assert.equal(
                    readers.length,
                    0,
                    'transport edit invalidated the subscription snapshot'
                );
            });
            await until(() => !!published(value), 'report stalled on a non-eligibility edit');
            const message = published(value);
            assert(message);
            await waitForPublication(message.body.deliveryId);
        } finally {
            await gate`ROLLBACK`;
            gate.release();
        }
    }

    // Hold the new binding's subscription read. The already subscribed device
    // must continue to commit while the newly bound peer waits for its first ACK.
    let firstReport: Promise<void> | undefined;
    let confirmed = false;
    await db.begin(async (tx) => {
        await tx`LOCK TABLE open_delivery_target IN ACCESS EXCLUSIVE MODE`;
        await request('PUT', `/v1/open-access/keys/${key}`, { deviceIds: [device, peer] });
        const [holder] = await tx`SELECT pg_backend_pid() AS pid`;
        // Interrupt only the subscription reader. The sender may also be
        // waiting for this relation but its CTE is independent of the snapshot.
        const blockedReader = () => db`SELECT a.pid, a.query_start::text AS started
            FROM pg_stat_activity a JOIN pg_locks l ON a.pid=l.pid
            WHERE a.datname=current_database() AND a.usename=current_user
              AND l.relation='open_delivery_target'::regclass AND NOT l.granted
              AND ${holder.pid}::int=ANY(pg_blocking_pids(a.pid))
              AND upper(ltrim(a.query)) LIKE 'SELECT%'
              AND a.query LIKE '%data_until%' AND a.query LIKE '%image_until%'`;
        await until(
            async () => (await blockedReader()).length === 1,
            'the changed subscription did not reach its read barrier'
        );
        const [reader] = await blockedReader();
        const [cancel] = await db`SELECT pg_cancel_backend(pid) AS cancelled
            FROM pg_stat_activity WHERE pid=${reader.pid} AND datname=current_database()
              AND query_start=${reader.started}::timestamptz
              AND ${holder.pid}::int=ANY(pg_blocking_pids(pid))`;
        assert.equal(cancel?.cancelled, true, 'the subscription reader did not fail');
        await report(writePoint, 29);
        firstReport = telemetry.report([{ device: peer, values: { [readPoint]: 27 } }]).then(() => {
            confirmed = true;
        });
        await until(async () => {
            const [retry] = await blockedReader();
            return retry && retry.started !== reader.started;
        }, 'failed subscription read was not retried');
        assert.equal(confirmed, false, 'a failed subscription refresh allowed a premature ACK');
    });
    await firstReport;
    let peerEvent = '';
    let unaffectedEvent = '';
    await until(() => {
        const peerReport = webhookBodies.find((body) =>
            body.data.points?.some((point) => point.id === readPoint && point.value === 27)
        );
        if (!peerReport) return false;
        peerEvent = peerReport.deliveryId;
        return true;
    }, 'the first report after binding a new device did not reach its target');
    await until(() => {
        const unaffected = published(29);
        if (!unaffected) return false;
        unaffectedEvent = unaffected.body.deliveryId;
        return true;
    }, 'the unaffected device lost its report');
    await Promise.all([waitForPublication(peerEvent), waitForPublication(unaffectedEvent)]);
    // A device-supplied acquisition ID may coincide with an existing Outbox ID.
    const blockedId = event;
    let pending: Promise<string[]> | undefined;
    await db.begin(async (tx) => {
        await tx`LOCK TABLE outbox_event IN SHARE MODE`;
        pending = telemetry.report([{ device, id: blockedId, values: { [writePoint]: 31 } }]);
        await until(async () => {
            const rows = await tx`SELECT 1 FROM pg_locks WHERE relation='outbox_event'::regclass
                AND NOT granted AND mode='RowExclusiveLock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`;
            return rows.length > 0;
        }, 'the telemetry transaction did not reach the blocked outbox');
        assert.equal(
            (await tx`SELECT 1 FROM telemetry_frame WHERE device_id=${device} AND id=${blockedId}`)
                .length,
            0,
            'history became visible before the report event could be committed'
        );
    });
    await pending;
    await until(
        () =>
            !!published(31) &&
            webhookBodies.some((body) => body.deliveryId === published(31)?.body.deliveryId),
        'the blocked telemetry event was not delivered after commit'
    );
    assert.notEqual(published(31)?.body.deliveryId, event);
    const { alert, command } = await publishOrderedPair();
    for (const eventId of [alert, command]) {
        assert.equal(
            messages.find((row) => row.body.deliveryId === eventId)?.topic,
            delivered.topic,
            'event type must not add a topic level'
        );
    }
    assert.equal(
        messages.find((row) => row.body.deliveryId === command)?.body.data.command?.status,
        'SUCCEEDED'
    );
    await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, {
        ...config,
        password: 'wrong-password',
    });
    const retry = await reportForRetry(32);
    await waitForPublication(retry);
    assert(await pendingRetry(retry, destination));
    await until(
        async () =>
            (
                await db`SELECT 1 FROM open_access_log WHERE target_id=${destination} AND action='mqtt'
                    AND request_payload->>'deliveryId'=${retry} AND status='failed'
                    AND response_payload->>'acknowledged'='false' AND message LIKE '%CONNACK=%'`
            ).length > 0,
        'authentication failure was not recorded'
    );
    assert(!messages.some((row) => row.body.deliveryId === retry));
    if (gated)
        assert(rejectedConnects > 0, 'wrong credentials did not reach the authenticating gate');
    await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, config);
    await until(
        () => messages.some((row) => row.body.deliveryId === retry),
        'pending delivery did not recover after credentials were fixed'
    );
    await assertRetrySettled('device.data.reported', retry, destination);
    const recovered = messages.filter((row) => row.body.deliveryId === retry);
    assert.equal(recovered.length, 1, 'MQTT target was published twice after recovery');
    assert.deepEqual(
        webhookBodies.filter((body) => body.deliveryId === retry),
        [recovered[0].body],
        'MQTT retry changed the original body or replayed a completed HTTP target'
    );
    if (Bun.env.OPEN_MQTT_VERIFY_HOSTNAME === '1') {
        const failures = (
            await db`SELECT count(*)::int AS n FROM open_access_log WHERE target_id=${destination} AND action='mqtt' AND status='failed'`
        )[0].n;
        const wrongHost = new URL(config.brokerUrl);
        wrongHost.hostname = '127.0.0.1';
        await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, {
            ...config,
            brokerUrl: wrongHost.href,
        });
        const rejected = await reportForRetry(33);
        await until(
            async () =>
                (
                    await db`SELECT count(*)::int AS n FROM open_access_log WHERE target_id=${destination} AND action='mqtt' AND status='failed'`
                )[0].n > failures,
            'TLS hostname mismatch was not rejected'
        );
        assert(!messages.some((row) => row.body.deliveryId === rejected));
        await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, config);
        await until(
            () => messages.some((row) => row.body.deliveryId === rejected),
            'TLS delivery did not recover with the correct hostname'
        );
    }
    const logs = await request('GET', `/v1/open-access/logs?mqttId=${destination}`);
    assert(logs.list.length > 0);
    for (const row of logs.list) {
        assert.equal(row.action, 'mqtt');
        assert.equal(row.mqttId, destination);
        assert.equal(row.mqttName, name);
        assert.equal(row.httpMethod, 'PUBLISH');
        assert.equal(row.httpStatus, null);
        assert.equal(row.webhookId, null);
        assert.equal(row.webhookName, null);
    }
    assert(!JSON.stringify(logs).includes('mqtt-fixture-password'));
    const sharedLogs = await request(
        'GET',
        `/v1/open-access/logs?accessKeyId=${key}`,
        undefined,
        200,
        user
    );
    assert(sharedLogs.list.length > 0);
    for (const row of sharedLogs.list) {
        assert.equal(row.action, 'webhook');
        assert.equal(row.webhookId, webhook);
        assert.equal(row.webhookName, name);
        assert.equal(row.httpMethod, 'POST');
        assert.equal(row.mqttId, null);
        assert.equal(row.mqttName, null);
    }
    for (const filter of [`mqttId=${webhook}`, `webhookId=${destination}`]) {
        const wrongKind = await request('GET', `/v1/open-access/logs?${filter}`);
        assert.deepEqual(wrongKind.list, []);
        assert.equal(wrongKind.total, 0);
    }
    await until(async () => {
        const [mqtt] = await request('GET', mqttUrl);
        return mqtt.lastSuccessAt && mqtt.lastFailureAt && !mqtt.lastError;
    }, 'MQTT recovery did not clear the failure while retaining both timestamps');
    const [hook] = await request('GET', hooksUrl);
    assert(hook.lastSuccessAt && hook.lastFailureAt && !hook.lastError);
    assert.equal(hook.lastHttpStatus, 200);
    await assert.rejects(
        async () => {
            await db`UPDATE open_access_log SET action='webhook' WHERE id=${logs.list[0].id}`;
        },
        { errno: '23503' },
        'an MQTT log cannot reference a webhook resource'
    );
    // Recovery after result commit but before the parent ACK must not replay a target.
    const previous = (await request('GET', mqttUrl))[0];
    await db`UPDATE outbox_event SET published_at=NULL WHERE id=${retry}`;
    await setWebhookTrace(retry);
    await waitForPublication(retry);
    assert.equal(messages.filter((row) => row.body.deliveryId === retry).length, 1);
    assert.equal(webhookBodies.filter((body) => body.deliveryId === retry).length, 1);
    assert.deepEqual((await request('GET', mqttUrl))[0], previous);
    const storedPassword = async () =>
        (
            await db`SELECT password FROM open_delivery_target WHERE kind='mqtt' AND id=${destination}`
        )[0].password;
    const storedCiphertext = await storedPassword();
    assert(typeof storedCiphertext === 'string' && storedCiphertext.startsWith('v1:'));
    assert(!storedCiphertext.includes(config.password));
    await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, {
        ...config,
        password: undefined,
    });
    assert.equal(await storedPassword(), storedCiphertext);
    await request(
        'PUT',
        `/v1/open-access/mqtt-configs/${destination}`,
        { ...config, username: null, password: undefined },
        400
    );
    await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, {
        ...config,
        username: null,
        password: null,
    });
    assert.equal(await storedPassword(), null);
    assert.equal((await request('GET', mqttUrl))[0].hasPassword, false);
    await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, config);
    await recoverAbandonedRetry();

    // Deliberately omit a target change: the scheduled retry must recheck
    // committed permissions even without a new dispatch signal.
    for (const revoke of ['binding', 'scope']) {
        const id = crypto.randomUUID();
        failingWebhook = id;
        await publishAlert(id);
        await until(
            () => pendingRetry(id, webhook),
            'failed webhook was acknowledged without durable retry'
        );
        if (revoke === 'binding') {
            await db`DELETE FROM open_access_key_device WHERE access_key_id=${key} AND device_id=${device}`;
        } else {
            await db`UPDATE open_access_key SET scopes='["device:realtime"]'::jsonb WHERE id=${key}`;
        }
        const delivered = webhookBodies.filter((row) => row.deliveryId === id).length;
        assert(delivered >= 1);
        failingWebhook = '';
        await until(
            async () => !(await pendingRetry(id, webhook)),
            `pending webhook retained after ${revoke} revocation`,
            10000
        );
        assert.equal(
            webhookBodies.filter((row) => row.deliveryId === id).length,
            delivered,
            `webhook retried with revoked ${revoke}`
        );
        const [retired] = await db`SELECT retry_at, expires_at, body FROM open_delivery_progress
            WHERE event_id=${id} AND target_id=${webhook}`;
        assert.deepEqual(retired, { retry_at: null, expires_at: null, body: null });
        if (revoke === 'binding') {
            await request('PUT', `/v1/open-access/keys/${key}`, { deviceIds: [device] });
        }
    }
    await request('PUT', `/v1/open-access/keys/${key}`, { scopes: ['device:realtime'] });
    await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, config, 403);
    const denied = crypto.randomUUID();
    await publishAlert(denied);
    assert(!messages.some((row) => row.body.deliveryId === denied));
    assert(!webhookBodies.some((row) => row.deliveryId === denied));
    await request('DELETE', `/v1/open-access/keys/${key}`);
    assert(
        !(await request('GET', '/v1/open-access/mqtt-configs')).some(
            (row: { id: string }) => row.id === destination
        )
    );
    const grants: string[] = [];
    try {
        const grant = async (label: string, event: string) => {
            const { id } = await request('POST', '/v1/open-access/keys', {
                name: `${name}_${label}`,
                scopes: ['device:realtime'],
                deviceIds: [device],
            });
            grants.push(id);
            await request('POST', '/v1/open-access/webhooks', {
                accessKeyId: id,
                name: `${name}_${label}`,
                url: `http://127.0.0.1:${receiver.port}/events`,
                eventTypes: [event],
            });
            return id;
        };
        const count = async () =>
            (
                await db`SELECT count(*)::int AS n FROM outbox_event
            WHERE aggregate_type='telemetry' AND aggregate_id=${device}`
            )[0].n;
        const initialCount = await count();
        await grant('image', 'device.image.reported');
        await report(writePoint, 40);
        assert.equal(await count(), initialCount, 'an image-only target generated a data event');
        const first = await grant('early', 'device.data.reported');
        const second = await grant('late', 'device.data.reported');
        const start = Date.now();
        for (const [id, ms] of [
            [first, 1500],
            [second, 4000],
        ] as const) {
            await request('PUT', `/v1/open-access/keys/${id}`, {
                expiresAt: new Date(start + ms).toISOString(),
            });
        }
        await Bun.sleep(Math.max(0, start + 1700 - Date.now()));
        await report(writePoint, 41);
        assert.equal(await count(), initialCount + 1, 'the earlier expiry masked the later grant');
        await until(
            () =>
                webhookBodies.some((body) =>
                    body.data.points?.some((p) => p.id === writePoint && p.value === 41)
                ),
            'the remaining data target missed its report'
        );
        await Bun.sleep(Math.max(0, start + 4200 - Date.now()));
        await report(writePoint, 42);
        assert.equal(await count(), initialCount + 1, 'an expired data grant generated an event');
    } finally {
        for (const id of grants) await request('DELETE', `/v1/open-access/keys/${id}`);
    }
    console.log(
        'PASS independent image/data grants, latest expiry and transport-only target changes'
    );
    console.log(
        'PASS open MQTT: real Broker, telemetry/alert/command schema, auth rejection, retry, secret retention, scope revocation, CRUD and logs'
    );
} finally {
    await source?.close();
    subscriber?.end();
    receiver.stop(true);
    gate.stop(true);
    await db`DELETE FROM outbox_event WHERE aggregate_id IN (${device},${peer})
        AND aggregate_type IN ('telemetry','command','alert')`;
    if (key) await db`DELETE FROM open_access_log WHERE access_key_id=${key}`;
    // Soft-delete like the API: late access audits and delivery results still
    // reference these rows, and a missing row would fail their persistence.
    if (key) {
        await db`UPDATE open_delivery_target SET deleted_at=NOW() WHERE access_key_id=${key} AND deleted_at IS NULL`;
        await db`DELETE FROM open_access_key_device WHERE access_key_id=${key}`;
        await db`UPDATE open_access_key SET deleted_at=NOW() WHERE id=${key}`;
    }
    await db`UPDATE device SET deleted_at=NOW() WHERE id IN (${device}, ${peer})`;
    await db`UPDATE link SET status='disabled',deleted_at=NOW() WHERE id=${link}`;
    await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user'
        AND subject_id IN (SELECT id FROM sys_user WHERE username=${name})`;
    await db`DELETE FROM sys_user_role WHERE user_id IN (SELECT id FROM sys_user WHERE username=${name})`;
    await db`DELETE FROM sys_user WHERE username=${name}`;
    await db`DELETE FROM sys_role WHERE code=${name}`;
    await db.close();
}
