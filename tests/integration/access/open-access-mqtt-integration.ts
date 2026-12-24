import assert from 'node:assert/strict';
import { openTelemetrySource, type TelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import {
    apiBase,
    databaseUrl,
    publishFixtureEvent,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const user = crypto.randomUUID();
const role = crypto.randomUUID();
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
const webhookBodies: Record<string, unknown>[] = [];
const retrySchedule = 'iot:open-access:retry:schedule';
const retryChannel = sharedChannel(redisUrl, 'open-access:retry:deadline');
const retries = new Set<string>();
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
const stream = 'iot:channel:open-access:event';
function eventFields(event: string, eventId: string, deviceId: string = device) {
    return [
        'event_id',
        eventId,
        'message_id',
        eventId,
        'event_type',
        event,
        'device_id',
        deviceId,
        'device_code',
        deviceId === peer ? 'D002' : 'D001',
        'occurred_at_ms',
        String(Date.now()),
        'data_json',
        JSON.stringify({
            severity: 'critical',
            commandId: 'command-1',
            status: 'SUCCEEDED',
            elements: [],
            actualValues: [],
        }),
    ];
}

async function publish(event: string, eventId = crypto.randomUUID(), waitForAck = false) {
    const streamId = await publishFixtureEvent(redis, stream, eventFields(event, eventId));
    if (waitForAck) {
        assert(typeof streamId === 'string');
        await until(async () => {
            const remaining = await redis.send('XRANGE', [stream, streamId, streamId]);
            return Array.isArray(remaining) && remaining.length === 0;
        }, 'delivery event was not acknowledged and removed');
    }
    return eventId;
}

async function assertRetrySettled(event: string, id: string, target: string) {
    const retry = `${event}:${id}:${target}`;
    const progress = `iot:open-access:delivery-progress:${event}:${id}`;
    await until(
        async () => (await redis.send('HGET', [progress, target])) === '1',
        `delivery ${retry} never settled after recovery`
    );
    assert.equal(await redis.send('ZSCORE', [retrySchedule, retry]), null);
    assert.equal(await redis.send('EXISTS', [`iot:open-access:retry:entry:${retry}`]), 0);
}

async function publishOrderedPair() {
    const alert = crypto.randomUUID();
    const command = crypto.randomUUID();
    const other = crypto.randomUUID();
    const first = eventFields('device.alert.triggered', alert);
    const concurrent = eventFields('device.alert.triggered', other, peer);
    const second = eventFields('device.command.updated', command);
    const retry = `device.alert.triggered:${alert}:${webhook}`;
    retries.add(retry);
    failingWebhook = alert;
    // One worker receives two device heads and a same-device successor. The
    // second head has already completed HTTP, but still needs its MQTT copy.
    await redis.send('EVAL', [
        `redis.call('HSET', KEYS[3], ARGV[1], '1')
         redis.call('EXPIRE', KEYS[3], 60)
         local width = tonumber(ARGV[2])
         for offset = 3, #ARGV, width do
           local id = redis.call('XADD', KEYS[1], '*', unpack(ARGV, offset, offset + width - 1))
           redis.call('PUBLISH', KEYS[2], id)
         end`,
        '3',
        stream,
        sharedChannel(redisUrl, `consumer:input:${stream}`),
        `iot:open-access:delivery-progress:device.alert.triggered:${other}`,
        webhook,
        String(first.length),
        ...first,
        ...concurrent,
        ...second,
    ]);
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
    assert.notEqual(await redis.send('ZSCORE', [retrySchedule, retry]), null);
    failingWebhook = '';
    await assertRetrySettled('device.alert.triggered', alert, webhook);
    await assertRetrySettled('device.alert.triggered', other, destination);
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

// Recreate only the durable state left by a departed claimant: there is no
// source stream message or local retry timer to drive this delivery.
async function recoverAbandonedRetry(reconnect: boolean) {
    const event = 'device.alert.triggered';
    const deliveryId = crypto.randomUUID();
    const retry = `${event}:${deliveryId}:${webhook}`;
    retries.add(retry);
    const entry = `iot:open-access:retry:entry:${retry}`;
    const progress = `iot:open-access:delivery-progress:${event}:${deliveryId}`;
    const time = new Date().toISOString();
    const body = { event, time, deliveryId, data: { device: { id: device } } };
    await redis.send('HSET', [
        entry,
        'target_id',
        webhook,
        'target_kind',
        'webhook',
        'access_key_id',
        key,
        'attempts',
        '1',
        'event_id',
        deliveryId,
        'event_type',
        event,
        'device_id',
        device,
        'device_code',
        'D001',
        'occurred_at',
        time,
        'body',
        JSON.stringify(body),
        'claim_token',
        crypto.randomUUID(),
    ]);
    await redis.send('EXPIRE', [entry, '60']);
    const deadline = String(Date.now() + 400);
    await redis.send('ZADD', [retrySchedule, deadline, retry]);
    if (reconnect) {
        // Lost notification. Only interrupt subscribers in this disposable logical DB.
        const database = Number(new URL(redisUrl).pathname.slice(1));
        const clients = String(await redis.send('CLIENT', ['LIST', 'TYPE', 'PUBSUB']));
        let disconnected = 0;
        for (const line of clients.split('\n')) {
            if (!line.includes(` db=${database} `)) continue;
            const id = /(?:^| )id=(\d+)(?: |$)/.exec(line)?.[1];
            assert(id);
            disconnected += Number(await redis.send('CLIENT', ['KILL', 'ID', id]));
        }
        assert(disconnected >= 2, 'expected multiple fixture subscribers to reconnect');
    } else {
        assert(
            Number(await redis.send('PUBLISH', [retryChannel, deadline])) >= 2,
            'all Service Workers must observe changes to the shared retry deadline'
        );
    }
    try {
        await until(
            async () => (await redis.send('HGET', [progress, webhook])) === '1',
            `abandoned delivery not recovered on ${reconnect ? 'reconnect' : 'deadline notice'}`,
            10000
        );
        assert.deepEqual(
            webhookBodies.filter((row) => row.deliveryId === deliveryId),
            [body]
        );
        assert.equal(await redis.send('ZSCORE', [retrySchedule, retry]), null);
        assert.equal(await redis.send('EXISTS', [entry]), 0);
    } finally {
        await redis.send('DEL', [progress]);
    }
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
    await telemetry.attach(device);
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
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${user},${user},'test-unused')`;
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:open-access:query"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${crypto.randomUUID()},${user},${role})`;
    await ensureAuthSession(db, user);
    await request('POST', '/v1/open-access/mqtt-configs', {}, 403, user);
    key = (
        await request('POST', '/v1/open-access/keys', {
            name,
            scopes: ['device:realtime', 'device:command', 'alert:read'],
            deviceIds: [device, peer],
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
    await request('POST', '/v1/open-access/mqtt-configs', config);
    webhook = (
        await request('POST', '/v1/open-access/webhooks', {
            accessKeyId: key,
            name,
            url: `http://127.0.0.1:${receiver.port}/events`,
            eventTypes: config.eventTypes,
        })
    ).id;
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
        await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
            VALUES(${crypto.randomUUID()},'user',${user},'open_webhook',${target},'["read"]'::jsonb,${admin})`;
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
    // 新建的投递目标异步生效，此前的上报不产生事件。投递内容取完整实时视图。
    const published = (value: number) =>
        messages.find((row) =>
            row.body.data.points?.some((point) => point.id === writePoint && point.value === value)
        );
    await until(
        async () => {
            if (!published(30)) await report(writePoint, 30);
            return !!published(30);
        },
        'telemetry was not published',
        25000,
        250
    );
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
    const retry = crypto.randomUUID();
    const mqttRetry = `device.data.reported:${retry}:${destination}`;
    retries.add(mqttRetry);
    await publish('device.data.reported', retry, true);
    assert.notEqual(await redis.send('ZSCORE', [retrySchedule, mqttRetry]), null);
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
        const rejected = await publish('device.data.reported');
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
    // A replayed log ID cannot roll a recovered target back to a failure.
    const previous = (await request('GET', mqttUrl))[0];
    const resultStream = 'iot:channel:open-access:delivery-result';
    const replay = await publishFixtureEvent(
        redis,
        resultStream,
        Object.entries({
            log_id: logs.list[0].id,
            access_key_id: key,
            target_id: destination,
            target_kind: 'mqtt',
            event_type: 'device.data.reported',
            status: 'failed',
            target: config.brokerUrl,
            http_status: '0',
            device_id: device,
            device_code: 'D001',
            message: 'duplicate result',
            request_payload: '{}',
            response_payload: '{}',
            completed_at_ms: String(Date.now() + 60000),
        }).flat()
    );
    assert(typeof replay === 'string');
    await until(async () => {
        const remaining = await redis.send('XRANGE', [resultStream, replay, replay]);
        return Array.isArray(remaining) && remaining.length === 0;
    }, 'duplicate delivery result was not acknowledged');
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
    await recoverAbandonedRetry(false);
    await recoverAbandonedRetry(true);

    // Revoke in PostgreSQL without first invalidating the worker's local
    // catalog. The due retry must see the committed state even without a wake.
    for (const revoke of ['binding', 'scope']) {
        const id = crypto.randomUUID();
        const retryId = `device.alert.triggered:${id}:${webhook}`;
        retries.add(retryId);
        failingWebhook = id;
        await publish('device.alert.triggered', id, true);
        await until(
            async () => (await redis.send('ZSCORE', [retrySchedule, retryId])) !== null,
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
            async () => (await redis.send('ZSCORE', [retrySchedule, retryId])) === null,
            `pending webhook retained after ${revoke} revocation`,
            10000
        );
        assert.equal(
            webhookBodies.filter((row) => row.deliveryId === id).length,
            delivered,
            `webhook retried with revoked ${revoke}`
        );
        assert.equal(await redis.send('EXISTS', [`iot:open-access:retry:entry:${retryId}`]), 0);
        if (revoke === 'binding') {
            await request('PUT', `/v1/open-access/keys/${key}`, { deviceIds: [device] });
        }
    }
    await request('PUT', `/v1/open-access/keys/${key}`, { scopes: ['device:realtime'] });
    await request('PUT', `/v1/open-access/mqtt-configs/${destination}`, config, 403);
    const denied = await publish('device.alert.triggered', crypto.randomUUID(), true);
    assert(!messages.some((row) => row.body.deliveryId === denied));
    assert(!webhookBodies.some((row) => row.deliveryId === denied));
    await request('DELETE', `/v1/open-access/keys/${key}`);
    assert(
        !(await request('GET', '/v1/open-access/mqtt-configs')).some(
            (row: { id: string }) => row.id === destination
        )
    );
    console.log(
        'PASS open MQTT: real Broker, telemetry/alert/command schema, auth rejection, retry, secret retention, scope revocation, CRUD and logs'
    );
} finally {
    await source?.close();
    subscriber?.end();
    receiver.stop(true);
    gate.stop(true);
    for (const id of retries) {
        await redis.send('ZREM', [retrySchedule, id]);
        await redis.send('DEL', [`iot:open-access:retry:entry:${id}`]);
    }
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
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${user}`;
    await db`DELETE FROM sys_user_role WHERE user_id=${user}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM sys_user WHERE id=${user}`;
    redis.close();
    await db.close();
}
