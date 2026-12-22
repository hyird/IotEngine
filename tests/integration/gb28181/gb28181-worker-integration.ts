import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { createSocket } from 'node:dgram';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import { issueAccessToken } from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];
const sipPort = Number(process.env.GB_TEST_SIP_PORT);
assert(
    Number.isInteger(sipPort) && sipPort > 0 && sipPort <= 65535,
    'GB_TEST_SIP_PORT is not set; run through the CTest gb28181 fixture'
);
const socket = createSocket('udp4');
const device = '34020000001320000091';
const realm = '3402000000';
const platform = '34020000002000000001';
const md5 = (text: string) => createHash('md5').update(text).digest('hex');
const inbox: string[] = [];
socket.on('message', (data) => inbox.push(data.toString()));
await new Promise<void>((resolve) => socket.bind(0, '127.0.0.1', resolve));
const address = socket.address();
assert(typeof address === 'object');
let sequence = 0;
async function until<T>(
    read: () => Promise<T | undefined>,
    label: string,
    timeout = 15000
): Promise<T> {
    const deadline = Date.now() + timeout;
    while (Date.now() < deadline) {
        const value = await read();
        if (value !== undefined) return value;
        await Bun.sleep(25);
    }
    throw new Error(label);
}
async function exchange(method: string, body = '', authorization = '') {
    const cseq = ++sequence;
    const request =
        `${method} sip:${realm} SIP/2.0\r\n` +
        `Via: SIP/2.0/UDP 127.0.0.1:${address.port};branch=z9hG4bK-fixture-${cseq}\r\n` +
        `From: <sip:${device}@${realm}>;tag=fixture\r\nTo: <sip:${device}@${realm}>\r\n` +
        `Contact: <sip:${device}@127.0.0.1:${address.port}>\r\n` +
        `Call-ID: gb-worker-fixture-${cseq}\r\nCSeq: ${cseq} ${method}\r\nExpires: 180\r\n` +
        authorization +
        (body ? 'Content-Type: Application/MANSCDP+xml\r\n' : '') +
        `Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`;
    socket.send(request, sipPort, '127.0.0.1');
    return until(
        async () => {
            const index = inbox.findIndex(
                (value) =>
                    value.startsWith('SIP/2.0 ') && value.includes(`CSeq: ${cseq} ${method}\r\n`)
            );
            return index < 0 ? undefined : inbox.splice(index, 1)[0];
        },
        `No ${method} response for ${cseq}`,
        35000
    );
}
async function register() {
    const challenge = await exchange('REGISTER');
    assert.match(challenge, /^SIP\/2\.0 401 /);
    const nonce = /nonce="([^"]+)"/.exec(challenge)?.[1];
    assert(nonce);
    const uri = `sip:${realm}`;
    const response = md5(
        `${md5(`${device}:${realm}:test`)}:${nonce}:00000001:fixture:auth:${md5(`REGISTER:${uri}`)}`
    );
    const authorization = `Authorization: Digest username="${device}", realm="${realm}", nonce="${nonce}", uri="${uri}", response="${response}", algorithm=MD5, qop=auth, nc=00000001, cnonce="fixture"\r\n`;
    assert.match(await exchange('REGISTER', '', authorization), /^SIP\/2\.0 200 /);
}
const jwt = await issueAccessToken(db);
async function request(method: string, path: string, data?: unknown, code = 0) {
    const response = await fetch(apiBase + path, {
        method,
        headers: {
            Authorization: `Bearer ${jwt}`,
            'Content-Type': 'application/json',
            Accept: 'application/json',
        },
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(60000),
    });
    const reply = await response.json();
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    return reply.data;
}
async function subscribe(path: string) {
    const stream = await openSnapshotSubscription(path, jwt);
    streams.push(stream);
    return stream;
}
async function snapshot(stream: Awaited<ReturnType<typeof subscribe>>) {
    let event = await stream.next();
    while (event.event === 'heartbeat') event = await stream.next();
    assert.equal(event.event, 'snapshot');
    return JSON.parse(event.data).data;
}
try {
    const controls = await until(async () => {
        const keys = (await redis.send('KEYS', ['iot:gb28181:control:worker:*'])) as string[];
        return keys.length === 2 ? keys : undefined;
    }, 'both Collector control consumers must start');
    await db`INSERT INTO gb28181_device(id,name,custom_name,last_seen_at) VALUES (${device},'Previous camera','Preserved operator name',NOW())`;
    await register();
    const rows = await db`SELECT online,custom_name FROM gb28181_device WHERE id=${device}`;
    assert.equal(rows[0]?.online, true, 'REGISTER 200 must follow committed online projection');
    assert.equal(
        rows[0]?.custom_name,
        'Preserved operator name',
        'fresh Collector registration must preserve durable metadata'
    );
    const ownerKey = `iot:gb28181:owner:${device}`;
    const owner = await redis.get(ownerKey);
    assert(owner?.includes(':session:'));
    const ownerMatch = /^(.*):collector:(\d+):session:/.exec(owner);
    assert(ownerMatch);
    // Entries written straight into the projection stream need the same input
    // notification the production publication script emits; consumers do not poll.
    async function appendProjection(fields: string[]) {
        return (await redis.send('EVAL', [
            `local id=redis.call('XADD',KEYS[1],'*',unpack(ARGV));
             redis.call('PUBLISH',KEYS[2],id); return id`,
            '2',
            'iot:gb28181:projection',
            sharedChannel(redisUrl, 'consumer:input:iot:gb28181:projection'),
            ...fields,
        ])) as string;
    }
    console.log('PASS REGISTER 200 follows DB commit and preserves preexisting metadata');

    const health = await request('GET', '/v1/gb28181/health');
    assert.equal(health.enabled, true);
    assert.equal(health.started, true);
    assert.equal(typeof health.media_ports.http, 'number');
    assert.equal(typeof health.media_capabilities.hls, 'boolean');
    const deviceSubscription = await subscribe('/v1/gb28181/devices/events');
    assert(
        (await snapshot(deviceSubscription)).items.some(
            (item: { id: string }) => item.id === device
        )
    );
    for (const [path, data] of [
        [`/v1/gb28181/devices/${device}/channels/${device}/ptz/left`, { speed: '80' }],
        [`/v1/gb28181/devices/${device}/channels/${device}/ptz/invalid`, { speed: 80 }],
        [
            `/v1/gb28181/devices/${device}/channels/${device}/ptz/position/set`,
            { pan: 361, tilt: 0, zoom: 1 },
        ],
        ['/v1/gb28181/previews/%20/stop', undefined],
    ] as const)
        await request('POST', path, data, 10001);
    await request('POST', `/v1/gb28181/devices/${'x'.repeat(129)}/catalog/query`, undefined, 10001);
    assert.equal((await request('POST', `/v1/gb28181/devices/${device}/catalog/query`)).sent, true);
    assert.equal(
        (
            await request('POST', `/v1/gb28181/devices/${device}/channels/${device}/ptz/left`, {
                speed: 80,
            })
        ).speed,
        80
    );
    await until(
        async () =>
            inbox.find((frame) => frame.startsWith('MESSAGE ') && frame.includes('<PTZCmd>')),
        'HTTP PTZ must reach original SIP transport'
    );
    assert.equal(
        await redis.get(ownerKey),
        owner,
        'HTTP control must retain the accepting Collector'
    );

    const keepalive = `<?xml version="1.0"?><Notify><CmdType>Keepalive</CmdType><SN>1</SN><DeviceID>${device}</DeviceID><Status>OK</Status></Notify>`;
    assert.match(await exchange('MESSAGE', keepalive), /^SIP\/2\.0 200 /);
    assert.equal(
        await redis.get(ownerKey),
        owner,
        'Keepalive must keep the accepting Collector and connection generation'
    );
    await request('PUT', `/v1/gb28181/devices/${device}/name`, { name: 'Committed worker name' });
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0]?.custom_name,
        'Committed worker name',
        'HTTP success must follow metadata commit'
    );
    assert.equal(await redis.get(ownerKey), owner);
    let changedDevice = (await snapshot(deviceSubscription)).items.find(
        (item: { id: string }) => item.id === device
    );
    while (changedDevice?.custom_name !== 'Committed worker name')
        changedDevice = (await snapshot(deviceSubscription)).items.find(
            (item: { id: string }) => item.id === device
        );
    await deviceSubscription.close();
    assert.equal((await fetch(`${apiBase}/v1/gb28181/health`)).status, 401);
    console.log(
        'PASS HTTP rename routes to connection owner and returns after persistence; SSE change is visible'
    );

    const ownerControl = `iot:gb28181:control:worker:${ownerMatch[1]}:${ownerMatch[2]}`;
    const projectionStream = 'iot:gb28181:projection';
    const projectionTopic = sharedChannel(
        redisUrl,
        `gb28181:projection-receipt:worker:${ownerMatch[1]}:${ownerMatch[2]}`
    );
    type StreamEntry = [string, string[]];
    type BlockedRename = {
        controlEntry: string;
        projectionEntry: string;
        replyTopic: string;
        resultKey: string;
        cancelKey: string;
        topics: string[];
    };
    function field(fields: string[], name: string) {
        for (let index = 0; index < fields.length; index += 2) {
            if (fields[index] === name) return fields[index + 1];
        }
    }
    async function renameEntries(stream: string, name: string) {
        const entries = (await redis.send('XRANGE', [stream, '-', '+'])) as StreamEntry[];
        return entries.filter(([, fields]) => {
            const payload = field(fields, 'payload');
            return (
                field(fields, 'operation') === 'rename_device' &&
                payload !== undefined &&
                JSON.parse(payload).name === name
            );
        });
    }
    const subscriberCounts = async (topics: string[]) => {
        const counts = (await redis.send('PUBSUB', ['NUMSUB', ...topics])) as Array<
            string | number
        >;
        return topics.map((_, index) => Number(counts[2 * index + 1]));
    };
    async function blockedRename(name: string): Promise<BlockedRename> {
        const controls = await until(async () => {
            const entries = await renameEntries(ownerControl, name);
            return entries.length ? entries : undefined;
        }, 'pending rename control must remain durable while its projection is blocked');
        assert.equal(controls.length, 1, 'the rename must publish exactly one GB control');
        const [controlEntry, fields] = controls[0]!;
        const replyTopic = field(fields, 'reply_stream');
        const resultKey = field(fields, 'result_key');
        const cancelKey = field(fields, 'cancel_key');
        assert(
            replyTopic && resultKey && cancelKey,
            'the rename control must identify its reply, result and cancellation keys'
        );
        assert.deepEqual(
            await subscriberCounts([replyTopic]),
            [1],
            'the caller confirms its own subscription before publishing control'
        );

        // XADD of the control does not imply the Collector has reached its
        // receipt wait. It confirms that subscription before publishing the projection.
        const [projectionEntry] = await until(async () => {
            const entries = (await redis.send('XRANGE', [
                projectionStream,
                '-',
                '+',
            ])) as StreamEntry[];
            return entries.find(
                ([, fields]) =>
                    field(fields, 'device_id') === device && field(fields, 'custom_name') === name
            );
        }, 'blocked metadata projection must be published');
        return {
            controlEntry,
            projectionEntry,
            replyTopic,
            resultKey,
            cancelKey,
            topics: [replyTopic, projectionTopic],
        };
    }

    // CLIENT LIST is server-wide, even when the connection has selected a DB.
    // Take the delta only in this fixture's DB so KILL cannot affect other tests.
    const fixtureDb = Number(new URL(redisUrl).pathname.slice(1));
    const pubsubClients = async () => {
        const listing = (await redis.send('CLIENT', ['LIST', 'TYPE', 'pubsub'])) as string;
        return listing
            .split('\n')
            .filter((line) => line.includes(` db=${fixtureDb} `))
            .map((line) => {
                const id = /(?:^| )id=(\d+)(?: |$)/.exec(line)?.[1];
                const subscriptions = /(?:^| )sub=(\d+)(?: |$)/.exec(line)?.[1];
                assert(
                    id && subscriptions,
                    `Pub/Sub client is missing its ID or subscription count: ${line}`
                );
                return { id, subscriptions: Number(subscriptions) };
            });
    };
    const expectedWorkers = 2 + 2; // Service + Collector
    const expectedRedisClients = expectedWorkers * 2; // One command and one Pub/Sub connection each.
    const previousSubscribers = new Set((await pubsubClients()).map((client) => client.id));
    assert.equal(
        previousSubscribers.size,
        expectedWorkers,
        '2 Service Workers + 2 Collector Workers must each maintain exactly 1 multiplexed Pub/Sub connection'
    );
    const totalFixtureRedisClients = async () => {
        const list = (await redis.send('CLIENT', ['LIST'])) as string;
        const ownId = String(await redis.send('CLIENT', ['ID']));
        return list
            .split('\n')
            .filter((line) => line.includes(` db=${fixtureDb} `) && !line.includes(`id=${ownId} `))
            .length;
    };
    assert.equal(
        await totalFixtureRedisClients(),
        expectedRedisClients,
        'each Worker must have one command and one Pub/Sub connection by default'
    );
    const receiptLockReady = Promise.withResolvers<void>();
    const releaseReceiptLock = Promise.withResolvers<void>();
    const receiptBlocker = db.begin(async (transaction) => {
        await transaction`SELECT pg_advisory_xact_lock(hashtextextended(${device},28181))`;
        receiptLockReady.resolve();
        await releaseReceiptLock.promise;
    });
    await receiptLockReady.promise;
    const receiptName = 'Recovered receipt name';
    const receiptRename = request('PUT', `/v1/gb28181/devices/${device}/name`, {
        name: receiptName,
    });
    // Observe rejection immediately; assertions below still await the original.
    void receiptRename.catch(() => undefined);
    let receipt: BlockedRename;
    try {
        receipt = await blockedRename(receiptName);
        assert.equal(
            await redis.get(receipt.resultKey),
            null,
            'the blocked control cannot return an early result'
        );
        assert.deepEqual(
            await subscriberCounts(receipt.topics),
            [1, 1],
            'both receipt topics must be subscribed while the projection is blocked'
        );
        const extraSubscribers = (await pubsubClients()).filter(
            (client) => !previousSubscribers.has(client.id)
        );
        assert.equal(
            extraSubscribers.length,
            0,
            'both Service and Collector waiters must multiplex onto their Worker LiveHub with zero extra Pub/Sub TCP connections'
        );
        assert.equal(
            await totalFixtureRedisClients(),
            expectedRedisClients,
            'blocked RPC and projection wait must not open extra Redis connections'
        );
        // Kill all 4 persistent Worker LiveHub Pub/Sub connections (2 Service +
        // 2 Collector) to prove multiplexed recovery re-subscribes dynamic
        // reply/receipt channels without re-publishing the control command.
        const allBeforeKill = (await pubsubClients()).map((client) => client.id);
        for (const id of allBeforeKill) {
            assert.equal(Number(await redis.send('CLIENT', ['KILL', 'ID', id])), 1);
        }
        await until(
            async () =>
                (await subscriberCounts(receipt.topics)).every((count) => count === 1)
                    ? true
                    : undefined,
            'both multiplexed waiters must recreate their lost receipt subscriptions',
            5000
        );
        const allAfterKill = await pubsubClients();
        assert.equal(
            allAfterKill.length,
            expectedWorkers,
            'recovered Workers must restore one multiplexed Pub/Sub connection each'
        );
        assert(
            allAfterKill.every((client) => !allBeforeKill.includes(client.id)),
            'disconnected subscriptions are not reused'
        );
        assert.deepEqual(
            (await renameEntries(ownerControl, receiptName)).map(([id]) => id),
            [receipt.controlEntry],
            'recovering a reply subscription must not publish the device command again'
        );
    } finally {
        releaseReceiptLock.resolve();
        await receiptBlocker;
    }
    await receiptRename;
    await until(
        async () =>
            (await subscriberCounts(receipt.topics)).every((count) => count === 0)
                ? true
                : undefined,
        'returning the committed result must unsubscribe both receipt topics',
        5000
    );
    assert.equal(
        await totalFixtureRedisClients(),
        expectedRedisClients,
        'recovery must restore the steady-state Redis connection budget'
    );
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0]?.custom_name,
        receiptName
    );
    assert.match(
        (await redis.get(receipt.resultKey))!,
        /^ok\n/,
        'successful control retains its authoritative durable result'
    );
    assert.equal(
        Number(await redis.send('EXISTS', [receipt.replyTopic])),
        0,
        'the reply topic is not a duplicate data stream'
    );
    assert.equal(
        await redis.get(ownerKey),
        owner,
        'subscription recovery must not change connection ownership'
    );
    console.log(
        'PASS real GB control recreates independent receipt subscriptions, returns the committed result and releases its waiters'
    );
    const preview = await request(
        'POST',
        `/v1/gb28181/devices/${device}/channels/${device}/preview/start`
    );
    assert(preview.sent && preview.session_id && preview.stream_id);
    assert(preview.lease_timeout_seconds > 0);
    assert.equal(
        await redis.get(ownerKey),
        owner,
        'preview must retain original Collector ownership'
    );
    await until(
        async () =>
            inbox.find(
                (frame) => frame.startsWith('INVITE ') && frame.includes(preview.stream_id)
            ) ?? inbox.find((frame) => frame.startsWith('INVITE ')),
        'preview INVITE must reach the original SIP socket'
    );
    assert.equal(
        (await request('POST', `/v1/gb28181/previews/${preview.session_id}/heartbeat`)).sent,
        true
    );
    const stopped = await request('POST', `/v1/gb28181/previews/${preview.session_id}/stop`);
    assert.equal(stopped.session_id, preview.session_id);
    assert.equal(stopped.stopped, true);
    assert.equal(stopped.rtp_server_closed, true);
    console.log(
        'PASS HTTP preview start/lease/stop reaches original Collector and closes its RTP server'
    );

    // Exercise the actual nonempty batch SQL and retry acknowledgement path.
    async function projectList(change: string, fields: string[]) {
        const projection = randomUUID();
        await appendProjection([
            'projection_id',
            projection,
            'owner_token',
            owner!,
            'schema_version',
            '1',
            'event_type',
            'gb28181.device',
            'change',
            change,
            'device_id',
            device,
            'name',
            'Camera',
            'online',
            '1',
            'last_seen_at',
            new Date().toISOString(),
            ...fields,
        ]);
        assert.equal(
            await until(
                async () =>
                    (await redis.get(`iot:gb28181:projection:done:${projection}`)) ?? undefined,
                `${change} projection must commit and acknowledge`
            ),
            '1'
        );
    }
    await projectList('catalog', [
        'channel_count',
        '2',
        'channel.0.id',
        'channel-1',
        'channel.0.name',
        "Camera's entrance",
        'channel.0.online',
        '1',
        'channel.0.manufacturer',
        '测试厂商',
        'channel.0.ptz_type',
        '1',
        'channel.1.id',
        'channel-2',
        'channel.1.name',
        'Second channel',
        'channel.1.online',
        '0',
        'channel.1.ptz_type',
        '0',
    ]);
    assert.equal(
        (await db`SELECT count(*)::int AS count FROM gb28181_channel WHERE device_id=${device}`)[0]
            .count,
        2
    );
    await db`UPDATE gb28181_channel SET custom_name='Operator name' WHERE device_id=${device} AND id='channel-1'`;
    await projectList('catalog', [
        'channel_count',
        '1',
        'channel.0.id',
        'channel-1',
        'channel.0.name',
        'Updated channel',
        'channel.0.online',
        '1',
        'channel.0.ptz_type',
        '1',
    ]);
    const channels =
        await db`SELECT name,custom_name FROM gb28181_channel WHERE device_id=${device}`;
    assert.equal(channels.length, 1);
    assert.equal(channels[0].name, 'Updated channel');
    assert.equal(channels[0].custom_name, 'Operator name');
    const retiredProjection = randomUUID();
    await appendProjection([
        'projection_id',
        retiredProjection,
        'owner_token',
        owner!,
        'schema_version',
        '1',
        'event_type',
        'gb28181.device',
        'change',
        'records',
        'device_id',
        device,
        'name',
        'Camera',
        'online',
        '1',
        'last_seen_at',
        new Date().toISOString(),
        'channel_count',
        '0',
    ]);
    assert.equal(
        await until(
            async () =>
                (await redis.get(`iot:gb28181:projection:done:${retiredProjection}`)) ?? undefined,
            'retired records projection must be acknowledged'
        ),
        '0',
        'retired records projection must not be applied'
    );
    console.log(
        'PASS nonempty catalog projections commit, remove stale channels and preserve operator names; retired change kinds are dropped'
    );

    const wrongStream = controls.find((key) => key !== ownerControl);
    assert(wrongStream);
    const requestId = randomUUID();
    await redis.send('EVAL', [
        `local id=redis.call('XADD',KEYS[1],'*',unpack(ARGV));
         redis.call('PUBLISH',KEYS[2],id); return id`,
        '2',
        wrongStream,
        sharedChannel(redisUrl, `consumer:input:${wrongStream}`),
        'request_id',
        requestId,
        'owner_key',
        ownerKey,
        'owner_token',
        owner!,
        'operation',
        'rename_device',
        'payload',
        JSON.stringify({ device_id: device, name: 'Wrong Worker' }),
        'deadline_ms',
        String(Date.now() + 15000),
        'reply_stream',
        sharedChannel(redisUrl, `gb28181:reply:${requestId}`),
    ]);
    const result = await until(
        async () => (await redis.get(`iot:gb28181:result:${requestId}`)) ?? undefined,
        'wrong Collector must reject command'
    );
    assert.match(result, /^error\n.*409/);
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0]?.custom_name,
        receiptName
    );
    console.log('PASS another Collector rejects the original connection token');

    let unlock: (() => void) | undefined;
    let lockReady: (() => void) | undefined;
    const locked = new Promise<void>((resolve) => {
        lockReady = resolve;
    });
    const releaseLock = new Promise<void>((resolve) => {
        unlock = resolve;
    });
    const blocker = db.begin(async (transaction) => {
        await transaction`SELECT pg_advisory_xact_lock(hashtextextended(${device},28181))`;
        lockReady!();
        await releaseLock;
    });
    await locked;
    const delayedName = 'Delayed committed name';
    const delayedRename = request(
        'PUT',
        `/v1/gb28181/devices/${device}/name`,
        { name: delayedName },
        23004
    );
    void delayedRename.catch(() => undefined);
    let heartbeat: Promise<string> | undefined;
    try {
        const delayed = await blockedRename(delayedName);
        // Cross the former 30-second producer timeout while DB commit is blocked.
        await Bun.sleep(31000);
        assert.equal(
            await redis.get(receipt.cancelKey),
            null,
            'a successfully completed control must remain uncancelled past its deadline'
        );
        assert.equal(
            await redis.get(delayed.cancelKey),
            '1',
            'the GB control deadline must cancel the caller while the projection is blocked'
        );
        assert.deepEqual(
            await subscriberCounts(delayed.topics),
            [0, 1],
            'cancellation must release the reply waiter without abandoning the blocked projection'
        );
        heartbeat = exchange('MESSAGE', keepalive);
        await Bun.sleep(500);
        const later = (await redis.send('XRANGE', [
            projectionStream,
            `(${delayed.projectionEntry}`,
            '+',
        ])) as StreamEntry[];
        assert(
            !later.some(([, fields]) => fields.includes(device) && fields.includes('status')),
            'Collector published a newer Status before the preceding increment was committed'
        );
    } finally {
        unlock!();
        await blocker;
    }
    if (heartbeat) assert.match(await heartbeat, /^SIP\/2\.0 200 /);
    await delayedRename;
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0]?.custom_name,
        delayedName
    );
    console.log('PASS DB stall cannot let a later Status overtake an uncommitted metadata change');

    const projectionId = randomUUID();
    let originalOrder = '';
    // Hold the aggregate lock while arranging the state a late PEL retry sees:
    // a newer projection has already committed before this older entry resumes.
    await db.begin(async (transaction) => {
        await transaction`SELECT pg_advisory_xact_lock(hashtextextended(${device},28181))`;
        const entry = (await appendProjection([
            'projection_id',
            projectionId,
            'owner_token',
            owner!,
            'schema_version',
            '1',
            'event_type',
            'gb28181.device',
            'change',
            'device_name',
            'device_id',
            device,
            'name',
            device,
            'custom_name',
            'Stale retried name',
            'online',
            '1',
            'last_seen_at',
            new Date().toISOString(),
            'channel_count',
            '0',
        ])) as string;
        originalOrder = entry;
        await transaction`UPDATE gb28181_device SET custom_name='Newer committed name',
            projection_cursor=split_part(${entry},'-',1)::numeric*18446744073709551616+
                split_part(${entry},'-',2)::numeric+1 WHERE id=${device}`;
    });
    await until(
        async () => (await redis.get(`iot:gb28181:projection:done:${projectionId}`)) ?? undefined,
        'older projection must be acknowledged without replaying its changes'
    );
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0]?.custom_name,
        'Newer committed name'
    );
    console.log('PASS late projection retry cannot overwrite a newer committed value');

    // Simulate a completion receipt expiring after the stream entry was ACKed
    // and deleted. Redelivery gets a new transport ID but keeps its DB order.
    const receiptKey = `iot:gb28181:projection:done:${projectionId}`;
    await redis.del(receiptKey);
    const projectionSource = await Bun.file(
        'service/features/gb28181/projection/projection_stream.cpp'
    ).text();
    const publishLua = projectionSource.match(
        /\bkPublishProjectionScript\s*=\s*R"lua\(([\s\S]*?)\)lua"/
    )?.[1];
    assert(publishLua, 'production projection publication Lua must be available');
    const replayFields = [
        'projection_id',
        projectionId,
        'owner_token',
        owner!,
        'schema_version',
        '1',
        'event_type',
        'gb28181.device',
        'change',
        'device_name',
        'device_id',
        device,
        'name',
        device,
        'custom_name',
        'Expired receipt stale replay',
        'online',
        '1',
        'last_seen_at',
        new Date().toISOString(),
        'channel_count',
        '0',
    ];
    const replay = (await redis.send('EVAL', [
        publishLua,
        '3',
        'iot:gb28181:projection',
        `iot:gb28181:projection:sent:${projectionId}`,
        sharedChannel(redisUrl, 'consumer:input:iot:gb28181:projection'),
        originalOrder,
        originalOrder,
        ...replayFields,
    ])) as string[];
    assert.equal(replay[0], originalOrder);
    assert.notEqual(replay[1], originalOrder);
    assert.equal(
        await until(
            async () => (await redis.get(receiptKey)) ?? undefined,
            'redelivery must reconstruct an expired completion receipt'
        ),
        '1'
    );
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0]?.custom_name,
        'Newer committed name',
        'new transport ID must not turn an old projection into a newer update'
    );
    console.log('PASS expired projection receipt is reconstructed without replaying an old update');

    // A lease can change while admission waits behind an earlier writer.
    const contender = '34020000001320000092';
    const contenderKey = `iot:gb28181:owner:${contender}`;
    const displaced = randomUUID();
    const delayedFields = [...replayFields];
    delayedFields[1] = displaced;
    delayedFields[delayedFields.indexOf('device_id') + 1] = contender;
    await redis.send('SET', [contenderKey, owner!, 'EX', '60']);
    try {
        await db.begin(async (tx) => {
            await tx`SELECT pg_advisory_xact_lock(hashtextextended(${contender},28181))`;
            await appendProjection(delayedFields);
            await until(async () => {
                const [waiting] = await tx`SELECT EXISTS (
                    SELECT 1 FROM pg_locks waiter JOIN pg_locks holder
                    USING (locktype,database,classid,objid,objsubid)
                    WHERE holder.pid=pg_backend_pid() AND holder.locktype='advisory'
                    AND holder.granted AND NOT waiter.granted) AS blocked`;
                return waiting.blocked || undefined;
            }, 'projection did not wait for the previous owner');
            await redis.send('SET', [contenderKey, owner + '1', 'EX', '60']);
        });
        assert.equal(
            await until(
                async () =>
                    (await redis.get(`iot:gb28181:projection:done:${displaced}`)) ?? undefined,
                'displaced projection was not settled'
            ),
            '0'
        );
        assert.equal((await db`SELECT 1 FROM gb28181_device WHERE id=${contender}`).length, 0);
    } finally {
        await redis.del(contenderKey);
    }

    const invalidProjection = randomUUID();
    const invalidFields = [...replayFields];
    invalidFields[1] = invalidProjection;
    await appendProjection([...invalidFields, 'projection_order', '18446744073709551616-0']);
    assert.equal(
        await until(
            async () =>
                (await redis.get(`iot:gb28181:projection:done:${invalidProjection}`)) ?? undefined,
            'overflowing projection order must be rejected instead of poisoning the consumer'
        ),
        '0'
    );

    const probeStream = `fixture:gb-projection:${randomUUID()}`;
    const probeSent = `${probeStream}:sent`;
    const probeProjection = randomUUID();
    try {
        const publish = (order = '', current = '') =>
            redis.send('EVAL', [
                publishLua,
                '3',
                probeStream,
                probeSent,
                sharedChannel(redisUrl, `consumer:input:${probeStream}`),
                order,
                current,
                'projection_id',
                probeProjection,
            ]) as Promise<string[]>;
        const first = await publish();
        // Lost first response: retry with no local IDs must recover the marker.
        assert.deepEqual(await publish(), first);
        assert.equal(Number(await redis.send('XLEN', [probeStream])), 1);
        await redis.send('XDEL', [probeStream, first[1]!]);
        const recovered = await publish(first[0], first[1]);
        assert.equal(recovered[0], first[0]);
        assert.notEqual(recovered[1], first[1]);
        await redis.del(probeSent);
        assert.deepEqual(
            await publish(recovered[0], recovered[1]),
            recovered,
            'expired sent marker must not lose local ordering or duplicate a pending entry'
        );
        await redis.send('XDEL', [probeStream, recovered[1]!]);
        await redis.del(probeSent);
        const withoutMarker = await publish(recovered[0], recovered[1]);
        assert.equal(withoutMarker[0], first[0]);
        const entries = (await redis.send('XRANGE', [probeStream, '-', '+'])) as Array<
            [string, string[]]
        >;
        assert.equal(entries.length, 1);
        const fields = entries[0]![1];
        assert.equal(fields[fields.indexOf('projection_order') + 1], first[0]);
        console.log('PASS production publication recovers lost receipts and expired dedup markers');
    } finally {
        await redis.send('DEL', [probeStream, probeSent]);
    }

    const controlKey = `iot:gb28181:control:worker:${ownerMatch[1]}:${ownerMatch[2]}`;
    const controlTtl = Number(await redis.send('TTL', [controlKey]));
    assert(
        controlTtl > 0 && controlTtl <= 600,
        'new control stream must have bounded lifetime before a crash'
    );

    await redis.del(ownerKey);
    await Bun.sleep(13000);
    assert.equal(
        await redis.get(ownerKey),
        null,
        'expired ownership must never be recreated by renewal'
    );
    const invalid = await exchange('MESSAGE', keepalive);
    assert(
        !invalid.startsWith('SIP/2.0 200 '),
        'lost owner must stop accepting old session traffic'
    );
    await until(
        async () =>
            (await db`SELECT online FROM gb28181_device WHERE id=${device}`)[0]?.online === false
                ? true
                : undefined,
        'lost owner must become offline durably'
    );
    console.log('PASS lease loss fences old SIP session and clears durable online status');
} finally {
    for (const stream of streams) await stream.close();
    socket.close();
    await db.close();
    redis.close();
}
