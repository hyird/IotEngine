import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { createSocket } from 'node:dgram';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
} from '../../fixtures/integration/integration-helpers-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';

const db = new Bun.SQL(databaseUrl);
const streams: SnapshotSubscription[] = [];
const sipPort = Number(process.env.GB_TEST_SIP_PORT);
assert(Number.isInteger(sipPort) && sipPort > 0 && sipPort <= 65535, 'GB_TEST_SIP_PORT is not set');
const device = '34020000001320000091';
const hidden = '34020000001320000092';
const realm = '3402000000';
const md5 = (text: string) => createHash('md5').update(text).digest('hex');
const user = randomUUID();
const role = randomUUID();
const jwt = await issueAccessToken(db);
const base = `/v1/gb28181/devices/${device}`;
const channel = `${base}/channels/${device}`;
const keepalive = `<Notify><CmdType>Keepalive</CmdType><SN>1</SN><DeviceID>${device}</DeviceID><Status>OK</Status></Notify>`;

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

async function camera() {
    const socket = createSocket('udp4');
    const inbox: string[] = [];
    socket.on('message', (data) => inbox.push(data.toString()));
    const bound = Promise.withResolvers<void>();
    socket.once('error', bound.reject);
    socket.bind(0, '127.0.0.1', bound.resolve);
    await bound.promise;
    socket.off('error', bound.reject);
    const { port } = socket.address();
    let sequence = 0;
    async function exchange(
        method: string,
        body = '',
        authorization = '',
        expires = 180,
        id = device
    ) {
        const cseq = ++sequence;
        const request =
            `${method} sip:${realm} SIP/2.0\r\n` +
            `Via: SIP/2.0/UDP 127.0.0.1:${port};branch=z9hG4bK-fixture-${cseq}\r\n` +
            `From: <sip:${id}@${realm}>;tag=fixture\r\nTo: <sip:${id}@${realm}>\r\n` +
            `Contact: <sip:${id}@127.0.0.1:${port}>\r\n` +
            `Call-ID: gb-worker-${port}-${cseq}\r\nCSeq: ${cseq} ${method}\r\nExpires: ${expires}\r\n` +
            authorization +
            (body ? 'Content-Type: Application/MANSCDP+xml\r\n' : '') +
            `Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`;
        socket.send(request, sipPort, '127.0.0.1');
        return until(
            async () => {
                const index = inbox.findIndex(
                    (frame) =>
                        frame.startsWith('SIP/2.0 ') &&
                        frame.includes(`CSeq: ${cseq} ${method}\r\n`)
                );
                return index < 0 ? undefined : inbox.splice(index, 1)[0];
            },
            `No ${method} response for ${cseq}`,
            35000
        );
    }
    async function authorization(id = device) {
        const challenge = await exchange('REGISTER', '', '', 180, id);
        assert.match(challenge, /^SIP\/2\.0 401 /);
        const nonce = /nonce="([^"]+)"/.exec(challenge)?.[1];
        assert(nonce);
        const uri = `sip:${realm}`;
        const response = md5(
            `${md5(`${id}:${realm}:test`)}:${nonce}:00000001:fixture:auth:${md5(`REGISTER:${uri}`)}`
        );
        return `Authorization: Digest username="${id}", realm="${realm}", nonce="${nonce}", uri="${uri}", response="${response}", algorithm=MD5, qop=auth, nc=00000001, cnonce="fixture"\r\n`;
    }
    return { socket, inbox, port, exchange, authorization };
}

async function request(method: string, path: string, data?: unknown, code = 0, token = jwt) {
    const response = await fetch(apiBase + path, {
        method,
        headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
            Accept: 'application/json',
        },
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(35000),
    });
    const reply = await response.json();
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    if (code === 11007) assert.equal(response.status, 403);
    return reply.data;
}

async function subscribe(token = jwt) {
    const stream = await openSnapshotSubscription('/v1/gb28181/devices/events', token);
    streams.push(stream);
    return stream;
}
async function snapshot(stream: SnapshotSubscription) {
    let event = await stream.next();
    while (event.event === 'heartbeat') event = await stream.next();
    assert.equal(event.event, 'snapshot');
    return JSON.parse(event.data).data.items as Array<{
        id: string;
        name: string;
        custom_name: string;
        channels: Array<{ id: string; name: string; reported_name: string }>;
    }>;
}

// Observe an actual row-lock wait, not the submission of a command or an
// arbitrary delay. The accepting Worker must still own this transaction.
async function blockedProjection(
    run: () => Promise<void>,
    blocked: () => Promise<void>,
    expectTimeout = false
) {
    let pending!: Promise<void>;
    let settled = false;
    await db.begin(async (tx) => {
        const [row] =
            await tx`SELECT pg_backend_pid() AS pid FROM gb28181_device WHERE id=${device} FOR UPDATE`;
        pending = run().finally(() => {
            settled = true;
        });
        void pending.catch(() => undefined);
        await until(async () => {
            if (settled) {
                await pending;
                assert.fail('reported success while the projection was blocked');
            }
            const [wait] =
                await db`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND ${row.pid}::int=ANY(pg_blocking_pids(pid))) AS blocked`;
            return wait.blocked || undefined;
        }, 'projection did not wait on the device row');
        await blocked();
        if (!expectTimeout) assert(!settled, 'the pending receipt was acknowledged before commit');
    });
    await pending;
}

const initial = await camera();
const replacement = await camera();
const ptzFrames = (peer: typeof initial, id = device) =>
    peer.inbox.filter(
        (frame) =>
            frame.startsWith('MESSAGE ') &&
            frame.includes('<PTZCmd>') &&
            frame.includes(`<DeviceID>${id}</DeviceID>`)
    );
try {
    await db`INSERT INTO gb28181_device(id,name,custom_name,last_seen_at) VALUES (${device},'Previous camera','Preserved operator name',NOW()), (${hidden},'Hidden camera',NULL,NOW())`;
    const auth = await initial.authorization();
    await blockedProjection(
        async () => {
            assert.match(await initial.exchange('REGISTER', '', auth), /^SIP\/2\.0 200 /);
        },
        async () => {
            assert.equal(
                (await db`SELECT online FROM gb28181_device WHERE id=${device}`)[0].online,
                false
            );
            await request('POST', `${base}/catalog/query`, undefined, 23002);
        }
    );
    const [row] = await db`SELECT online,custom_name FROM gb28181_device WHERE id=${device}`;
    assert.equal(row.online, true, 'REGISTER 200 must follow committed online projection');
    assert.equal(row.custom_name, 'Preserved operator name');
    assert.match(
        await replacement.exchange('REGISTER', '', auth),
        /^SIP\/2\.0 401 /,
        'another socket accepted a replay'
    );
    console.log('PASS REGISTER waits for commit, preserves metadata and fences digest replay');

    const health = await request('GET', '/v1/gb28181/health');
    assert.equal(health.enabled, true);
    assert.equal(health.started, true);
    assert.equal(typeof health.media_ports.http, 'number');
    assert.equal(typeof health.media_capabilities.hls, 'boolean');
    const subscription = await subscribe();
    assert((await snapshot(subscription)).some((item) => item.id === device));
    for (const [path, data] of [
        [`${channel}/ptz/left`, { speed: '80' }],
        [`${channel}/ptz/invalid`, { speed: 80 }],
        [`${channel}/ptz/position/set`, { pan: 361, tilt: 0, zoom: 1 }],
        ['/v1/gb28181/previews/%20/stop', undefined],
    ] as const)
        await request('POST', path, data, 10001);
    await request('POST', `/v1/gb28181/devices/${'x'.repeat(129)}/catalog/query`, undefined, 10001);
    assert.equal((await request('POST', `${base}/catalog/query`)).sent, true);
    assert.equal((await request('POST', `${channel}/ptz/left`, { speed: 80 })).speed, 80);
    await until(async () => ptzFrames(initial)[0], 'HTTP PTZ must reach original SIP transport');
    assert.match(await initial.exchange('MESSAGE', keepalive), /^SIP\/2\.0 200 /);
    await request('PUT', `${base}/name`, { name: 'Committed worker name' });
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0].custom_name,
        'Committed worker name'
    );
    while (
        !(await snapshot(subscription)).some(
            (item) => item.id === device && item.custom_name === 'Committed worker name'
        )
    ) {
        // A preceding Keepalive may have triggered a separate snapshot.
    }
    await subscription.close();
    assert.equal((await fetch(`${apiBase}/v1/gb28181/health`)).status, 401);
    console.log(
        'PASS control routes to the admitting SIP socket and reports persisted changes via SSE'
    );

    const catalog = (name: string, extra: string) =>
        `<Response><CmdType>Catalog</CmdType><SN>2</SN><DeviceID>${device}</DeviceID><DeviceList><Item><DeviceID>${device}</DeviceID><Name>${name}</Name><Manufacturer>测试厂商</Manufacturer><Status>ON</Status><PTZType>1</PTZType></Item>${extra}</DeviceList></Response>`;
    assert.match(
        await initial.exchange(
            'MESSAGE',
            catalog(
                "Camera's entrance",
                '<Item><DeviceID>channel-2</DeviceID><Status>OFF</Status></Item>'
            )
        ),
        /^SIP\/2\.0 200 /
    );
    assert.equal((await db`SELECT id FROM gb28181_channel WHERE device_id=${device}`).length, 2);
    await request('PUT', `${channel}/name`, { name: 'Operator name' });
    const [edited] =
        await db`SELECT updated_at::text AS stamp FROM gb28181_channel WHERE device_id=${device} AND id=${device}`;
    await request('PUT', `${channel}/name`, { name: 'Operator name' });
    const [unchanged] =
        await db`SELECT updated_at::text AS stamp FROM gb28181_channel WHERE device_id=${device} AND id=${device}`;
    assert.equal(
        unchanged.stamp,
        edited.stamp,
        'renaming to the same value must not touch the row'
    );
    await db`DELETE FROM gb28181_channel WHERE device_id=${device} AND id='channel-2'`;
    await request('PUT', `${base}/channels/channel-2/name`, { name: 'Absent channel' }, 23004);
    // A later Catalog must never replay the failed alias onto a newly created row.
    assert.match(
        await initial.exchange(
            'MESSAGE',
            catalog('Returned', '<Item><DeviceID>channel-2</DeviceID><Status>ON</Status></Item>')
        ),
        /^SIP\/2\.0 200 /
    );
    const [recreated] =
        await db`SELECT custom_name FROM gb28181_channel WHERE device_id=${device} AND id='channel-2'`;
    assert.equal(recreated.custom_name, null);
    assert.match(
        await initial.exchange('MESSAGE', catalog('Updated channel', '')),
        /^SIP\/2\.0 200 /
    );
    const channels =
        await db`SELECT name,custom_name,ptz_type,online FROM gb28181_channel WHERE device_id=${device}`;
    assert.equal(channels.length, 1);
    assert.equal(channels[0].name, 'Updated channel');
    assert.equal(channels[0].custom_name, 'Operator name');
    assert.equal(channels[0].ptz_type, 1);
    assert.equal(channels[0].online, true);
    console.log('PASS real catalog projection prunes stale channels and keeps operator names');

    // The same UDP flow guarantees both devices reach the same accepting Worker.
    const sibling = `/v1/gb28181/devices/${hidden}`;
    assert.match(
        await initial.exchange('REGISTER', '', await initial.authorization(hidden), 180, hidden),
        /^SIP\/2\.0 200 /
    );
    // A timed-out sender cannot retract an already executing write. A PTZ
    // queued behind it must expire before the lock is released, never replay.
    let heartbeat!: Promise<string>;
    await blockedProjection(
        async () => {
            await request('PUT', `${base}/name`, { name: 'Delayed committed name' }, 23004);
        },
        async () => {
            heartbeat = initial.exchange('MESSAGE', keepalive);
            void heartbeat.catch(() => undefined);
            const queuedPtz = request('POST', `${channel}/ptz/right`, { speed: 81 }, 23004);
            void queuedPtz.catch(() => undefined);
            await request('POST', `${sibling}/channels/${hidden}/ptz/left`, { speed: 79 });
            await until(
                async () => ptzFrames(initial, hidden)[0],
                'independent PTZ stalled behind another device'
            );
            await request('PUT', `${sibling}/name`, { name: 'Independent camera' });
            const [other] = await db`SELECT custom_name FROM gb28181_device WHERE id=${hidden}`;
            assert.equal(other.custom_name, 'Independent camera');
            // A permanent SQL error fails just this SIP receipt. The still
            // blocked A heartbeat must later receive its own success.
            const invalid = catalog('x'.repeat(256), '').replaceAll(device, hidden);
            assert.match(
                await initial.exchange('MESSAGE', invalid, '', 180, hidden),
                /^SIP\/2\.0 503 /
            );
            assert.match(
                await initial.exchange(
                    'MESSAGE',
                    keepalive.replace(device, hidden),
                    '',
                    180,
                    hidden
                ),
                /^SIP\/2\.0 200 /
            );
            await queuedPtz;
            assert.equal(ptzFrames(initial).length, 1);
            assert.equal(
                (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0]
                    .custom_name,
                'Committed worker name'
            );
        },
        true
    );
    assert.match(await heartbeat, /^SIP\/2\.0 200 /);
    await request('POST', `${base}/catalog/query`);
    assert.equal(ptzFrames(initial).length, 1, 'expired command was sent after the stall');
    assert.equal(ptzFrames(initial, hidden).length, 1, 'sibling command was replayed');
    assert.match(
        await initial.exchange('REGISTER', '', await initial.authorization(hidden), 0, hidden),
        /^SIP\/2\.0 200 /
    );
    assert.equal(
        (await db`SELECT custom_name FROM gb28181_device WHERE id=${device}`)[0].custom_name,
        'Delayed committed name'
    );
    console.log(
        'PASS cancellation does not replay controls or overtake an in-flight metadata commit'
    );

    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${user},${user},'unused-test-password')`;
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:gb28181:query","iot:gb28181:control","iot:gb28181:record"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${randomUUID()},${user},${role})`;
    const limited = await issueAccessToken(db, user);
    const preview = await request('POST', `${channel}/preview/start`);
    assert(preview.sent && preview.session_id && preview.stream_id && preview.play_urls.http_flv);
    assert(preview.lease_timeout_seconds > 0);
    await until(
        async () => initial.inbox.find((frame) => frame.startsWith('INVITE ')),
        'preview INVITE must reach original SIP socket'
    );
    const session = `/v1/gb28181/previews/${preview.session_id}`;
    const recording = `/v1/gb28181/streams/${preview.stream_id}/recording`;
    await request('POST', `${session}/stop`, undefined, 11007, limited);
    await request('GET', recording, undefined, 11007, limited);
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
        VALUES(${randomUUID()},'user',${user},'gb_device',${device},'["read"]'::jsonb,${ADMIN_USER_ID})`;
    const visible = await subscribe(limited);
    const visibleDevices = await snapshot(visible);
    assert.deepEqual(
        visibleDevices.map((item) => item.id),
        [device]
    );
    assert.equal(visibleDevices[0].name, 'Delayed committed name');
    assert.equal(visibleDevices[0].channels[0].name, 'Operator name');
    assert.equal(visibleDevices[0].channels[0].reported_name, 'Updated channel');
    await visible.close();
    assert.equal((await request('POST', `${session}/heartbeat`, undefined, 0, limited)).sent, true);
    await request('POST', `${recording}/start`, undefined, 11007, limited);
    await request('POST', `${channel}/ptz/right`, { speed: 81 }, 11007, limited);
    const stopped = await request('POST', `${session}/stop`, undefined, 0, limited);
    assert.equal(stopped.session_id, preview.session_id);
    assert.equal(stopped.stopped, true);
    assert.equal(stopped.rtp_server_closed, true);
    await request('POST', `${session}/heartbeat`, undefined, 23002);
    await request('GET', recording, undefined, 23002);
    console.log(
        'PASS device ACL filters SSE, viewers and streams; closing a preview retires its routes'
    );

    const nextAuth = await replacement.authorization();
    let registration!: Promise<string>;
    await blockedProjection(
        async () => {
            await request('PUT', `${base}/name`, { name: 'Displaced writer' }, 23004);
        },
        async () => {
            registration = replacement.exchange('REGISTER', '', nextAuth);
            void registration.catch(() => undefined);
            // The duplicate is challenged only after the new generation was
            // installed. Its 200 is still held behind the first transaction.
            assert.match(await replacement.exchange('REGISTER', '', nextAuth), /^SIP\/2\.0 401 /);
        }
    );
    assert.match(await registration, /^SIP\/2\.0 200 /);
    assert.doesNotMatch(await initial.exchange('MESSAGE', keepalive), /^SIP\/2\.0 200 /);
    assert.match(await replacement.exchange('MESSAGE', keepalive), /^SIP\/2\.0 200 /);
    const [handoff] =
        await db`SELECT custom_name,remote_address,online FROM gb28181_device WHERE id=${device}`;
    assert.equal(handoff.custom_name, 'Delayed committed name');
    assert(handoff.remote_address.endsWith(`:${replacement.port}`));
    assert.equal(handoff.online, true);
    await request('POST', `${channel}/ptz/right`, { speed: 82 });
    await until(
        async () => ptzFrames(replacement)[0],
        'control did not move to the replacement socket'
    );
    assert.equal(ptzFrames(initial).length, 1);
    // B deletes the channel before the device returns to A's original flow.
    const empty = `<Response><CmdType>Catalog</CmdType><SN>3</SN><DeviceID>${device}</DeviceID><DeviceList/></Response>`;
    assert.match(await replacement.exchange('MESSAGE', empty), /^SIP\/2\.0 200 /);
    assert.equal((await db`SELECT id FROM gb28181_channel WHERE device_id=${device}`).length, 0);
    assert.match(
        await initial.exchange('REGISTER', '', await initial.authorization()),
        /^SIP\/2\.0 200 /
    );
    await request('PUT', `${channel}/name`, { name: 'Stale channel' }, 23004);
    assert.match(await initial.exchange('MESSAGE', catalog('New channel', '')), /^SIP\/2\.0 200 /);
    const [fresh] =
        await db`SELECT custom_name FROM gb28181_channel WHERE device_id=${device} AND id=${device}`;
    assert.equal(fresh.custom_name, null);
    await request('PUT', `${channel}/name`, { name: 'Current channel' });
    assert.match(
        await initial.exchange('REGISTER', '', await initial.authorization(), 0),
        /^SIP\/2\.0 200 /
    );
    assert.equal((await db`SELECT online FROM gb28181_device WHERE id=${device}`)[0].online, false);
    await request('POST', `${base}/catalog/query`, undefined, 23002);
    console.log(
        'PASS authenticated handoff fences stale PG writes, transport control and late disconnects'
    );
} finally {
    for (const stream of streams) await stream.close();
    initial.socket.close();
    replacement.socket.close();
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${user}`;
    await db`DELETE FROM sys_user WHERE id=${user}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM gb28181_device WHERE id IN (${device},${hidden})`;
    await db.close();
}
