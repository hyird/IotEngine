// Only the managed engine uses this loopback proxy. All observations and locks use the
// disposable PostgreSQL database directly. No client query or parameter is inspected.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { copyFile, link } from 'node:fs/promises';
import net from 'node:net';
import { basename, join } from 'node:path';
import { openTelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { issueAccessToken, until } from '../../fixtures/integration/integration-helpers-fixture';
import {
    apiBase,
    databaseUrl,
    fixtureDirectory,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';

const engine = Bun.env.IOT_TEST_ENGINE;
const port = Number(Bun.env.IOT_TEST_DB_PROXY_PORT);
assert(engine && port === Number(new URL(apiBase).port) + 1);
const pg = new URL(databaseUrl);
assert.equal(pg.pathname, '/iot_architecture_commit_outcome');
const marker = `fixture-${crypto.randomUUID()}:`;
const sockets = new Set<net.Socket>();
type HoldReply = (disconnect: () => void) => void;
let fault: { label: string; beforeCommit: boolean; cut: boolean; hold?: HoldReply } | undefined;
function arm(label: string, beforeCommit: boolean, hold?: HoldReply) {
    assert(!fault || fault.cut, `previous fault did not fire: ${fault?.label}`);
    fault = { label, beforeCommit, cut: false, hold };
    return fault;
}

const proxy = net.createServer((client) => {
    const server = net.createConnection({ host: pg.hostname, port: Number(pg.port || 5432) });
    let pending: Buffer = Buffer.alloc(0);
    let held: typeof fault;
    let startup = true;
    for (const socket of [client, server]) {
        sockets.add(socket);
        socket.on('error', () => socket.destroy());
        socket.once('close', () => {
            sockets.delete(socket);
            if (socket === server) client.destroy();
            else if (!held) server.destroy();
        });
    }
    client.pipe(server, { end: false });
    client.on('drain', () => server.resume());
    server.on('data', (chunk: Buffer) => {
        // A negative SSL negotiation response precedes the framed protocol.
        if (startup && chunk.length === 1 && chunk[0] === 78) {
            client.write(chunk);
            return;
        }
        startup = false;
        pending = pending.length ? Buffer.concat([pending, chunk]) : chunk;
        while (pending.length >= 5) {
            const size = 1 + pending.readUInt32BE(1);
            assert(size >= 5 && size <= 64 * 1024 * 1024, 'invalid PostgreSQL response frame');
            if (pending.length < size) return;
            const frame = pending.subarray(0, size);
            pending = pending.subarray(size);
            // NoticeResponse from the test trigger, independent of statement caching,
            // simple vs extended query mode, pipelining and TCP packet boundaries.
            if (
                !held &&
                fault &&
                !fault.cut &&
                frame[0] === 78 &&
                frame.includes(marker + fault.label)
            ) {
                held = fault;
                if (held.beforeCommit) {
                    held.cut = true;
                    client.destroy();
                }
            }
            if (!held) {
                if (!client.write(frame)) server.pause();
            } else if (frame[0] === 90 && frame[5] === 73) {
                // ReadyForQuery (idle): the upstream transaction has ended. In the
                // early-cut case we deliberately kept this socket alive until now.
                const outcome = held;
                const disconnect = () => {
                    outcome.cut = true;
                    client.destroy();
                    server.destroy();
                };
                if (outcome.hold) outcome.hold(disconnect);
                else disconnect();
                return;
            }
        }
    });
});
const executable = join(fixtureDirectory, basename(engine));
await link(engine, executable).catch(() => copyFile(engine, executable));
await once(proxy.listen(port, '127.0.0.1'), 'listening');
const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const child = Bun.spawn([executable], {
    cwd: fixtureDirectory,
    stdout: 'ignore',
    stderr: 'ignore',
});
const arrivals: string[] = [];
const receiver = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request) {
        arrivals.push((await request.json()).deliveryId);
        return new Response('ok');
    },
});
const streams: SnapshotSubscription[] = [];
async function snapshot(stream: SnapshotSubscription, event = 'snapshot') {
    for (;;) {
        const next = await stream.next(6000);
        assert.notEqual(next.event, 'error', next.data);
        if (next.event !== event) continue;
        const payload = JSON.parse(next.data);
        assert.equal(payload.code, 0);
        return payload.data;
    }
}
async function gauge(name: string, expected: number) {
    const text = await (await fetch(`${apiBase}/internal/metrics`)).text();
    const match = text.match(new RegExp(`^iot_engine_outbox_${name}\\{[^}]*\\} (\\d+)`, 'm'));
    return !!match && Number(match[1]) === expected;
}
try {
    const deadline = Date.now() + 30000;
    for (;;) {
        assert.equal(child.exitCode, null, 'service exited before readiness');
        const health = await fetch(`${apiBase}/internal/health/ready`).catch(() => undefined);
        await health?.body?.cancel();
        if (health?.ok) break;
        assert(Date.now() < deadline, 'service readiness timeout');
        await Bun.sleep(30);
    }
    // Resolve the administrator only after bootstrap has populated the fresh database.
    const [{ id: admin }] = await db`SELECT id FROM sys_user WHERE username='admin'`;
    const token = await issueAccessToken(db, admin, { username: 'admin' });
    const send = (method: string, path: string, body?: object, bearer = token) =>
        fetch(apiBase + path, {
            method,
            headers: { Authorization: `Bearer ${bearer}`, 'Content-Type': 'application/json' },
            body: body ? JSON.stringify(body) : undefined,
            signal: AbortSignal.timeout(12000),
        });
    const request = async (method: string, path: string, body: object) => {
        const response = await send(method, path, body);
        const reply = await response.json();
        assert.equal(reply.code, 0, `${method} ${path}: ${reply.code}`);
        return reply.data;
    };
    const unconfirmed = async (response: Response) => {
        assert(!response.ok, 'unknown COMMIT outcome was reported as success');
        await response.body?.cancel();
    };
    const interrupted = async (
        label: string,
        start: () => Promise<Response>,
        before: () => Promise<void>
    ) => {
        let result: Promise<Response> | undefined;
        await db.begin(async (tx) => {
            await tx`SELECT pg_advisory_xact_lock(451, 72)`;
            const attempt = arm(label, true);
            result = start();
            await until(
                async () =>
                    attempt.cut &&
                    (
                        await tx`SELECT 1 FROM pg_locks
                WHERE locktype='advisory' AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
                    ).length > 0,
                `${label}: connection was not cut during COMMIT`,
                5000
            );
            await before();
        });
        assert(result);
        return result;
    };
    await db.unsafe(`CREATE FUNCTION mark_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE WARNING '${marker}%', TG_ARGV[0];
            PERFORM pg_advisory_xact_lock(451, 72);
            RETURN NULL;
        END $$`);
    await db`CREATE CONSTRAINT TRIGGER grant_commit AFTER DELETE ON sys_resource_grant
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION mark_outcome('grant')`;
    await db`CREATE CONSTRAINT TRIGGER department_commit AFTER UPDATE ON sys_department
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION mark_outcome('department')`;
    await db`CREATE CONSTRAINT TRIGGER key_commit AFTER INSERT ON open_access_key
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION mark_outcome('key')`;
    const point = crypto.randomUUID(),
        model = crypto.randomUUID(),
        linkId = crypto.randomUUID(),
        device = crypto.randomUUID();
    const config = {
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
    };
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${model},'Modbus','{"registers":[],"storagePolicy":"report"}'::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${linkId},${linkId},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55198}'::jsonb,${admin},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${device},${linkId},${model},'{"device_code":"D001","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    await request('PUT', `/v1/protocols/${model}`, { config });
    await request('POST', '/v1/departments', { name: 'Root', code: 'root_commit' });
    const [root] = await db`SELECT id FROM sys_department WHERE code='root_commit'`;
    await request('POST', '/v1/departments', {
        name: 'Child',
        code: 'child_commit',
        parent_id: root.id,
    });
    const [branch] = await db`SELECT id FROM sys_department WHERE code='child_commit'`;
    const user = crypto.randomUUID(),
        role = crypto.randomUUID();
    await db`INSERT INTO sys_user(id,username,password_hash,department_id) VALUES(${user},${user},'unused',${branch.id})`;
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:device:query","iot:device-group:query"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(gen_random_uuid(),${user},${role})`;
    const viewer = await issueAccessToken(db, user);
    const shares = `/v1/devices/${device}/shares`;
    for (const inherited of [false, true]) {
        await request('PUT', shares, {
            shares: [
                {
                    subject_type: inherited ? 'department' : 'user',
                    subject_id: inherited ? root.id : user,
                    access_level: 'view',
                },
            ],
        });
        const view = await openSnapshotSubscription('/v1/devices/events', viewer);
        streams.push(view);
        assert.equal((await snapshot(view, 'devices')).list[0].id, device);
        assert.equal((await snapshot(view, 'realtime')).list[0].id, device);
        if (inherited) {
            const attempt = arm('department', false);
            await unconfirmed(await send('PUT', `/v1/departments/${branch.id}`, { parent_id: '' }));
            assert(attempt.cut);
            assert.equal(
                (await db`SELECT parent_id FROM sys_department WHERE id=${branch.id}`)[0].parent_id,
                null
            );
        } else {
            await unconfirmed(
                await interrupted(
                    'grant',
                    () => send('PUT', shares, { shares: [] }),
                    async () => {
                        await Bun.sleep(400);
                        assert.equal(
                            (
                                await db`SELECT 1 FROM sys_resource_grant WHERE subject_id=${user} AND resource_id=${device}`
                            ).length,
                            1
                        );
                    }
                )
            );
        }
        assert.deepEqual((await snapshot(view, 'devices')).list, []);
        assert.deepEqual((await snapshot(view, 'realtime')).list, []);
        await view.close();
        streams.pop();
    }
    console.log('PASS existing SSE revokes direct and inherited access on either side of COMMIT');

    const keyBody = {
        name: 'lost-create',
        scopes: ['device:realtime', 'device:history'],
        deviceIds: [device],
    };
    await unconfirmed(
        await interrupted(
            'key',
            () => send('POST', '/v1/open-access/keys', keyBody),
            async () => {
                await Bun.sleep(300);
                assert.equal(
                    (await db`SELECT 1 FROM open_access_key WHERE name='lost-create'`).length,
                    0
                );
            }
        )
    );
    await until(
        async () => {
            const events =
                await db`SELECT e.id,e.attempts,e.published_at FROM outbox_event e JOIN open_access_key k ON k.id::text=e.aggregate_id
            WHERE k.name='lost-create' AND e.aggregate_type='access_key' AND e.action='created'`;
            if (events.length !== 1 || !events[0].published_at) return false;
            assert.equal(events[0].attempts, 1);
            return !!(await redis.get('iot:open-access:session:active'))?.startsWith(
                `${events[0].id}:`
            );
        },
        'the committed INSERT did not activate the access projection without HTTP replay',
        10000
    );
    console.log('PASS an invisible INSERT is recovered by its transaction ID and original event');

    await db`CREATE TRIGGER lost_ack AFTER UPDATE OF published_at ON outbox_event FOR EACH ROW
        WHEN (OLD.published_at IS NULL AND NEW.published_at IS NOT NULL AND NEW.aggregate_type='session') EXECUTE FUNCTION mark_outcome('ack')`;
    await db`CREATE TRIGGER lost_key_ack AFTER UPDATE OF published_at ON outbox_event FOR EACH ROW
        WHEN (OLD.published_at IS NULL AND NEW.published_at IS NOT NULL AND NEW.aggregate_type='access_key') EXECUTE FUNCTION mark_outcome('key-ack')`;
    const sessionId = crypto.randomUUID();
    const logout = await issueAccessToken(db, admin, { sessionId, username: 'admin' });
    const signedOut = await interrupted(
        'ack',
        () => send('POST', '/v1/auth/logout', undefined, logout),
        async () => {
            await until(
                () => gauge('pending', 1),
                'missing pending metric during an uncommitted ACK'
            );
            await Bun.sleep(400);
            assert(await gauge('pending', 1));
        }
    );
    assert.equal(signedOut.status, 200);
    await signedOut.body?.cancel();
    await until(() => gauge('pending', 0), 'lost ACK left an obsolete pending metric');
    const [acked] =
        await db`SELECT attempts, published_at FROM outbox_event WHERE aggregate_id=${sessionId}`;
    assert(acked.published_at && acked.attempts === 1);
    const dormant = crypto.randomUUID();
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
        VALUES(${dormant},'config.changed','test',${dormant},'quiet',1)`;
    const direct = arm('key-ack', false);
    const key = await request('POST', '/v1/open-access/keys', { ...keyBody, name: 'reader' });
    assert(direct.cut && key.accessKey, 'direct ACK failure lost the one-time credential');
    await until(() => gauge('pending', 1), 'direct ACK failed to update the actual backlog');
    const [quiet] =
        await db`DELETE FROM outbox_event WHERE id=${dormant} RETURNING attempts, claim_id, published_at`;
    assert.deepEqual(
        quiet,
        { attempts: 0, claim_id: null, published_at: null },
        'direct ACK activated ordinary dispatch'
    );
    console.log(
        'PASS claimed ACK recovery maintains pending metrics and direct ACK preserves credentials'
    );

    const source = await openTelemetrySource(db, { adminId: admin });
    try {
        await source.attach(device);
        // Establish a live value outside the history window before losing the next commit.
        await source.report([{ device, at: Date.now() - 10000, values: { [point]: 37 } }]);
        await db`CREATE TRIGGER lost_frame AFTER INSERT ON telemetry_frame FOR EACH ROW EXECUTE FUNCTION mark_outcome('frame')`;
        const range = `startTime=${new Date(Date.now() - 1000).toISOString()}&endTime=${new Date(Date.now() + 60000).toISOString()}`;
        const credential = { accessKey: key.accessKey };
        const history = await openSnapshotSubscription(
            `/open-api/device/history?deviceId=${device}&${range}`,
            credential
        );
        streams.push(history);
        assert.equal((await snapshot(history)).total, 0);
        const live = await openSnapshotSubscription(
            `/open-api/device/realtime?deviceId=${device}`,
            credential
        );
        streams.push(live);
        assert.equal((await snapshot(live)).points[0].value, 37);
        const flush = arm('frame', false);
        const sample = { device, id: crypto.randomUUID(), at: Date.now(), values: { [point]: 38 } };
        await source.report([sample]);
        assert(flush.cut, 'the pipeline reply was not interrupted');
        assert.equal((await snapshot(live)).points[0].value, 38);
        const committed = await snapshot(history);
        assert.equal(committed.total, 1);
        assert.equal(committed.list[0].points[0].value, 38);
        await source.report([sample]);
        await Promise.all([live.expectQuiet(400), history.expectQuiet(400)]);
        assert.equal(
            (await db`SELECT 1 FROM telemetry_frame WHERE device_id=${device} AND id=${sample.id}`)
                .length,
            1
        );
        await Promise.all(streams.splice(0).map((stream) => stream.close()));
        console.log(
            'PASS lost pipeline reply recovers ACK, Live View and history without replaying a frame'
        );

        const hook = await request('POST', '/v1/open-access/webhooks', {
            name: 'delivery',
            accessKeyId: key.id,
            url: `http://127.0.0.1:${receiver.port}/report`,
            eventTypes: ['device.data.reported'],
        });
        await db`CREATE TRIGGER lost_log AFTER INSERT ON open_access_log FOR EACH ROW
            WHEN (NEW.direction='push') EXECUTE FUNCTION mark_outcome('log')`;
        const log = arm('log', false);
        await source.report([{ device, values: { [point]: 39 } }]);
        await until(
            () => log.cut && arrivals.length > 0,
            'delivery settlement was not interrupted'
        );
        await until(() => gauge('pending', 0), 'delivery settlement did not release its parent');
        const expired = crypto.randomUUID();
        await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,published_at)
            VALUES(${expired},'device.data.reported','telemetry',${device},'reported',1,now()-interval '2 days')`;
        await db`INSERT INTO open_delivery_progress(event_id,target_id,access_key_id,kind,attempts,retry_at,expires_at,body)
            VALUES(${expired},${hook.id},${key.id},'webhook',1,now()-interval '2 seconds',now()-interval '1 second','{}')`;
        await db`CREATE TRIGGER lost_retirement AFTER UPDATE OF retry_at ON open_delivery_progress FOR EACH ROW
            WHEN (OLD.retry_at IS NOT NULL AND NEW.retry_at IS NULL) EXECUTE FUNCTION mark_outcome('retired')`;
        const resumed = await interrupted(
            'retired',
            () => send('PUT', `/v1/open-access/webhooks/${hook.id}`, { timeoutSeconds: 8 }),
            async () => {
                await Bun.sleep(450);
                assert.equal(
                    (
                        await db`SELECT 1 FROM open_delivery_progress WHERE event_id=${expired} AND retry_at IS NOT NULL`
                    ).length,
                    1
                );
            }
        );
        assert(resumed.ok);
        await resumed.body?.cancel();
        await until(
            async () => !(await db`SELECT 1 FROM outbox_event WHERE id=${expired}`).length,
            'an uncertain last retry retirement did not reschedule retention',
            5000
        );
        assert.equal(
            arrivals.length,
            1,
            'network success was repeated while recovering delivery settlement'
        );
        assert.equal(
            (
                await db`SELECT 1 FROM open_access_log WHERE target_id=${hook.id} AND direction='push'`
            ).length,
            1
        );
        console.log(
            'PASS original delivery IDs survive reply loss and last retry retirement resumes retention'
        );

        // A completed retry may lose its parent to concurrent retention before
        // the Worker learns of the disconnect. Replaying it must not insert an orphan.
        const retry = crypto.randomUUID();
        const cleanup = crypto.randomUUID();
        let drop: (() => void) | undefined;
        arm('log', false, (disconnect) => {
            drop = disconnect;
        });
        await db.begin(async (tx) => {
            await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,published_at)
                VALUES(${retry},'device.data.reported','telemetry',${device},'reported',1,now()-interval '2 days')`;
            await tx`INSERT INTO open_delivery_progress(event_id,target_id,access_key_id,kind,attempts,retry_at,expires_at,body)
                VALUES(${retry},${hook.id},${key.id},'webhook',1,now(),now()+interval '1 day',${JSON.stringify({ deliveryId: retry })})`;
        });
        await request('PUT', `/v1/open-access/webhooks/${hook.id}`, { timeoutSeconds: 9 });
        await until(() => !!drop, 'retry did not reach COMMIT');
        assert(drop);
        try {
            await db`SELECT prune_outbox(1)`;
            assert.equal((await db`SELECT 1 FROM outbox_event WHERE id=${retry}`).length, 0);
            await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,published_at)
                VALUES(${cleanup},'config.changed','test',${cleanup},'test',1,now()-interval '2 days')`;
        } finally {
            drop();
        }
        await until(
            async () => !(await db`SELECT 1 FROM outbox_event WHERE id=${cleanup}`).length,
            'replay of a pruned retry prevented further maintenance',
            5000
        );
        assert.equal(arrivals.filter((id) => id === retry).length, 1);
        assert.equal(
            (
                await db`SELECT 1 FROM open_access_log WHERE target_id=${hook.id}
            AND request_payload->>'deliveryId'=${retry}`
            ).length,
            1
        );
        console.log(
            'PASS retention can prune a successful retry before its lost reply is recovered'
        );
    } finally {
        await source.close();
    }
} finally {
    await Promise.all(streams.map((stream) => stream.close()));
    receiver.stop(true);
    child.kill('SIGTERM');
    const timeout = setTimeout(() => child.kill('SIGKILL'), 10000);
    const status = await child.exited;
    clearTimeout(timeout);
    proxy.close();
    for (const socket of sockets) socket.destroy();
    redis.close();
    await db.close();
    assert.equal(status, 0, 'unsettled work prevented clean shutdown');
}
