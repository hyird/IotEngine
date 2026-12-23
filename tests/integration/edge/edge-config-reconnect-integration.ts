import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

// 只连接本地隔离服务。模拟节点 Hello、能力上报、配置应用和心跳，不发送写入指令。
const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001';
const admin = ADMIN_USER_ID;
const uuid = () => crypto.randomUUID();
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
function integer(input: number | bigint) {
    let value = BigInt(input);
    const result: number[] = [];
    do {
        let byte = Number(value & 127n);
        value >>= 7n;
        if (value) byte |= 128;
        result.push(byte);
    } while (value);
    return Buffer.from(result);
}
function field(tag: number, value: number | bigint | string | Buffer): Buffer {
    if (typeof value === 'number' || typeof value === 'bigint')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const buffer = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(buffer.length), buffer]);
}
function decode(buffer: Buffer) {
    const fields = new Map<number, bigint | Buffer>();
    let offset = 0;
    function read() {
        let value = 0n,
            shift = 0n;
        for (;;) {
            const byte = buffer[offset++];
            assert(byte !== undefined);
            value |= BigInt(byte & 127) << shift;
            if (!(byte & 128)) return value;
            shift += 7n;
        }
    }
    while (offset < buffer.length) {
        const tag = Number(read());
        if ((tag & 7) === 0) fields.set(tag >> 3, read());
        else {
            assert.equal(tag & 7, 2);
            const length = Number(read());
            fields.set(tag >> 3, buffer.subarray(offset, offset + length));
            offset += length;
        }
    }
    return fields;
}
function imei() {
    const prefix = `99${String(Math.floor(Math.random() * 1e12)).padStart(12, '0')}`;
    let sum = 0;
    for (let i = 0; i < 14; ++i) {
        let digit = Number(prefix[i]) * (i % 2 ? 2 : 1);
        if (digit > 9) digit -= 9;
        sum += digit;
    }
    return prefix + String((10 - (sum % 10)) % 10);
}

async function reconnect(
    applied: bigint,
    desired: bigint,
    expectConfig: boolean,
    supportsConfig = true
) {
    const node = uuid(),
        serial = imei();
    const status = {
        config: {
            desiredVersion: Number(desired),
            activeVersion: Number(desired),
            state: 'applied',
        },
    };
    let socket: WebSocket | undefined;
    try {
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status,capability,status)
            VALUES(${node},${platform},${serial},'approved','{"deviceConfig":true}'::jsonb,${status}::jsonb)`;
        await redis.send('SET', [`iot:edge:auth:${serial}`, `${node}|approved`]);
        // Empty queue is essential: the old implementation waited for a heartbeat to recreate it.
        assert.equal(Number(await redis.send('LLEN', [`iot:edge:config:${node}`])), 0);
        socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
        socket.binaryType = 'arraybuffer';
        const seen: number[] = [];
        const result = new Promise<void>((resolve, reject) => {
            let timeout: Timer | undefined;
            socket!.onerror = () => {
                clearTimeout(timeout);
                reject(new Error('edge WebSocket failed'));
            };
            socket!.onclose = () => {
                clearTimeout(timeout);
                reject(new Error('edge WebSocket closed'));
            };
            socket!.onopen = () => {
                const hello = Buffer.concat([
                    field(1, serial),
                    field(2, 'fixture'),
                    field(3, '0.3.70'),
                    field(8, applied),
                    field(23, Number(supportsConfig)),
                    field(37, 1),
                ]);
                socket!.send(
                    Buffer.concat([
                        field(1, 6),
                        field(2, bytes(uuid())),
                        field(3, bytes(node)),
                        field(4, bytes(platform)),
                        field(5, 0),
                        field(6, Date.now()),
                        field(8, 1),
                        field(20, hello),
                    ])
                );
            };
            socket!.onmessage = (event) => {
                const message = decode(Buffer.from(event.data as ArrayBuffer));
                if (message.has(21)) {
                    // Restoration follows the capability report (80a3426) so the
                    // configuration is validated against the reported protocol set.
                    socket!.send(
                        Buffer.concat([
                            field(1, 6),
                            field(2, bytes(uuid())),
                            field(3, bytes(node)),
                            field(4, bytes(platform)),
                            field(5, message.get(5) as bigint),
                            field(6, Date.now()),
                            field(8, 2),
                            field(26, Buffer.alloc(0)),
                        ])
                    );
                    timeout = setTimeout(
                        () =>
                            expectConfig
                                ? reject(new Error('stale configuration waited for heartbeat'))
                                : resolve(),
                        expectConfig ? 5000 : 750
                    );
                }
                if (message.has(30) || message.has(32)) seen.push(message.has(30) ? 30 : 32);
                if (expectConfig && seen.includes(30) && seen.includes(32)) {
                    clearTimeout(timeout);
                    resolve();
                }
                if (!expectConfig && seen.length) {
                    clearTimeout(timeout);
                    reject(new Error('up-to-date node received a configuration replay'));
                }
            };
        });
        await result;
        const rows = await db`SELECT revision::text,status,created_by FROM edge_config_revision
            WHERE node_id=${node}`;
        assert.equal(rows.length, Number(expectConfig));
        if (expectConfig) {
            assert(BigInt(rows[0].revision) > desired, 'unverifiable legacy version was reused');
            assert.equal(rows[0].status, 'pending');
            assert.equal(rows[0].created_by, null);
        }
    } finally {
        socket?.close();
        await redis.send('DEL', [
            `iot:edge:auth:${serial}`,
            `iot:edge:config:${node}`,
            `iot:edge:config-revision:${node}`,
            `iot:edge:config-delivery:${node}`,
            `iot:edge:config-generation:${node}`,
            `iot:edge:metadata:${node}`,
        ]);
        await db`DELETE FROM outbox_event WHERE aggregate_id=${node} AND event_type='edge.snapshot'`;
        await db`DELETE FROM edge_config_revision WHERE node_id=${node}`;
        await db`DELETE FROM edge_node WHERE id=${node}`;
    }
}

async function recoverCommittedSnapshot() {
    const node = uuid();
    const other = uuid();
    const event = uuid();
    const queue = `iot:edge:config:${node}`;
    const version = `iot:edge:config-revision:${node}`;
    const delivered = `iot:edge:config-delivery:${node}`;
    const published = async () =>
        !!(await db`SELECT published_at FROM outbox_event WHERE id=${event}`)[0]?.published_at;
    const retry = async () => {
        await db`UPDATE outbox_event SET published_at=NULL,available_at=now() WHERE id=${event}`;
        await until(published, 'recovered edge snapshot not acknowledged');
    };
    try {
        // No HTTP caller remains after commit. A wrong-type destination prevents
        // the first delivery; neither the event nor its revision may be lost.
        await redis.send('SET', [queue, 'blocked']);
        await db.begin(async (tx) => {
            await tx`INSERT INTO edge_node(id,platform_id,imei,enrollment_status,capability) VALUES
                (${node},${platform},${imei()},'approved','{"deviceConfig":true}'::jsonb),
                (${other},${platform},${imei()},'approved','{"deviceConfig":true}'::jsonb)`;
            await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload)
                VALUES(${event},'edge.snapshot','edge_node',${node},'sync',1,${{ actorId: admin }}::jsonb)`;
        });
        await until(
            async () =>
                (
                    await db`SELECT id FROM outbox_event WHERE id=${event} AND attempts>0
                        AND published_at IS NULL AND last_error IS NOT NULL`
                ).length === 1,
            'failed Redis delivery was not retained'
        );
        assert.equal(await redis.send('GET', [queue]), 'blocked');
        const [saved] =
            await db`SELECT revision::text,created_by,sha256,payload FROM edge_config_revision
            WHERE node_id=${node}`;
        assert.equal(saved.created_by, admin);
        assert.equal(saved.payload.wires.length, 2);
        await redis.send('DEL', [queue]);
        await redis.send('SET', [version, 'corrupt']);
        await until(published, 'failed Redis delivery did not recover');
        assert.equal(await redis.send('GET', [version]), saved.revision);
        assert.equal(await redis.send('GET', [delivered]), event);
        assert.equal(Number(await redis.send('LLEN', [queue])), 2);
        // Lost database acknowledgement after a partial drain must not prepend
        // another ConfigBegin or generate a second empty configuration.
        await redis.send('LPOP', [queue]);
        await retry();
        assert.equal(Number(await redis.send('LLEN', [queue])), 1);
        await redis.send('LPOP', [queue]);
        await retry();
        assert.equal(Number(await redis.send('LLEN', [queue])), 0);
        const revisions = await db`SELECT node_id,revision::text FROM edge_config_revision
            WHERE node_id IN (${node},${other})`;
        assert.deepEqual(
            revisions.map((row) => [row.node_id, row.revision]),
            [[node, saved.revision]]
        );
        assert.equal(Number(await redis.send('EXISTS', [`iot:edge:config:${other}`])), 0);

        // Redis loss must not require a second copy of the frames in the event.
        await redis.send('DEL', [version, delivered, `iot:edge:config-generation:${node}`]);
        await retry();
        assert.equal(await redis.send('GET', [version]), saved.revision);
        assert.equal(Number(await redis.send('LLEN', [queue])), 2);

        // Exercise a real business transaction as well. The synchronous error
        // must leave the deletion committed and its new revision recoverable.
        const channel = uuid();
        await db`INSERT INTO edge_dtu(node_id,channel_id,config,wire_hex)
            VALUES(${node},${channel},'{}'::jsonb,'0801')`;
        await redis.send('SET', [queue, 'blocked']);
        const token = await issueAccessToken(db, admin);
        const remove = () =>
            fetch(`${apiBase}/v1/edge-nodes/${node}/dtu/${channel}`, {
                method: 'DELETE',
                headers: { Authorization: `Bearer ${token}` },
                signal: AbortSignal.timeout(15000),
            });
        const failed = await remove();
        assert.equal(failed.status, 502);
        assert.equal((await failed.json()).code, 17005);
        assert.equal((await db`SELECT 1 FROM edge_dtu WHERE node_id=${node}`).length, 0);
        const [next] = await db`SELECT revision::text,sha256,payload FROM edge_config_revision
            WHERE node_id=${node} AND revision>${saved.revision}::bigint`;
        assert.equal(next.sha256, saved.sha256);
        assert.notDeepEqual(next.payload.wires, saved.payload.wires);
        const [pending] = await db`SELECT id FROM outbox_event WHERE event_type='edge.snapshot'
            AND aggregate_id=${node} AND published_at IS NULL`;
        assert(pending);
        await redis.send('DEL', [queue]);
        await until(
            async () => (await redis.send('GET', [version])) === next.revision,
            'committed DTU deletion did not recover'
        );
        assert.equal(await redis.send('GET', [delivered]), pending.id);
        assert.equal((await remove()).status, 200);
        await redis.send('LPOP', [queue]);
        await retry();
        assert.equal(await redis.send('GET', [version]), next.revision);
        assert.equal(Number(await redis.send('LLEN', [queue])), 1);
        const [count] = await db`SELECT count(*)::int AS n FROM edge_config_revision
            WHERE node_id=${node}`;
        assert.equal(count.n, 2, 'a superseded event or no-op delete created a new revision');
    } finally {
        await db`DELETE FROM outbox_event WHERE aggregate_id=${node} AND event_type='edge.snapshot'`;
        await db`DELETE FROM edge_node WHERE id IN (${node},${other})`;
        await redis.send('DEL', [
            queue,
            version,
            delivered,
            `iot:edge:config-generation:${node}`,
            `iot:edge:metadata:${node}`,
        ]);
    }
}

async function repairSnapshots(legacy: bigint) {
    const node = uuid(),
        serial = imei(),
        model = uuid(),
        link = uuid(),
        device = uuid();
    const deviceStatusKey = `iot:runtime:edge:${node}:device:${device}`;
    let socket: WebSocket | undefined;
    async function connect(applied: bigint) {
        socket?.close();
        const connection = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
        socket = connection;
        connection.binaryType = 'arraybuffer';
        let epoch = 0n,
            sequence = 0;
        const commits: { revision: bigint; digest: Buffer }[] = [];
        let heartbeatAck = 0n;
        const send = (tag: number, value: Buffer) =>
            connection.send(
                Buffer.concat([
                    field(1, 6),
                    field(2, bytes(uuid())),
                    field(3, bytes(node)),
                    field(4, bytes(platform)),
                    field(5, epoch),
                    field(6, Date.now()),
                    field(8, ++sequence),
                    field(tag, value),
                ])
            );
        connection.onopen = () =>
            send(
                20,
                Buffer.concat([
                    field(1, serial),
                    field(2, 'fixture'),
                    field(3, '0.3.70'),
                    field(8, applied),
                    field(23, 1),
                    field(37, 1),
                ])
            );
        connection.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                epoch = message.get(5) as bigint;
                send(26, Buffer.alloc(0));
            }
            if (message.has(25)) {
                const ack = decode(message.get(25) as Buffer);
                if (ack.has(6)) heartbeatAck = ack.get(6) as bigint;
            }
            if (message.has(32)) {
                const commit = decode(message.get(32) as Buffer);
                commits.push({
                    revision: commit.get(1) as bigint,
                    digest: commit.get(2) as Buffer,
                });
            }
        };
        async function heartbeat(revision: bigint, marker: number) {
            send(24, Buffer.concat([field(2, revision), field(5, marker), field(26, marker)]));
            // Wait for both gateway requeue and ordered projection, even if no config is sent.
            await until(
                async () =>
                    heartbeatAck === BigInt(marker) &&
                    (
                        await db`SELECT 1 FROM edge_node WHERE id=${node}
                AND status#>>'{outbox,records}'=${String(marker)}`
                    ).length > 0,
                'heartbeat was not acknowledged and projected'
            );
        }
        async function projectThrough(marker: string) {
            // This ordered frame does not overwrite activeVersion like a heartbeat would.
            send(
                27,
                field(
                    1,
                    Buffer.concat([field(1, bytes(device)), field(2, 'online'), field(3, marker)])
                )
            );
            await until(
                async () => (await redis.send('HGET', [deviceStatusKey, 'reason'])) === marker,
                'device status marker was not projected'
            );
        }
        await until(() => epoch > 0n, 'node did not connect');
        return { send, commits, heartbeat, projectThrough };
    }
    async function applied(revision: bigint) {
        await until(
            async () =>
                (
                    await db`SELECT 1 FROM edge_node WHERE id=${node}
            AND status#>>'{config,desiredVersion}'=${revision.toString()}
            AND status#>>'{config,activeVersion}'=${revision.toString()}
            AND status#>>'{config,state}'='applied'`
                ).length > 0,
            'configuration was not applied'
        );
    }
    async function configuration(revision: bigint) {
        const [row] = await db`SELECT node.status#>>'{config,desiredVersion}' AS desired,
            node.status#>>'{config,activeVersion}' AS active, node.status#>>'{config,state}' AS state,
            node.status#>>'{config,message}' AS message, rev.status AS receipt
            FROM edge_node node JOIN edge_config_revision rev ON rev.node_id=node.id
            WHERE node.id=${node} AND rev.revision=${revision.toString()}::bigint`;
        assert(row, 'known configuration revision is missing');
        return [row.desired, row.active, row.state, row.message, row.receipt];
    }
    try {
        const status = {
            config: {
                desiredVersion: Number(legacy),
                activeVersion: Number(legacy),
                state: 'applied',
            },
        };
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status,capability,status)
            VALUES(${node},${platform},${serial},'approved','{"deviceConfig":true}'::jsonb,${status}::jsonb)`;
        await redis.send('SET', [`iot:edge:auth:${serial}`, `${node}|approved`]);
        const bootstrap = await connect(0n);
        await until(() => bootstrap.commits.length > 0, 'empty snapshot not sent');
        const empty = bootstrap.commits[0];
        assert(empty.revision > legacy);
        const [before] = await db`SELECT sha256,item_count,payload FROM edge_config_revision
            WHERE node_id=${node} AND revision=${empty.revision.toString()}::bigint`;
        assert.equal(before.item_count, 0);
        assert.equal(before.sha256, empty.digest.toString('hex'));

        const reset = await connect(empty.revision);
        await reset.heartbeat(empty.revision, 11);
        await reset.heartbeat(0n, 12);
        await until(() => reset.commits.length > 0, 'heartbeat did not recover the empty config');
        assert.deepEqual(
            reset.commits,
            [empty],
            'unchanged heartbeat recovery created a new version'
        );

        // A fresh socket has no send cooldown. Complete capability projection
        // before creating the first device, then report loss of the local config.
        const firstDevice = await connect(empty.revision);
        await firstDevice.heartbeat(empty.revision, 8);
        assert.deepEqual(firstDevice.commits, []);
        const config = {
            storagePolicy: 'report',
            readInterval: 1,
            byteOrder: 'BIG_ENDIAN',
            registers: [
                {
                    id: uuid(),
                    name: 'pressure',
                    registerType: 'HOLDING_REGISTER',
                    dataType: 'UINT16',
                    address: 100,
                    quantity: 1,
                },
            ],
        };
        await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${model},'Modbus',${config}::jsonb,${admin})`;
        const endpoint = {
            transport: 'tcp',
            interface: 'lo',
            mode: 'TCP Client',
            ip: '127.0.0.1',
            port: 502,
        };
        await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,edge_node_id,created_by)
            VALUES(${link},${link},'Modbus',${endpoint}::jsonb,'enabled','edge',${node},${admin})`;
        const writer = uuid();
        await db.begin(async (tx) => {
            await tx`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
                VALUES(${device},${device},${link},${model},'{"device_code":"1","slave_id":1}'::jsonb,${admin})`;
            await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload,available_at)
                VALUES(${writer},'edge.snapshot','edge_node',${node},'sync',1,${{ actorId: admin }}::jsonb,now()+interval '1 hour')`;
        });
        await firstDevice.heartbeat(0n, 9);
        await until(() => firstDevice.commits.length > 0, 'heartbeat missed the first device');
        const original = firstDevice.commits[0];
        const initial = original.revision;
        assert(initial > empty.revision, 'first device replaced an empty revision in place');
        assert.notDeepEqual(original.digest, empty.digest);
        await db`UPDATE outbox_event SET available_at=now() WHERE id=${writer}`;
        await until(
            async () =>
                !!(await db`SELECT published_at FROM outbox_event WHERE id=${writer}`)[0]
                    ?.published_at,
            'delayed device event not acknowledged'
        );
        const [after] = await db`SELECT sha256,item_count,payload FROM edge_config_revision
            WHERE node_id=${node} AND revision=${empty.revision.toString()}::bigint`;
        assert.deepEqual(after, before, 'empty snapshot changed on recovery');
        // A version-only receipt from the empty configuration must not
        // acknowledge the first device, even after its writer event catches up.
        await firstDevice.heartbeat(empty.revision, 10);
        assert.deepEqual(await configuration(initial), [
            initial.toString(),
            empty.revision.toString(),
            'pending',
            '',
            'pending',
        ]);
        firstDevice.send(
            33,
            Buffer.concat([field(1, original.revision), field(2, original.digest)])
        );
        await applied(original.revision);
        const [oldSnapshot] = await db`SELECT payload->>'epoch' AS epoch FROM edge_config_revision
            WHERE node_id=${node} AND revision=${initial.toString()}::bigint`;
        await assert.rejects(
            db`INSERT INTO edge_config_revision (node_id,revision,sha256,item_count,payload)
                SELECT node_id,revision+1,sha256,item_count,payload FROM edge_config_revision
                WHERE node_id=${node} AND revision=${initial.toString()}::bigint`,
            /duplicate key/i
        );

        const restored = await connect(initial);
        await restored.heartbeat(initial, 13);
        await restored.heartbeat(0n, 14);
        await until(() => restored.commits.length > 0, 'device snapshot not restored');
        assert.deepEqual(restored.commits, [original], 'recovery rebuilt the device snapshot');
        restored.send(33, Buffer.concat([field(1, initial), field(2, original.digest)]));
        await applied(initial);

        const live = await connect(initial);
        await live.heartbeat(initial, 1);
        assert.deepEqual(live.commits, [], 'a current snapshot was replayed');
        // Simulate a committed writer change whose configuration notification was missed.
        await db`UPDATE device SET name=${`reconfigured ${device}`} WHERE id=${device}`;
        const [epoch] =
            await db`SELECT epoch::text AS epoch FROM edge_acquisition_epoch WHERE node_id=${node}`;
        assert(BigInt(epoch.epoch) > BigInt(oldSnapshot.epoch));
        await applied(initial);

        await live.heartbeat(initial, 2);
        await until(
            () => live.commits.length > 0,
            'heartbeat did not repair the stale applied snapshot'
        );
        const repaired = live.commits[0];
        assert(repaired.revision > initial, 'stale revision was replayed rather than replaced');
        assert.notDeepEqual(repaired.digest, original.digest);
        const badDigest = Buffer.from(repaired.digest);
        badDigest[0] ^= 1;
        live.send(33, Buffer.concat([field(1, repaired.revision), field(2, badDigest)]));
        await live.projectThrough('wrong digest');
        const pending = [
            repaired.revision.toString(),
            initial.toString(),
            'pending',
            '',
            'pending',
        ];
        assert.deepEqual(
            await configuration(repaired.revision),
            pending,
            'wrong digest changed configuration state'
        );

        live.send(33, Buffer.concat([field(1, repaired.revision + 1n), field(2, repaired.digest)]));
        await live.projectThrough('unknown revision');
        assert.deepEqual(
            await configuration(repaired.revision),
            pending,
            'unknown revision changed configuration state'
        );

        live.send(33, Buffer.concat([field(1, original.revision), field(2, original.digest)]));
        await live.projectThrough('delayed receipt while pending');
        assert.deepEqual(
            await configuration(repaired.revision),
            pending,
            'delayed receipt replaced the pending revision'
        );
        live.send(33, Buffer.concat([field(1, repaired.revision), field(2, repaired.digest)]));
        await applied(repaired.revision);
        live.send(33, Buffer.concat([field(1, original.revision), field(2, original.digest)]));
        await live.projectThrough('delayed receipt after newer apply');
        assert.deepEqual(await configuration(repaired.revision), [
            repaired.revision.toString(),
            repaired.revision.toString(),
            'applied',
            '',
            'applied',
        ]);

        const current = await connect(repaired.revision);
        await current.heartbeat(repaired.revision, 3);
        assert.deepEqual(current.commits, [], 'the repaired snapshot was replayed');

        await db`UPDATE device SET name=${`rejected ${device}`} WHERE id=${device}`;
        await current.heartbeat(repaired.revision, 4);
        await until(() => current.commits.length > 0, 'updated snapshot not sent');
        const rejected = current.commits[0];
        assert(rejected.revision > repaired.revision);
        current.send(
            34,
            Buffer.concat([field(1, rejected.revision), field(2, 'fixture'), field(3, 'rejected')])
        );
        await current.projectThrough('configuration rejected');
        const rejection = [
            rejected.revision.toString(),
            repaired.revision.toString(),
            'rejected',
            'fixture: rejected',
            'rejected',
        ];
        assert.deepEqual(await configuration(rejected.revision), rejection);
        const [rejectedEpoch] =
            await db`SELECT epoch::text AS epoch FROM edge_acquisition_epoch WHERE node_id=${node}`;

        const retry = await connect(repaired.revision);
        await retry.heartbeat(repaired.revision, 5);
        assert.deepEqual(
            retry.commits,
            [],
            'a rejected configuration was retried in the same epoch'
        );
        assert.deepEqual(
            await configuration(rejected.revision),
            rejection,
            'same-epoch rejection was superseded'
        );

        await db`UPDATE device SET name=${`recovered ${device}`} WHERE id=${device}`;
        const [recoveryEpoch] =
            await db`SELECT epoch::text AS epoch FROM edge_acquisition_epoch WHERE node_id=${node}`;
        assert(BigInt(recoveryEpoch.epoch) > BigInt(rejectedEpoch.epoch));
        await retry.heartbeat(repaired.revision, 6);
        await until(
            () => retry.commits.length > 0,
            'new epoch did not supersede a rejected snapshot'
        );
        const recovered = retry.commits[0];
        assert(
            recovered.revision > rejected.revision,
            'the rejected revision was replayed rather than replaced'
        );
        // A 0.3.70 node can still confirm the current revision with a version-only heartbeat.
        await retry.heartbeat(recovered.revision, 7);
        await until(
            async () => (await configuration(recovered.revision))[4] === 'applied',
            'legacy heartbeat did not complete the revision'
        );
        await applied(recovered.revision);
        const revisions =
            await db`SELECT revision::text, sha256, payload->>'epoch' AS epoch, created_by, status
            FROM edge_config_revision r WHERE node_id=${node} AND item_count>0 ORDER BY r.revision`;
        assert.deepEqual(
            revisions.map((row) => [
                row.revision,
                row.sha256,
                row.epoch,
                row.created_by,
                row.status,
            ]),
            [
                [
                    initial.toString(),
                    original.digest.toString('hex'),
                    oldSnapshot.epoch,
                    null,
                    'applied',
                ],
                [
                    repaired.revision.toString(),
                    repaired.digest.toString('hex'),
                    epoch.epoch,
                    null,
                    'applied',
                ],
                [
                    rejected.revision.toString(),
                    rejected.digest.toString('hex'),
                    rejectedEpoch.epoch,
                    null,
                    'rejected',
                ],
                [
                    recovered.revision.toString(),
                    recovered.digest.toString('hex'),
                    recoveryEpoch.epoch,
                    null,
                    'applied',
                ],
            ]
        );
    } finally {
        socket?.close();
        await redis.send('DEL', [
            `iot:edge:auth:${serial}`,
            `iot:edge:config:${node}`,
            `iot:edge:config-revision:${node}`,
            `iot:edge:config-delivery:${node}`,
            `iot:edge:config-generation:${node}`,
            `iot:edge:metadata:${node}`,
            deviceStatusKey,
        ]);
        await db`DELETE FROM device WHERE id=${device}`;
        await db`DELETE FROM link WHERE id=${link}`;
        await db`DELETE FROM protocol_config WHERE id=${model}`;
        await db`DELETE FROM outbox_event WHERE aggregate_id=${node} AND event_type='edge.snapshot'`;
        await db`DELETE FROM edge_config_revision WHERE node_id=${node}`;
        await db`DELETE FROM edge_node WHERE id=${node}`;
    }
}

async function projectorFeed() {
    const streams = (await redis.send('SMEMBERS', ['iot:v3:edge:projector:streams'])) as string[];
    const stream = streams.find((name) => /^iot:v3:edge:projector:[\da-f-]{36}:\d+$/.test(name));
    assert(stream);
    const [instance, worker] = stream.split(':').slice(-2);
    const entries: string[] = [];
    function add(
        id: string,
        epoch: number,
        sequence: number,
        ms: number,
        tag: number,
        payload: Buffer
    ) {
        const wire = Buffer.concat([
            field(1, 6),
            field(2, bytes(uuid())),
            field(3, bytes(id)),
            field(4, bytes(platform)),
            field(5, epoch),
            field(6, Date.now()),
            field(8, sequence),
            field(tag, payload),
        ]);
        entries.push(wire.toString('hex'), String(ms));
    }
    async function flush() {
        const last = String(
            await redis.send('EVAL', [
                `local id
            for i=1,#ARGV,2 do
                local wire=ARGV[i]:gsub('..',function(pair) return string.char(tonumber(pair,16)) end)
                id=redis.call('XADD',KEYS[1],'*','kind','ingress','wire',wire,'received_at_ms',ARGV[i+1])
            end
            redis.call('PUBLISH',KEYS[2],id)
            return id`,
                '2',
                stream,
                sharedChannel(redisUrl, `consumer:input:${stream}`),
                ...entries,
            ])
        );
        entries.length = 0;
        await until(
            async () =>
                Number(
                    await redis.send('EVAL', [
                        "return #redis.call('XRANGE',KEYS[1],ARGV[1],ARGV[1])",
                        '1',
                        stream,
                        last,
                    ])
                ) === 0,
            'projector did not acknowledge the ingress batch'
        );
    }
    return { add, flush, instance, worker };
}

async function recoverCapability() {
    const { add, flush, instance, worker } = await projectorFeed();
    const node = uuid();
    const event = uuid();
    const session = `iot:edge:session:${node}`;
    const queue = `iot:edge:config:${node}`;
    const version = `iot:edge:config-revision:${node}`;
    const delivered = `iot:edge:config-delivery:${node}`;
    const received = Date.now();
    const frames = () =>
        redis.send('EVAL', [
            `local frames=redis.call('LRANGE',KEYS[1],0,-1)
         for i,wire in ipairs(frames) do frames[i]=redis.sha1hex(wire) end
         return frames`,
            '1',
            queue,
        ]) as Promise<string[]>;
    const published = async (id: string) =>
        !!(await db`SELECT published_at FROM outbox_event WHERE id=${id}`)[0]?.published_at;
    const requests = () => db`SELECT id,attempts,last_error,published_at FROM outbox_event
        WHERE event_type='edge.snapshot' AND aggregate_id=${node} AND id<>${event}`;
    async function report(epoch: number) {
        await redis.send('SET', [session, `${epoch}|${worker}|${instance}`, 'EX', '60']);
        add(node, epoch, 2, received + epoch, 26, Buffer.alloc(0));
        await flush();
    }
    try {
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status,capability)
            VALUES(${node},${platform},${imei()},'approved','{"deviceConfig":true}'::jsonb)`;
        await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload)
            VALUES(${event},'edge.snapshot','edge_node',${node},'sync',1,${{ actorId: admin }}::jsonb)`;
        await until(() => published(event), 'empty snapshot not published');
        const original = await frames();
        assert.equal(original.length, 2);
        const revision = await redis.send('GET', [version]);
        assert(revision);

        // A wrong-type queue fails delivery after the report and event commit.
        // Both Stream redelivery and an explicit duplicate must leave just one request.
        await redis.send('SET', [queue, 'blocked']);
        await report(41);
        await report(41);
        await until(
            async () => (await requests()).some((row) => row.attempts > 0 && row.last_error),
            'failed report did not reach outbox recovery'
        );
        const pending = await requests();
        assert.equal(pending.length, 1, 'one report produced multiple retries');
        assert.equal(pending[0].published_at, null);
        assert.equal(await redis.send('GET', [queue]), 'blocked');
        const first = pending[0].id;
        await redis.send('DEL', [queue]);
        await until(() => published(first), 'report recovery was not delivered');
        assert.equal(await redis.send('GET', [delivered]), first);
        assert.deepEqual(await frames(), original, 'replay regenerated empty frames');

        // A new connection must restart from ConfigBegin. A late retry of the
        // previous connection must leave only this connection's ConfigCommit.
        await redis.send('LPOP', [queue]);
        await report(42);
        const second = await redis.send('GET', [delivered]);
        assert(second && second !== first && second !== event);
        assert.equal((await requests()).length, 2);
        assert.equal(await redis.send('GET', [version]), revision);
        assert.deepEqual(await frames(), original);
        await redis.send('LPOP', [queue]);
        await db`UPDATE outbox_event SET published_at=NULL,available_at=now() WHERE id=${first}`;
        await until(() => published(first), 'old request was not retired');
        assert.equal(await redis.send('GET', [delivered]), second);
        assert.deepEqual(await frames(), original.slice(1), 'old replay rewound a partial drain');
        await report(42);
        assert.deepEqual(await frames(), original.slice(1), 'duplicate report restarted delivery');
        assert.equal((await requests()).length, 2);

        // Pruning delivery receipts must not lose the immutable empty revision.
        await db`DELETE FROM outbox_event WHERE aggregate_id=${node} AND event_type='edge.snapshot'`;
        await assert.rejects(
            db`UPDATE edge_config_revision SET payload=NULL WHERE node_id=${node}`,
            /not-null constraint/i
        );
        await report(43);
        assert.equal(await redis.send('GET', [version]), revision);
        assert.deepEqual(await frames(), original);
    } finally {
        await db`DELETE FROM outbox_event WHERE aggregate_id=${node} AND event_type='edge.snapshot'`;
        await db`DELETE FROM edge_node WHERE id=${node}`;
        await redis.send('DEL', [
            session,
            queue,
            version,
            delivered,
            `iot:edge:config-generation:${node}`,
            `iot:edge:metadata:${node}`,
        ]);
    }
}

// Replay an old batch on one live projector. A conflicting Peer prevents the
// VPN write until released, without breaking the node or the next report.
async function replayBacklog() {
    const node = uuid(),
        other = uuid(),
        serial = imei(),
        second = imei();
    const network = '00000000-0000-7000-8000-000000000004';
    const key = crypto.getRandomValues(Buffer.alloc(32)).toString('base64');
    const session = `iot:edge:session:${node}`;
    const { add, flush, instance, worker } = await projectorFeed();
    const received = Date.UTC(2024, 0, 31, 23, 59, 59);
    const vpn = field(6, Buffer.concat([field(1, 1), field(4, key)]));
    const stable = [
        field(1, Buffer.concat([field(1, 'eth0'), field(4, 1)])),
        field(2, Buffer.concat([field(1, '/dev/ttyS0'), field(4, 1)])),
        field(
            5,
            Buffer.concat([
                field(1, 'lan'),
                field(2, 1),
                field(3, 'br-lan'),
                field(4, 1),
                field(5, 1),
            ])
        ),
        vpn,
    ];
    const changing = [
        field(
            1,
            Buffer.concat([
                field(1, 'eth1'),
                field(2, 'LAN'),
                field(3, Buffer.from('0123456789ab', 'hex')),
                field(6, '192.168.3.1'),
                field(7, 24),
                field(8, '192.168.3.2'),
                field(9, 'port1'),
                field(9, 'port2'),
            ])
        ),
        field(2, Buffer.concat([field(1, '/dev/ttyS1'), field(3, 1)])),
        field(
            5,
            Buffer.concat([
                field(1, 'wan'),
                field(2, 1),
                field(6, 'eth1'),
                field(7, '10.0.0.2'),
                field(8, 24),
                field(9, '10.0.0.1'),
                field(10, 0),
            ])
        ),
    ];
    const obsolete = [
        // Same key as the retained network: removing this interface must not touch it.
        field(1, field(1, 'lan')),
        field(1, field(1, 'eth2')),
        field(2, field(1, '/dev/ttyS2')),
        field(5, field(1, 'guest')),
    ];
    const report = Buffer.concat([...stable, ...changing, ...obsolete]);
    const heartbeat = Buffer.concat([
        field(5, 42),
        field(24, Buffer.concat([field(1, 200), field(2, 300), field(3, 1000), field(4, 1)])),
    ]);
    async function inventory() {
        const [row] = await db`SELECT n.capability,n.updated_at::text AS updated,
            jsonb_object_agg(r.resource_key,to_jsonb(r) || jsonb_build_object('version',r.xmin::text))
                FILTER (WHERE r.kind='interface') AS interfaces,
            jsonb_object_agg(r.resource_key,to_jsonb(r) || jsonb_build_object('version',r.xmin::text))
                FILTER (WHERE r.kind='network') AS networks,
            jsonb_object_agg(r.resource_key,to_jsonb(r) || jsonb_build_object('version',r.xmin::text))
                FILTER (WHERE r.kind='serial') AS serials
            FROM edge_node n LEFT JOIN edge_node_resource r ON r.node_id=n.id
            WHERE n.id=${node} GROUP BY n.id`;
        return row;
    }
    async function events() {
        const [row] = await db`SELECT
            count(*) FILTER (WHERE event_type='edge-capability')::int AS vpn,
            count(*) FILTER (WHERE event_type='query.changed' AND aggregate_type='edge')::int AS refresh
            FROM outbox_event WHERE aggregate_id=${node}`;
        return row;
    }
    try {
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES
            (${node},${platform},${serial},'approved'),(${other},${platform},${second},'approved')`;
        const subnet = 100 + Math.floor(Math.random() * 150);
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,public_key,assigned_ipv4,status) VALUES
            (${node},${network},'edge',${node},'retry target','',${`100.96.${subnet}.240`}::inet,'pending'),
            (${other},${network},'edge',${other},'key holder',${key},${`100.96.${subnet}.241`}::inet,'revoked')`;
        await redis.send('SET', [session, `22|${worker}|${instance}`, 'EX', '60']);
        add(node, 0, 1, received - 10, 20, Buffer.concat([field(1, serial), field(2, 'current')]));
        add(node, 22, 3, received, 26, report);
        add(node, 22, 2, received, 26, Buffer.alloc(0));
        add(node, 22, 4, received + 1, 24, heartbeat);
        add(node, 22, 1, received - 1, 24, field(5, 1));
        add(node, 0, 1, received - 20, 20, Buffer.concat([field(1, serial), field(2, 'obsolete')]));
        add(node, 21, 5, received + 2, 26, Buffer.alloc(0));
        add(node, 21, 6, received + 3, 24, field(5, 2));
        add(
            other,
            0,
            1,
            received + 4,
            20,
            Buffer.concat([field(1, second), field(2, 'following')])
        );
        await flush();
        await until(
            async () =>
                (
                    await db`SELECT 1 FROM outbox_event WHERE aggregate_id=${node}
            AND event_type='edge-capability' AND attempts>0 AND published_at IS NULL AND last_error IS NOT NULL`
                ).length > 0,
            'VPN failure did not reach independent retry'
        );
        const [snapshot] = await db`SELECT n.model,n.last_seen_at,n.status,b.address_mode,b.ipv4
            FROM edge_node n JOIN edge_node_resource b ON b.node_id=n.id
            WHERE n.id=${node} AND b.kind='network' AND b.resource_key='lan'`;
        assert.equal(snapshot.model, 'current');
        assert.equal(snapshot.last_seen_at.getTime(), received + 1);
        assert.equal(snapshot.status.outbox.records, 42);
        assert.equal(snapshot.status.tcpTraffic.day, '2024-01-31');
        assert.equal(snapshot.status.tcpTraffic.month, '2024-01');
        assert.equal(snapshot.address_mode, 'dhcp');
        assert.equal(snapshot.ipv4, null);
        const [following] = await db`SELECT last_seen_at FROM edge_node WHERE id=${other}`;
        assert.equal(following.last_seen_at.getTime(), received + 4);
        await until(
            async () =>
                (
                    await db`SELECT 1 FROM outbox_event WHERE aggregate_id=${node}
            AND event_type='query.changed' AND aggregate_type='edge' AND published_at IS NULL`
                ).length === 0,
            'initial inventory refresh was not published'
        );
        const initial = await inventory();
        const initialEvents = await events();
        assert.equal(initialEvents.vpn, 1);
        assert(initialEvents.refresh > 0);
        assert.equal(initial.interfaces.lan.address_mode, null);
        assert.equal(initial.networks.lan.address_mode, 'dhcp');
        assert.equal(initial.interfaces.eth1.mac, '01:23:45:67:89:ab');
        assert.deepEqual(initial.interfaces.eth1.bridge_ports, ['port1', 'port2']);
        assert.equal(initial.networks.wan.dhcp_server, false);
        // New sequence, same keys in a different order. Neither an equal sequence
        // nor a lower one with a newer receive time can replace the new cursor.
        add(node, 22, 6, received + 5, 26, Buffer.concat([...obsolete, ...changing, ...stable]));
        add(node, 22, 6, received + 5, 26, Buffer.alloc(0));
        add(node, 22, 5, received + 6, 26, Buffer.alloc(0));
        await flush();
        const repeated = await inventory();
        assert.deepEqual(repeated.capability, {
            ...initial.capability,
            reportReceivedAtMs: received + 5,
            reportSequence: '6',
        });
        assert.equal(repeated.updated, initial.updated);
        assert.deepEqual(repeated.interfaces, initial.interfaces);
        assert.deepEqual(repeated.networks, initial.networks);
        assert.deepEqual(repeated.serials, initial.serials);
        assert.deepEqual(await events(), initialEvents, 'cursor-only replay generated events');
        await db`DELETE FROM vpn_peer WHERE id=${other}`;
        await until(
            async () =>
                (
                    await db`SELECT 1 FROM vpn_peer p JOIN outbox_event e ON e.aggregate_id=p.id::text
            WHERE p.id=${node} AND p.public_key=${key} AND p.status='active'
            AND e.event_type='edge-capability' AND e.published_at IS NOT NULL AND e.attempts>=2`
                ).length > 0,
            'VPN did not recover independently after the conflicting key was released'
        );
        const revised = Buffer.concat([
            ...stable,
            field(1, Buffer.concat([field(1, 'eth1'), field(7, 33)])),
            field(2, Buffer.concat([field(1, '/dev/ttyS1'), field(4, 1)])),
            field(5, Buffer.concat([field(1, 'wan'), field(2, 1), field(8, 33)])),
        ]);
        add(node, 22, 7, received + 5, 26, revised);
        await flush();
        const delta = await inventory();
        assert.equal(delta.capability.reportSequence, '7');
        assert.deepEqual(delta.interfaces.eth0, initial.interfaces.eth0);
        assert.deepEqual(delta.networks.lan, initial.networks.lan);
        assert.deepEqual(delta.serials['/dev/ttyS0'], initial.serials['/dev/ttyS0']);
        assert.equal(delta.interfaces.lan, undefined);
        assert.equal(delta.interfaces.eth2, undefined);
        assert.equal(delta.networks.guest, undefined);
        assert.equal(delta.serials['/dev/ttyS2'], undefined);
        assert.equal(delta.interfaces.eth1.mac, null);
        assert.equal(delta.networks.wan.dhcp_server, null);
        for (const row of [delta.interfaces.eth1, delta.networks.wan]) {
            assert.equal(row.ipv4, null);
            assert.equal(row.prefix_length, null);
            assert.equal(row.gateway, null);
            assert.deepEqual(row.bridge_ports, []);
        }
        assert.equal(delta.serials['/dev/ttyS1'].available, false);
        assert.equal(delta.serials['/dev/ttyS1'].rs485, true);
        assert.equal((await events()).vpn, 2, 'a network change must reconcile VPN routes');
        add(node, 22, 8, received + 7, 26, Buffer.concat([revised, field(4, 1)]));
        await flush();
        assert.equal((await inventory()).capability.terminal, true);
        assert.equal((await events()).vpn, 2, 'terminal capability does not change VPN routes');
        const withInterface = Buffer.concat([revised, field(4, 1), field(1, field(1, 'lan'))]);
        add(node, 22, 9, received + 7, 26, withInterface);
        await flush();
        const interfaceOnly = await inventory();
        assert.equal(interfaceOnly.interfaces.lan.address_mode, null);
        assert.deepEqual(interfaceOnly.networks, delta.networks);
        assert.equal((await events()).vpn, 2, 'interface changes do not change VPN routes');

        await redis.send('SET', [session, `23|${worker}|${instance}`, 'EX', '60']);
        add(node, 23, 1, received + 8, 26, withInterface);
        await flush();
        assert.equal((await inventory()).capability.reportEpoch, '23');
        assert.equal((await events()).vpn, 3, 'reconnect must reissue unchanged VPN capability');
        add(node, 23, 2, received + 9, 26, vpn);
        add(node, 23, 3, received + 10, 26, vpn);
        await flush();
        const cleared = await inventory();
        assert.equal(cleared.interfaces, null);
        assert.equal(cleared.networks, null);
        assert.equal(cleared.serials, null);
        assert.equal((await events()).vpn, 4, 'network removal must reconcile VPN exactly once');
        console.log(
            'PASS delayed and repeated snapshots, inventory deltas, independent VPN retry and reconnect'
        );
    } finally {
        await redis.send('DEL', [session, `iot:edge:auth:${serial}`, `iot:edge:auth:${second}`]);
        await db`DELETE FROM edge_node WHERE id IN (${node},${other})`;
    }
}

try {
    const revision = BigInt(Date.now());
    await reconnect(0n, revision, true);
    await reconnect(revision, revision, false);
    await reconnect(revision + 1n, revision, false);
    await reconnect(0n, revision, false, false);
    await recoverCommittedSnapshot();
    await repairSnapshots(revision);
    await recoverCapability();
    await replayBacklog();
    console.log(
        'PASS configuration receipts, heartbeat fallback and epoch repair for applied and rejected snapshots'
    );
} finally {
    await db.close();
    redis.close();
}
