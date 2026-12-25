// Real WebSocket probes against the disposable fixture; no firmware is changed.
import assert from 'node:assert/strict';
import WebSocket from 'ws'; // Bun's built-in client exposes native Ping and allows disabling auto-Pong.
import {
    bytes,
    connectProbe,
    decode,
    field,
    platform,
    seedNode,
    within,
} from '../../fixtures/edge/session-probe.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const deadlinesKey = 'iot:edge:session-deadlines';
const heartbeatTimeoutMs = 8000;
const seed = () => seedNode(db);
type Probe = ReturnType<typeof connectProbe>;
const probes: Probe[] = [];

async function online(node: string, token: string) {
    const response = await fetch(`${apiBase}/v1/edge-nodes/${node}`, {
        headers: { Authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(3000),
    });
    assert.equal(response.status, 200);
    return (await response.json()).data.status.online;
}

async function expectPresence(
    stream: SnapshotSubscription,
    node: string,
    online: boolean,
    initial = false
) {
    const pending = new Set(['nodes', 'detail', 'io']);
    const end = performance.now() + 2000;
    while (pending.size) {
        const remaining = end - performance.now();
        const missing = `missing online=${online} for ${[...pending]}`;
        assert(remaining > 0, missing);
        const event = await within(stream.next(), remaining, missing);
        assert.notEqual(event.event, 'error', event.data);
        if (!pending.has(event.event)) continue;
        const { data, delta } = JSON.parse(event.data);
        if (event.event === 'nodes') {
            const rows = initial ? data : delta.upsert;
            const row = rows.find((item: { id: string }) => item.id === node);
            if (row?.status.online === online) pending.delete(event.event);
        } else if (event.event === 'detail') {
            assert.equal(data.id, node);
            if (data.status.online === online) pending.delete(event.event);
        } else if (data.online === online) {
            if (!online) assert.equal(data.current, false);
            pending.delete(event.event);
        }
    }
}

async function enrollmentChange() {
    const identity = await seed();
    await db`UPDATE edge_node SET enrollment_status='pending' WHERE id=${identity.node}`;
    const obsolete = connectProbe(identity, true, 6, [field(33, 'error')]);
    probes.push(obsolete);
    await obsolete.expectOpen(obsolete.pending, 'waiting for original enrollment', 4000);
    await obsolete.heartbeat(10n);
    await db.begin(async (tx) => {
        await tx`LOCK TABLE edge_node IN ACCESS EXCLUSIVE MODE`;
        await obsolete.heartbeat(12n);
    });
    const probe = connectProbe(identity, true);
    probes.push(probe);
    await probe.expectOpen(probe.pending, 'waiting for pending enrollment', 4000);
    await probe.expectOpen(
        Promise.all([probe.thirdPing, Bun.sleep(heartbeatTimeoutMs + 300)]),
        'pending connection was incorrectly subject to the formal heartbeat deadline',
        heartbeatTimeoutMs + 2000
    );
    assert.equal(probe.acknowledged, false);
    assert.equal(await redis.send('GET', [probe.sessionKey]), null, 'pending node claimed a lease');
    const authorization = `Bearer ${await issueAccessToken(db)}`;
    const url = `${apiBase}/v1/edge-nodes/${identity.node}`;
    const response = await fetch(`${url}/enrollment`, {
        method: 'PUT',
        headers: {
            Authorization: authorization,
            'Content-Type': 'application/json',
        },
        body: JSON.stringify({ status: 'approved' }),
        signal: AbortSignal.timeout(5000),
    });
    assert.equal((await response.json()).code, 0);
    // Neither peer sends an application frame to trigger the approval.
    await probe.expectOpen(probe.helloAck, 'approval did not reach the pending connection', 4000);
    await lease(probe);
    const detail = await fetch(url, {
        headers: { Authorization: authorization },
        signal: AbortSignal.timeout(5000),
    });
    assert.equal((await detail.json()).data.status.online, true, 'online waited for a heartbeat');
    await within(obsolete.closed, 4000, 'superseded Hello waited for approval indefinitely');
    assert.ifError(obsolete.failure);
    assert.equal(obsolete.acknowledged, false, 'approval revived the old Hello');
    await probe.heartbeat(14n);
}

async function removeEnrollment() {
    const identity = await seed();
    await db`UPDATE edge_node SET enrollment_status='pending' WHERE id=${identity.node}`;
    const probe = connectProbe(identity, true);
    probes.push(probe);
    await probe.expectOpen(probe.pending, 'waiting for enrollment before removal', 4000);
    const response = await fetch(`${apiBase}/v1/edge-nodes/${identity.node}`, {
        method: 'DELETE',
        headers: { Authorization: `Bearer ${await issueAccessToken(db)}` },
        signal: AbortSignal.timeout(5000),
    });
    assert.equal((await response.json()).code, 0);
    const close = await within(probe.closed, 4000, 'removed registration stayed connected');
    assert.ifError(probe.failure);
    assert.equal(close.reason, 'registration removed');
    assert.equal(probe.acknowledged, false);
    assert.equal(await redis.send('GET', [probe.sessionKey]), null);
}

async function blockedTaskClaim(disconnect: boolean) {
    const identity = await seed();
    const { node } = identity;
    const task = crypto.randomUUID();
    const queue = `iot:edge:egress:${node}`;
    await db`INSERT INTO edge_task(id,node_id,task_type,status,request,created_by)
        VALUES(${task},${node},'network','pending','{}',${ADMIN_USER_ID})`;
    const request = field(60, field(1, bytes(task)));
    await redis.send('EVAL', [
        `local wire=ARGV[1]:gsub('..',function(pair) return string.char(tonumber(pair,16)) end)
         return redis.call('RPUSH',KEYS[1],wire)`,
        '1',
        queue,
        request.toString('hex'),
    ]);
    const delivered: Buffer[] = [];
    let stream: SnapshotSubscription | undefined;
    const token = await issueAccessToken(db);
    try {
        if (disconnect) {
            await redis.send('SET', [
                `iot:edge:session:${node}`,
                `1|0|${crypto.randomUUID()}`,
                'EX',
                '930',
            ]);
            assert.equal(await online(node, token), false, 'a stale lease revived a dead socket');
            stream = await openSnapshotSubscription(
                `/v1/edge-nodes/events?nodeId=${node}&io=true`,
                token
            );
            await expectPresence(stream, node, false, true);
        }
        await db.begin(async (tx) => {
            await tx`SELECT id FROM edge_task WHERE id=${task} FOR UPDATE`;
            const probe = connectProbe(identity, true);
            probes.push(probe);
            probe.socket.on('message', (data: ArrayBuffer) => {
                const frame = decode(Buffer.from(data));
                if (frame.has(60)) delivered.push(decode(frame.get(60) as Buffer).get(1) as Buffer);
            });
            await probe.expectOpen(probe.helloAck, 'Hello blocked behind pending task', 4000);
            await until(
                async () =>
                    (
                        await tx`SELECT 1 FROM pg_locks WHERE NOT granted
                        AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`
                    ).length > 0,
                'gateway never reached the task claim',
                4000
            );
            if (stream) await expectPresence(stream, node, true);
            await probe.heartbeat(22n);
            assert.deepEqual(delivered, [], 'gateway sent without a claim');
            if (stream) {
                probe.socket.terminate();
                await Promise.all([
                    within(probe.closed, 1000, 'probe did not terminate its socket'),
                    until(
                        async () => !(await redis.get(probe.sessionKey)),
                        'disconnect failed to release the current lease before draining',
                        1500
                    ),
                    expectPresence(stream, node, false),
                ]);
                assert.equal(
                    await online(node, token),
                    false,
                    'offline waited for a task row lock'
                );
            }
        });
        if (!disconnect) {
            await until(() => delivered.length > 0, 'claim release missed queued task', 4000);
            assert.deepEqual(delivered, [bytes(task)]);
        }
    } finally {
        await stream?.close();
        await redis.send('DEL', [queue]);
        await db`DELETE FROM edge_task WHERE id=${task}`;
    }
}

async function configurationExpiry() {
    const node = await seed();
    // An approved, pre-snapshot installation whose node lost its local config.
    await db`UPDATE edge_node SET capability='{"deviceConfig":true}',
        status='{"config":{"desiredVersion":1,"activeVersion":1,"state":"applied"}}'
        WHERE id=${node.node}`;
    const probe = connectProbe(node, true, 6, [field(23, 1)]);
    probes.push(probe);
    const commits: Buffer[] = [];
    probe.socket.on('message', (data: ArrayBuffer) => {
        const frame = decode(Buffer.from(data));
        if (frame.has(32)) commits.push(frame.get(32) as Buffer);
    });
    await probe.expectOpen(probe.helloAck, 'waiting for configuration HelloAck', 4000);
    probe.send(26, Buffer.alloc(0));
    await until(() => commits.length === 1, 'missing initial configuration', 4000);
    const commit = decode(commits[0]);
    const revision = commit.get(1) as bigint;
    const digest = Buffer.from(commit.get(2) as Buffer);
    digest[0] ^= 1;
    probe.send(33, Buffer.concat([field(1, revision), field(2, digest)]));
    // No further node traffic: only the unacknowledged commit's own deadline can recover it.
    await until(() => commits.length === 2, 'wrong digest cancelled configuration recovery', 4500);
    assert.deepEqual(commits[1], commits[0], 'deadline created a different snapshot');
    probe.send(33, commits[1]);
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_config_revision WHERE node_id=${node.node}
                AND revision=${revision.toString()}::bigint AND status='applied'`
            ).length === 1,
        'a matching acknowledgement did not settle the retry',
        4000
    );
    // A native Ping depends on socket activity, not on the 1500ms configuration
    // deadline. Cross that deadline without node traffic, then check this session.
    await Bun.sleep(1800);
    await probe.heartbeat(15n, revision);
    assert.equal(commits.length, 2, 'confirmed configuration was replayed');
}

async function takeoverDuringReceipt(reject: boolean) {
    const identity = await seed();
    const { node } = identity;
    await db`UPDATE edge_node SET capability='{"deviceConfig":true}',
        status='{"config":{"desiredVersion":1,"activeVersion":1,"state":"applied"}}'
        WHERE id=${node}`;
    const retiring = connectProbe(identity, true, 6, [field(23, 1)]);
    probes.push(retiring);
    const sent = Promise.withResolvers<Buffer>();
    retiring.socket.on('message', (data: ArrayBuffer) => {
        const frame = decode(Buffer.from(data));
        if (frame.has(32)) sent.resolve(frame.get(32) as Buffer);
    });
    await retiring.expectOpen(retiring.helloAck, 'missing retiring HelloAck', 4000);
    retiring.send(26, Buffer.alloc(0));
    const commit = await retiring.expectOpen(sent.promise, 'missing retiring snapshot', 4000);
    const revision = decode(commit).get(1) as bigint;
    const successor = await db.begin(async (tx) => {
        await tx`SELECT id FROM edge_node WHERE id=${node} FOR UPDATE`;
        const next = connectProbe(identity, true, 6, [field(23, 1), field(33, 'warn')]);
        probes.push(next);
        await until(
            async () =>
                (
                    await tx`SELECT 1 FROM pg_locks WHERE NOT granted
                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`
                ).length > 0,
            'successor did not reach the locked node'
        );
        // Redis still names the original session. Queue its receipt behind the new Hello.
        retiring.send(reject ? 34 : 33, reject ? field(1, revision) : commit);
        await until(
            async () =>
                (
                    await tx`SELECT 1 FROM pg_locks WHERE NOT granted AND EXISTS (
                    SELECT 1 FROM unnest(pg_blocking_pids(pid)) AS blocker
                    WHERE pg_backend_pid() = ANY(pg_blocking_pids(blocker)))`
                ).length > 0,
            'receipt was not serialized with the pending takeover'
        );
        return next;
    });
    await successor.expectOpen(successor.helloAck, 'takeover HelloAck missing', 4000);
    await within(retiring.closed, 4000, 'old owner did not retire');
    const [row] = await db`SELECT r.status, n.status#>>'{config,state}' AS state,
        n.status#>>'{log,level}' AS level FROM edge_node n JOIN edge_config_revision r
        ON n.id=r.node_id WHERE n.id=${node} AND r.revision=${revision.toString()}::bigint`;
    assert.deepEqual(row, { status: 'pending', state: 'pending', level: 'warn' });
}

async function lease(probe: Probe) {
    const [owner, ttl, score] = await Promise.all([
        redis.send('GET', [probe.sessionKey]),
        redis.send('PTTL', [probe.sessionKey]),
        redis.send('ZSCORE', [deadlinesKey, probe.sessionKey]),
    ]);
    assert.equal(typeof owner, 'string', 'routing lease is absent');
    assert(
        Number(ttl) > 900_000 && Number(ttl) <= 930_000,
        `expected a bounded 930s routing lease, got ${ttl}ms`
    );
    assert(score !== null && Number.isFinite(Number(score)), 'routing deadline is absent');
    return { owner, deadline: Number(score) };
}

async function vpnExpiry() {
    const identity = await seed();
    const { node } = identity;
    const key = crypto.getRandomValues(Buffer.alloc(32)).toString('base64');
    const network = '00000000-0000-7000-8000-000000000004';
    await db`UPDATE edge_node SET approved_by=${ADMIN_USER_ID},approved_at=NOW() WHERE id=${node}`;
    await db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,public_key,assigned_ipv4,status)
        VALUES(${node},${network},'edge',${node},'VPN deadline',${key},'100.96.0.20'::inet,'active')`;
    const probe = connectProbe(identity, true);
    probes.push(probe);
    try {
        type Request = { id: Buffer; version: bigint };
        const initial = Promise.withResolvers<Request>();
        const retry = Promise.withResolvers<Request>();
        let received = 0;
        probe.socket.on('message', (data: ArrayBuffer) => {
            const message = decode(Buffer.from(data));
            if (!message.has(84)) return;
            const request = decode(message.get(84) as Buffer);
            const next = ++received === 1 ? initial : retry;
            next.resolve({ id: request.get(1) as Buffer, version: request.get(2) as bigint });
        });
        const acknowledge = ({ id, version }: Request) =>
            probe.send(85, Buffer.concat([field(1, id), field(2, version), field(3, 1)]));
        await probe.expectOpen(probe.helloAck, 'waiting for VPN HelloAck', 4000);
        probe.send(26, field(6, Buffer.concat([field(1, 1), field(4, key)])));
        const first = await probe.expectOpen(initial.promise, 'waiting for VPN task', 4000);
        // A matching ID alone cannot settle the task or disarm its timer.
        // No application heartbeat, capability replay or API call follows.
        acknowledge({ ...first, version: first.version + 1n });
        const next = await probe.expectOpen(retry.promise, 'waiting for VPN expiry retry', 4000);
        assert.notDeepEqual(next.id, first.id);
        assert.equal(next.version, first.version + 1n);
        acknowledge(first);
        acknowledge(next);
        await until(
            async () => {
                const rows = await db`SELECT status,result->>'errorCode' AS error,
                request->>'enabled' AS enabled FROM edge_task
                WHERE task_type='vpn' AND node_id=${node}
                ORDER BY (request->>'configVersion')::bigint`;
                return (
                    rows.length === 2 &&
                    rows[0].status === 'failed' &&
                    rows[0].error === 'timeout' &&
                    rows[0].enabled === rows[1].enabled &&
                    rows[1].status === 'succeeded'
                );
            },
            'late VPN receipt displaced the retry or the timed-out task',
            4000
        );
        assert.equal(received, 2);
    } finally {
        probe.socket.terminate();
        await probe.closed;
        await db`DELETE FROM edge_node WHERE id=${node}`;
    }
}

async function verifySilentPeer(probe: Probe) {
    const close = await within(
        probe.closed,
        5500,
        'peer that withheld native Pong did not disconnect'
    );
    assert.ifError(probe.failure);
    assert.equal(
        probe.pings,
        1,
        `silent peer did not receive exactly one Ping before disconnect (${close.code}: ${close.reason})`
    );
    const pingAt = await probe.firstPing;
    // The fixture uses a 240ms Pong deadline and the real Ruvia scanner; allow
    // for transfer time between the server sending and the client seeing Ping.
    assert(close.at - pingAt >= 200, 'silent peer was disconnected before its Pong window');
    const cleanupDeadline = performance.now() + 3000;
    for (;;) {
        const [ttl, score] = await Promise.all([
            redis.send('PTTL', [probe.sessionKey]),
            redis.send('ZSCORE', [deadlinesKey, probe.sessionKey]),
        ]);
        if (Number(ttl) === -2 && score === null) return;
        assert(
            performance.now() < cleanupDeadline,
            'silent peer retained its routing lease after disconnect'
        );
        await Bun.sleep(25);
    }
}

try {
    await blockedTaskClaim(false);
    await blockedTaskClaim(true);
    await enrollmentChange();
    await removeEnrollment();
    await vpnExpiry();
    for (const version of [2, 5]) {
        const probe = connectProbe(await seed(), true, version);
        probes.push(probe);
        const close = await within(probe.closed, 4000, `protocol ${version} Hello did not close`);
        assert.ifError(probe.failure);
        assert.equal(probe.acknowledged, false, `legacy protocol ${version} received HelloAck`);
        assert.equal(
            close.code,
            1002,
            `legacy protocol ${version} did not close with a protocol error`
        );
    }

    const nodes = await Promise.all([seed(), seed(), seed()]);
    const [reporting, pongOnly, silent] = nodes.map((node, index) =>
        connectProbe(node, index !== 2)
    );
    probes.push(reporting, pongOnly, silent);
    await Promise.all(
        [reporting, pongOnly, silent].map((probe) =>
            probe.expectOpen(probe.helloAck, 'waiting for v6 HelloAck', 4000)
        )
    );
    const acknowledgedAt = performance.now();
    const [before, reportingBefore] = await Promise.all([
        lease(pongOnly),
        lease(reporting),
        lease(silent),
    ]);
    const token = await issueAccessToken(db);

    // Real WebSocket control frames; only the reporting client sends protobuf
    // heartbeats. Observe three native probes (the scaled 900s reporting span).
    await Promise.all([
        verifySilentPeer(silent),
        pongOnly.expectOpen(
            pongOnly.thirdPing,
            'waiting for repeated native Ping/Pong without node reports',
            9000
        ),
        (async () => {
            await reporting.heartbeat(0x20_0000_0000_0011n);
            await reporting.expectOpen(reporting.firstPing, 'waiting for first native Ping', 4000);
            await reporting.heartbeat(0x20_0000_0000_0001n);
            await reporting.expectOpen(
                reporting.thirdPing,
                'waiting for probes between node reports',
                9000
            );
            await reporting.heartbeat(0x20_0000_0000_ac51n);
        })(),
    ]);

    const [quiet, after] = await Promise.all([lease(pongOnly), lease(reporting)]);
    assert.deepEqual(quiet, before, 'native Pong renewed the application lease');
    assert.equal(after.owner, reportingBefore.owner);
    assert(
        after.deadline > reportingBefore.deadline,
        'application heartbeat did not renew the lease'
    );
    assert.equal(
        await online(nodes[1].node, token),
        true,
        'missing first heartbeat before deadline'
    );
    // Neither an application probe response nor a capability report is a Heartbeat.
    pongOnly.send(81, field(1, 1));
    pongOnly.send(26, Buffer.alloc(0));
    const expiresAt = acknowledgedAt + heartbeatTimeoutMs;
    const expired = await within(
        pongOnly.closed,
        expiresAt + 1500 - performance.now(),
        'native Pong kept an expired session online'
    );
    assert.ifError(pongOnly.failure);
    assert(expired.at >= expiresAt - 250, 'application heartbeat deadline fired early');
    await until(
        async () =>
            !(await online(nodes[1].node, token)) && !(await redis.get(pongOnly.sessionKey)),
        'expired session retained online status or its lease',
        1500
    );
    assert.equal(
        await online(nodes[0].node, token),
        true,
        'valid heartbeat lost the current session'
    );
    // Only a real enqueue notification or connection recovery may activate
    // these queues. The orphaned command must not even elicit a probe.
    const { node } = nodes[0];
    const queues = [
        `iot:edge:config:${node}`,
        `iot:edge:terminal:in:${node}`,
        `iot:edge:serial:input:${node}`,
        `iot:v2:edge:commands:${node}`,
        `iot:edge:vpn:${node}`,
        `iot:edge:egress:${node}`,
    ];
    const ownerEpoch = String(after.owner).match(/^\d+/);
    assert(ownerEpoch);
    const epoch = BigInt(ownerEpoch[0]);
    const stale = [70, 70, 86, 50, 70, 68].map((tag) =>
        Buffer.concat([
            field(1, 6),
            field(2, bytes(crypto.randomUUID())),
            field(3, bytes(node)),
            field(4, bytes(platform)),
            field(5, epoch),
            field(6, Date.now()),
            field(tag, field(1, bytes(crypto.randomUUID()))),
        ]).toString('hex')
    );
    await redis.send('EVAL', [
        `for i,hex in ipairs(ARGV) do
            local wire=hex:gsub('..',function(pair) return string.char(tonumber(pair,16)) end)
            redis.call('RPUSH',KEYS[i],wire)
         end
         return #ARGV`,
        String(queues.length),
        ...queues,
        ...stale,
    ]);
    await reporting.heartbeat(0x20_0000_0000_0012n);
    await reporting.heartbeat(0x20_0000_0000_0013n);
    assert.equal(
        Number(await redis.send('EXISTS', queues)),
        queues.length,
        'status heartbeat swept idle downlink queues'
    );

    // Takeover retires the old socket immediately, not on the next heartbeat.
    const replacement = connectProbe(nodes[0], true);
    const unexpected: number[] = [];
    replacement.socket.on('message', (data: ArrayBuffer) => {
        const frame = decode(Buffer.from(data));
        for (const tag of [50, 68, 70, 80, 86]) if (frame.has(tag)) unexpected.push(tag);
    });
    probes.push(replacement);
    await replacement.expectOpen(replacement.helloAck, 'waiting for replacement HelloAck', 4000);
    const claimed = await lease(replacement);
    assert.notEqual(claimed.owner, after.owner, 'reconnect reused the old session identity');
    await within(reporting.closed, 2000, 'replaced session stayed connected');
    assert.ifError(reporting.failure);
    assert.equal(await online(node, token), true, 'old close displaced the replacement');
    await until(
        async () => Number(await redis.send('EXISTS', queues)) === 0,
        'reconnect missed queued work',
        4000
    );
    await replacement.heartbeat(0x20_0000_0000_0022n);
    assert.deepEqual(
        unexpected,
        [],
        'a retired operation or orphaned command reached the new session'
    );
    assert.ifError(replacement.failure);
    assert.equal(
        (await lease(replacement)).owner,
        claimed.owner,
        'old session disturbed its successor'
    );
    await takeoverDuringReceipt(false);
    await takeoverDuringReceipt(true);
    await configurationExpiry();
    console.log(
        'PASS v6 enrollment, native probes, application heartbeat deadlines, takeover and immediate HTTP/SSE disconnect during a blocked claim'
    );
} finally {
    for (const probe of probes) {
        if (probe.socket.readyState !== WebSocket.CLOSED) probe.socket.terminate();
    }
    await Promise.all(probes.map((probe) => probe.closed));
    await db.close();
    redis.close();
}
