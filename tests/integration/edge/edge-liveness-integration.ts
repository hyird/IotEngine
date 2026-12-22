// Real WebSocket probes against the disposable fixture; no firmware is changed.
import assert from 'node:assert/strict';
import WebSocket from 'ws'; // Bun's built-in client exposes native Ping and allows disabling auto-Pong.
import { connectProbe, seedNode, within } from '../../fixtures/edge/session-probe.fixture';
import { databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const deadlinesKey = 'iot:edge:session-deadlines';
const authKeys: string[] = [];
const seed = () => seedNode(db, redis, authKeys);
type Probe = ReturnType<typeof connectProbe>;
const probes: Probe[] = [];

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
    const [before] = await Promise.all([lease(pongOnly), lease(reporting), lease(silent)]);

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

    const [after] = await Promise.all([lease(pongOnly), lease(reporting)]);
    assert.equal(after.owner, before.owner, 'native keepalive changed the session owner');
    assert(
        after.deadline - before.deadline >= 2400,
        'native keepalive did not renew the quiet session lease'
    );
    for (const probe of [reporting, pongOnly]) {
        assert.ifError(probe.failure);
        assert.equal(
            probe.socket.readyState,
            WebSocket.OPEN,
            'responsive session disconnected despite native Pong'
        );
    }
    // A replaced but still responsive peer must stop on its next renewal.
    // Its late cleanup must neither release nor renew the new owner's lease.
    const replacement = connectProbe(nodes[1], true);
    probes.push(replacement);
    await replacement.expectOpen(replacement.helloAck, 'waiting for replacement HelloAck', 4000);
    const claimed = await lease(replacement);
    assert.notEqual(claimed.owner, after.owner, 'reconnect reused the old session identity');
    await within(pongOnly.closed, 4000, 'replaced session kept renewing despite losing ownership');
    await replacement.heartbeat(0x20_0000_0000_0022n);
    assert.equal(
        (await lease(replacement)).owner,
        claimed.owner,
        'old session disturbed its successor'
    );
    console.log(
        'PASS protocol v6 status reports, correlated HeartbeatAck, native Ping/Pong lease renewal, replacement and silent-peer expiry'
    );
} finally {
    for (const probe of probes) {
        if (probe.socket.readyState !== WebSocket.CLOSED) probe.socket.terminate();
    }
    await Promise.all(probes.map((probe) => probe.closed));
    if (authKeys.length) await redis.send('DEL', authKeys);
    await db.close();
    redis.close();
}
