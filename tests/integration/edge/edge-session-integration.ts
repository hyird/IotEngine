// Uses only the disposable architecture Redis fixture.
import assert from 'node:assert/strict';
import { redisUrl } from '../../fixtures/integration/architecture-fixture';

const redis = new Bun.RedisClient(redisUrl);
const subscriber = new Bun.RedisClient(redisUrl);
const source = await Bun.file('service/features/edge/session/session.entity.h').text();
const script = (name: string, file = source) => {
    const position = file.indexOf(`${name} =`);
    assert(position >= 0);
    return file.slice(position).match(/R"lua\(([\s\S]*?)\)lua"/)![1];
};
const prefix = `test:edge-session:${crypto.randomUUID()}`;
const sessionPrefix = `${prefix}:session:`;
const node = crypto.randomUUID();
const keys = [`${sessionPrefix}${node}`, `${prefix}:deadlines`, `${prefix}:edge-channel`];
const queue = `${prefix}:egress`;
const run = (name: string, args = ['old-session'], selected = keys.slice(0, 2)) =>
    redis.send('EVAL', [script(name), String(selected.length), ...selected, ...args]);
const messages: string[] = [];
let leaseChanges = 0;
const barriers = new Map<string, () => void>();
const entries = async () => {
    const marker = `barrier:${crypto.randomUUID()}`;
    const received = new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('Pub/Sub barrier timed out')), 5000);
        barriers.set(marker, () => {
            clearTimeout(timer);
            resolve();
        });
    });
    await redis.send('PUBLISH', [keys[2], marker]);
    await received;
    return [...messages];
};
try {
    assert.equal(
        await subscriber.subscribe(keys[2], (payload, channel) => {
            assert.equal(channel, keys[2]);
            const barrier = barriers.get(payload);
            if (barrier) {
                barriers.delete(payload);
                barrier();
            } else {
                messages.push(payload);
            }
        }),
        1,
        'subscription must be confirmed before mutating sessions'
    );
    await subscriber.subscribe(keys[0], (payload) => {
        assert.equal(payload, '');
        ++leaseChanges;
    });
    assert.equal(await run('kClaimScript'), 1);
    assert.deepEqual(await entries(), [], 'claim must not announce a socket before registration');
    assert.equal(leaseChanges, 1);
    assert.equal(await run('kRefreshScript'), 1);
    assert.deepEqual(await entries(), [], 'renewal must not trigger query churn');
    assert.equal(leaseChanges, 1, 'renewal woke waiting requests');
    assert.equal(await run('kClaimScript', ['new-session']), 1);
    assert.equal(await run('kRefreshScript'), 0, 'old process cannot renew new session');
    assert.equal(await run('kReleaseScript'), 0, 'old close cannot remove new session');
    assert.equal(await redis.send('GET', [keys[0]]), 'new-session');
    const takeScript = script(
        'kTakeQueuedScript',
        await Bun.file('service/features/edge/gateway/gateway.entity.h').text()
    );
    const take = (lease: string) => redis.send('EVAL', [takeScript, '2', keys[0], queue, lease]);
    for (let index = 0; index < 101; ++index) {
        await run('kEnqueueScript', [`task:${index}`], [queue]);
    }
    assert.equal(await take('old-session'), 0, 'a delayed wake consumed a newer owner’s task');
    assert.equal(await redis.send('LLEN', [queue]), 100, 'egress backlog exceeded its bound');
    assert.equal(await take('new-session'), 'task:1', 'takeover lost the oldest retained task');
    assert.equal(await take('new-session'), 'task:2', 'takeover reordered queued tasks');
    assert.equal(await run('kReleaseScript', ['new-session']), 1);
    assert.equal(await redis.send('EXISTS', [keys[0]]), 0);
    assert.equal(await redis.send('ZCARD', [keys[1]]), 0);
    assert.deepEqual(await entries(), [], 'lease release duplicated the socket lifecycle event');
    assert.equal(leaseChanges, 3, 'only claim, takeover and current close wake waiting requests');

    // A single expiry emits one batched change, then needs no timer until a new claim.
    const other = crypto.randomUUID();
    const otherKey = `${sessionPrefix}${other}`;
    await run('kClaimScript');
    await run('kClaimScript', ['other-session'], [otherKey, keys[1]]);
    for (const key of [keys[0], otherKey]) {
        await redis.send('PEXPIRE', [key, '0']);
        await redis.send('ZADD', [keys[1], '0', key]);
    }
    assert.equal(await run('kExpireScript', [sessionPrefix], [keys[1], keys[2]]), -1);
    assert.equal(await run('kExpireScript', [sessionPrefix], [keys[1], keys[2]]), -1);
    const all = await entries();
    assert.equal(all.length, 1, 'crashed owners emit exactly one offline change');
    assert.equal(leaseChanges, 5, 'expiry must wake requests watching the expired lease');
    const expired = all.at(-1)!;
    assert.deepEqual(expired.split(',').sort(), [node, other].sort());

    // A live lease that is due in the index is re-armed at its real expiry
    // instead of being published.
    await run('kClaimScript');
    await redis.send('ZADD', [keys[1], '0', keys[0]]);
    const delay = Number(await run('kExpireScript', [sessionPrefix], [keys[1], keys[2]]));
    assert(delay > 900_000 && delay <= 930_001, 'expiry did not return the next live deadline');
    assert(
        Number(await redis.send('ZSCORE', [keys[1], keys[0]])) > Date.now(),
        'live lease re-armed at its expiry'
    );
    await redis.send('DEL', [otherKey]);
    // A full expiry batch must immediately yield to the remaining overdue leases.
    const due = Array.from({ length: 257 }, () => crypto.randomUUID());
    await redis.send('ZADD', [keys[1], ...due.flatMap((id) => ['0', `${sessionPrefix}${id}`])]);
    assert.equal(await run('kExpireScript', [sessionPrefix], [keys[1], keys[2]]), 0);
    assert(Number(await run('kExpireScript', [sessionPrefix], [keys[1], keys[2]])) > 0);
    assert.deepEqual(
        (await entries())
            .slice(-2)
            .flatMap((ids) => ids.split(','))
            .sort(),
        due.sort()
    );
    console.log('PASS session ownership, renewal, disconnect and entity-level expiry changes');
} finally {
    await redis.send('DEL', [...keys, queue]);
    await subscriber.unsubscribe().catch(() => {});
    subscriber.close();
    redis.close();
}
