import assert from 'node:assert/strict';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const redisUrl = Bun.env.ARCHITECTURE_REDIS_URL;
assert(redisUrl, 'ARCHITECTURE_REDIS_URL must point to a disposable Redis fixture');
const redis = new Bun.RedisClient(redisUrl);
const subscriber = new Bun.RedisClient(redisUrl);
const prefix = `iot:test:access-result:${crypto.randomUUID()}`;
const stream = `${prefix}:results`;
const progress = `${prefix}:progress`;
const otherProgress = `${prefix}:other-progress`;
const inputChannel = sharedChannel(redisUrl, `consumer:input:${stream}`);
const deadlineChannel = sharedChannel(redisUrl, `${prefix}:deadline`);
const schedule = `${prefix}:schedule`;
const entryPrefix = `${prefix}:entry:`;
const eventType = 'device.data.reported';
const event = crypto.randomUUID();
const retryId = (target: string) => `${eventType}:${event}:${target}`;
const entry = (target: string) => entryPrefix + retryId(target);
const deadlines: string[] = [];
const barrierChannel = `${prefix}:barrier`;
const notices: { payload: string; channel: string }[] = [];
let barrier: (() => void) | undefined;
const source = await Bun.file('service/features/open_access/access.entity.h').text();
function script(name: string) {
    const match = source.match(new RegExp(`\\b${name}\\s*=\\s*R"lua\\(([\\s\\S]*?)\\)lua"`));
    assert(match, `missing production Lua constant: ${name}`);
    return match[1];
}
const initialScript = script('kInitialTargetsScript');
const initialBatch = (...events: { progress: string; id: string; targets: string[] }[]) =>
    redis.send('EVAL', [
        initialScript,
        String(events.length + 1),
        schedule,
        ...events.map((row) => row.progress),
        entryPrefix,
        ...events.flatMap(({ id, targets }) => [
            `${eventType}:${id}:`,
            String(targets.length),
            ...targets,
        ]),
    ]) as Promise<(number[] | string)[]>;
const original = { progress, id: event, targets: ['webhook-1', 'mqtt-1', 'mqtt-2'] };
const initialTargets = async () => (await initialBatch(original))[0];
const resultScript = script('kDeliveryResultScript');
const claimScript = script('kClaimRetryScript');
const prepareScript = script('kPrepareRetryScript');
const publish = (
    target: string,
    completed: boolean,
    token = '',
    delay = '60000',
    kind = target.startsWith('mqtt-') ? 'mqtt' : 'webhook'
) =>
    redis.send('EVAL', [
        resultScript,
        '6',
        stream,
        progress,
        inputChannel,
        schedule,
        entry(target),
        deadlineChannel,
        target,
        '100000',
        '600',
        completed ? '1' : '0',
        retryId(target),
        token,
        delay,
        event,
        new Date().toISOString(),
        'target',
        target,
        'target_id',
        target,
        'target_kind',
        kind,
        'event_type',
        eventType,
        'access_key_id',
        'key',
        'device_id',
        'device',
        'device_code',
        'code',
        'request_payload',
        '{}',
        'status',
        completed ? 'success' : 'failed',
    ]);
const claim = (token: string) =>
    redis.send('EVAL', [
        claimScript,
        '2',
        schedule,
        deadlineChannel,
        '120000',
        '4',
        entryPrefix,
        token,
    ]) as Promise<[[string, string[]][], number | null]>;
const prepareBatch = (token: string, ...targets: [string, boolean][]) =>
    redis.send('EVAL', [
        prepareScript,
        String(2 + targets.length * 2),
        schedule,
        deadlineChannel,
        ...targets.flatMap(([target]) => [entry(target), progress]),
        token,
        ...targets.flatMap(([target, authorized]) => [
            retryId(target),
            target,
            authorized ? '1' : '0',
        ]),
    ]) as Promise<(number | string)[]>;
const prepare = async (target: string, token: string, authorized: boolean) =>
    (await prepareBatch(token, [target, authorized]))[0];
const deadline = (target: string) => redis.send('ZSCORE', [schedule, retryId(target)]);
const due = (target: string) => redis.send('ZADD', [schedule, '0', retryId(target)]);
async function drainNotices() {
    const ready = Promise.withResolvers<void>();
    barrier = ready.resolve;
    await redis.send('PUBLISH', [barrierChannel, '']);
    await ready.promise;
    barrier = undefined;
    return notices.splice(0);
}

try {
    await subscriber.subscribe(inputChannel, (payload, channel) =>
        notices.push({ payload, channel })
    );
    await subscriber.subscribe(barrierChannel, () => barrier?.());
    await subscriber.subscribe(deadlineChannel, (payload) => deadlines.push(payload));

    // Redis Lua errors do not roll back prior commands. A malformed queue may not
    // append a result or leave an orphan that an event redelivery would ACK.
    for (const key of [schedule, entry('mqtt-1'), progress, stream]) {
        await redis.send('SET', [key, 'wrong-type']);
        await assert.rejects(publish('mqtt-1', false), /unexpected delivery key type/);
        assert.equal(await redis.send('GET', [key]), 'wrong-type');
        await redis.send('DEL', [key]);
        assert.equal(
            Number(await redis.send('EXISTS', [stream, progress, entry('mqtt-1'), schedule])),
            0
        );
    }
    await assert.rejects(publish('mqtt-1', false, '', '-1'), /invalid delivery arguments/);
    await assert.rejects(publish('mqtt-1', false, '', '1', 'unknown'), /invalid delivery fields/);
    assert.deepEqual(await drainNotices(), []);
    assert.deepEqual(deadlines, []);
    assert.deepEqual(await initialTargets(), [0, 1, 2]);
    const first = String(await publish('webhook-1', true));
    assert.deepEqual(await drainNotices(), [{ payload: first, channel: inputChannel }]);
    assert.equal(await redis.send('HGET', [progress, 'webhook-1']), '1');
    assert(Number(await redis.send('TTL', [progress])) > 0);
    assert.equal(await publish('webhook-1', true), null);
    assert.deepEqual(
        await drainNotices(),
        [],
        'completed targets must not append or publish twice'
    );
    assert.equal(Number(await redis.send('XLEN', [stream])), 1);

    assert.deepEqual(await initialTargets(), [1, 2]);
    const target = 'mqtt-1';
    const failed = String(await publish(target, false));
    const firstDeadline = await deadline(target);
    assert(firstDeadline);
    assert.deepEqual(await drainNotices(), [{ payload: failed, channel: inputChannel }]);
    assert.deepEqual(deadlines.splice(0), [String(firstDeadline)]);
    assert.deepEqual(
        await initialTargets(),
        [2],
        'replayed events must not bypass pending retries'
    );
    assert.equal(await publish(target, false, '', '1'), null);
    assert.equal(await deadline(target), firstDeadline);
    assert.equal(await redis.send('HGET', [progress, target]), null);
    assert.equal(await redis.send('HGET', [entry(target), 'attempts']), '1');

    // Overlapping subscribers, different progress, and an orphan score. The
    // middle event has no pending target but must keep its slot in the reply.
    const other = { progress: otherProgress, id: crypto.randomUUID(), targets: ['mqtt-2', target] };
    await redis.send('HSET', [otherProgress, 'mqtt-2', '1']);
    await due('mqtt-2');
    assert.deepEqual(
        await initialBatch(other, { ...original, targets: ['webhook-1', target] }, original),
        [[1], [], [2]]
    );
    await redis.send('SET', [otherProgress, 'wrong-type']);
    const [broken, healthy] = await initialBatch(other, original);
    assert.match(String(broken), /WRONGTYPE/);
    assert.deepEqual(healthy, [2], 'a corrupt device blocked another device in the same round');
    await redis.send('ZREM', [schedule, retryId('mqtt-2')]);

    // A later task must not wake all workers when the nearest deadline is unchanged.
    const later = String(await publish('mqtt-2', false, '', '180000'));
    assert.deepEqual(await drainNotices(), [{ payload: later, channel: inputChannel }]);
    assert.deepEqual(deadlines, []);
    await due('mqtt-2');
    await claim('revoked');
    assert.equal(await prepare('mqtt-2', 'revoked', false), 0);
    assert.equal(await deadline('mqtt-2'), null);
    assert.equal(await redis.send('EXISTS', [entry('mqtt-2')]), 0);
    assert.deepEqual(await drainNotices(), []);
    assert.deepEqual(deadlines.splice(0), [String(firstDeadline)]);

    // Even a bad *later* entry in the claim batch must not lease an earlier one.
    await due(target);
    await redis.send('SET', [entry('mqtt-2'), 'wrong-type']);
    await due('mqtt-2');
    await assert.rejects(claim('aborted'), /WRONGTYPE/);
    assert.equal(await deadline(target), 0);
    assert.equal(await redis.send('HGET', [entry(target), 'claim_token']), null);
    await redis.send('DEL', [entry('mqtt-2')]);
    const [claimed, next] = await claim('owner');
    assert.deepEqual(
        claimed.map(([id]) => id),
        [retryId(target)]
    );
    assert.equal(next, 120000);
    assert.equal(await deadline('mqtt-2'), null, 'expired hash should be pruned');
    assert.equal(await prepare(target, 'owner', true), 1);
    await assert.rejects(
        publish(target, true, 'owner', '1', 'webhook'),
        /invalid delivery retry owner/
    );
    assert.equal(await redis.send('HGET', [progress, target]), null);
    assert.deepEqual((await claim('contender'))[0], []);
    assert.deepEqual(await drainNotices(), []);
    assert.deepEqual(deadlines.splice(0), [String(await deadline(target))]);

    // Move the lease into the past and let another worker take it. A late
    // success, failure or cancellation may not settle the replacement claim.
    await due(target);
    assert.equal(await publish(target, true, 'owner'), null);
    assert.equal(await prepare(target, 'owner', false), 0);
    assert.equal((await claim('successor'))[0][0][0], retryId(target));
    const lease = await deadline(target);
    assert.equal(await publish(target, true, 'owner'), null);
    assert.equal(await publish(target, false, 'owner'), null);
    assert.equal(await prepare(target, 'owner', false), 0);
    assert.equal(await deadline(target), lease);
    assert.equal(await redis.send('HGET', [progress, target]), null);
    assert.equal(await prepare(target, 'successor', true), 1);
    assert.deepEqual(await drainNotices(), []);
    assert.deepEqual(deadlines.splice(0), [String(lease)]);

    await redis.send('PEXPIRE', [entry(target), '300000']);
    const retried = String(await publish(target, false, 'successor', '2000'));
    const rescheduled = await deadline(target);
    assert(Number(rescheduled) < Number(lease));
    assert.equal(await redis.send('HGET', [entry(target), 'attempts']), '2');
    const ttl = Number(await redis.send('PTTL', [entry(target)]));
    assert(ttl > 0 && ttl <= 300000, 'retry must not extend the original retention period');
    assert.equal(await publish(target, true, 'successor'), null);
    assert.deepEqual(await drainNotices(), [{ payload: retried, channel: inputChannel }]);
    assert.deepEqual(deadlines.splice(0), [String(rescheduled)]);

    await due(target);
    await claim('last');
    const lastLease = await deadline(target);
    const retry = String(await publish(target, true, 'last'));
    assert.deepEqual(await drainNotices(), [{ payload: retry, channel: inputChannel }]);
    assert.deepEqual(deadlines.splice(0), [String(lastLease), '']);
    assert.equal(await redis.send('HGET', [progress, target]), '1');
    assert.equal(await publish(target, true), null);
    assert.equal(await deadline(target), null);
    assert.equal(await redis.send('EXISTS', [entry(target)]), 0);
    assert.deepEqual(await initialTargets(), [2]);
    assert.deepEqual(await drainNotices(), []);

    // One claim contains an active, revoked, completed and re-owned target.
    // Only the revoked/completed entries may be deleted by this claimant.
    for (const id of ['webhook-2', 'mqtt-2', 'webhook-3', 'mqtt-3']) {
        await publish(id, false);
        await due(id);
    }
    await claim('batch');
    await redis.send('HSET', [progress, 'webhook-3', '1']);
    await redis.send('HSET', [entry('mqtt-3'), 'claim_token', 'new-owner']);
    assert.deepEqual(
        await prepareBatch(
            'batch',
            ['webhook-2', true],
            ['mqtt-2', false],
            ['webhook-3', true],
            ['mqtt-3', false]
        ),
        [1, 0, 0, 0]
    );
    assert.equal(await redis.send('EXISTS', [entry('mqtt-2'), entry('webhook-3')]), 0);
    assert.equal(await deadline('mqtt-2'), null);
    assert.equal(await deadline('webhook-3'), null);
    assert.notEqual(await deadline('webhook-2'), null);
    assert.notEqual(await deadline('mqtt-3'), null);
    assert.equal(await prepare('mqtt-3', 'new-owner', true), 1);
    await redis.send('SET', [entry('mqtt-3'), 'wrong-type']);
    const [badLease, active] = await prepareBatch('batch', ['mqtt-3', true], ['webhook-2', true]);
    assert.match(String(badLease), /WRONGTYPE/);
    assert.equal(active, 1, 'a corrupt claim blocked the other lease holder');
    console.log(
        'PASS atomic delivery results, retry deadlines, lease takeover and stale-owner fencing'
    );
} finally {
    await redis.send('DEL', [
        stream,
        progress,
        otherProgress,
        schedule,
        entry('mqtt-1'),
        entry('mqtt-2'),
        entry('mqtt-3'),
        entry('webhook-1'),
        entry('webhook-2'),
        entry('webhook-3'),
    ]);
    await subscriber.unsubscribe().catch(() => {});
    subscriber.close();
    redis.close();
}
