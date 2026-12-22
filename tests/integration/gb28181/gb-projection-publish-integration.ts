import assert from 'node:assert/strict';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const redisUrl = Bun.env.ARCHITECTURE_REDIS_URL;
assert(redisUrl, 'ARCHITECTURE_REDIS_URL must point to a disposable Redis fixture');
const redis = new Bun.RedisClient(redisUrl);
const prefix = `iot:test:gb-projection:${crypto.randomUUID()}`;
const stream = `${prefix}:stream`;
const marker = `${prefix}:sent`;
const receipt = `${prefix}:receipt`;
const receipts = `${prefix}:receipts`;
const group = 'gb-projection-test';
const inputChannel = sharedChannel(redisUrl, `consumer:input:${stream}`);
const deadlines = `iot:consumer:pending:${group}:${stream}`;
const deadlineChannel = sharedChannel(redisUrl, `consumer:deadline:${group}:${stream}`);
const subscriber = new Bun.RedisClient(redisUrl);
const notices: { payload: string; channel: string }[] = [];
const barrierChannel = `${prefix}:barrier`;
let barrier: (() => void) | undefined;
for (const channel of [inputChannel, receipts, deadlineChannel]) {
    await subscriber.subscribe(channel, (payload, channel) => notices.push({ payload, channel }));
}
await subscriber.subscribe(barrierChannel, () => barrier?.());
async function drainNotices() {
    const ready = Promise.withResolvers<void>();
    barrier = ready.resolve;
    await redis.send('PUBLISH', [barrierChannel, '']);
    await ready.promise;
    barrier = undefined;
    return notices.splice(0);
}
const source = await Bun.file('service/features/gb28181/projection/projection_stream.cpp').text();
function script(name: string) {
    const lua = source.match(new RegExp(`\\b${name}\\s*=\\s*R"lua\\(([\\s\\S]*?)\\)lua"`))?.[1];
    assert(lua, `missing production Lua constant: ${name}`);
    return lua;
}
const publishLua = script('kPublishProjectionScript');
const doneLua = script('kMarkProjectionDoneScript');
const publish = (order: string, current: string) =>
    redis.send('EVAL', [
        publishLua,
        '3',
        stream,
        marker,
        inputChannel,
        order,
        current,
        'projection_id',
        prefix,
    ]) as Promise<string[]>;
const markDone = async (entry: string, applied: string) =>
    Number(
        await redis.send('EVAL', [
            doneLua,
            '5',
            receipt,
            stream,
            receipts,
            deadlines,
            deadlineChannel,
            applied,
            '60',
            group,
            entry,
            prefix,
        ])
    );

try {
    const first = await publish('', '');
    assert.equal(first.length, 2);
    assert.equal(first[0], first[1]);
    assert.deepEqual(
        await drainNotices(),
        [{ payload: first[1], channel: inputChannel }],
        'each durable append must publish its actual entry ID'
    );
    assert.deepEqual(await publish('', ''), first);
    assert.equal(Number(await redis.send('XLEN', [stream])), 1);
    await redis.send('DEL', [marker]);
    assert.deepEqual(await publish(first[0], first[1]), first);
    assert.equal(Number(await redis.send('XLEN', [stream])), 1);
    assert.deepEqual(
        await drainNotices(),
        [],
        'deduplicated publication emitted an input notification'
    );
    await redis.send('XDEL', [stream, first[1]]);
    const repaired = await publish(first[0], first[1]);
    assert.equal(repaired[0], first[0]);
    assert.notEqual(repaired[1], first[1]);
    assert.deepEqual(await drainNotices(), [{ payload: repaired[1], channel: inputChannel }]);
    assert.deepEqual(await publish(first[0], first[1]), repaired);
    assert.equal(Number(await redis.send('XLEN', [stream])), 1);
    const entries = await redis.send('XRANGE', [stream, repaired[1], repaired[1]]);
    assert(JSON.stringify(entries).includes('projection_order'));
    await assert.rejects(publish('invalid', repaired[1]));
    assert.equal(Number(await redis.send('XLEN', [stream])), 1);
    assert.deepEqual(
        await drainNotices(),
        [],
        'duplicate or invalid projection emitted a notification'
    );
    console.log('PASS GB28181 projection deduplication, marker loss, ordered repair and wake');

    // Completion commits durable state, clears PEL/deadline and publishes the
    // projection ID directly, without a receipt stream or route registration.
    await redis.send('XGROUP', ['CREATE', stream, group, '0']);
    await redis.send('XREADGROUP', [
        'GROUP',
        group,
        'consumer',
        'COUNT',
        '10',
        'STREAMS',
        stream,
        '>',
    ]);
    await redis.send('ZADD', [deadlines, String(Date.now() + 60000), repaired[1]]);
    assert.equal(await markDone(repaired[1], '1'), 1);
    assert.equal(await redis.send('GET', [receipt]), '1');
    assert.equal(Number(await redis.send('XLEN', [stream])), 0);
    assert.equal(
        Number(await redis.send('EXISTS', [receipts])),
        0,
        'receipt notification created a stream'
    );
    assert.equal(await redis.send('ZSCORE', [deadlines, repaired[1]]), null);
    assert.deepEqual(
        await drainNotices(),
        [
            { payload: repaired[1], channel: deadlineChannel },
            { payload: prefix, channel: receipts },
        ],
        'completion atomically removes its pending deadline and publishes the projection ID'
    );
    const next = await publish('', '');
    await drainNotices();
    await redis.send('DEL', [marker]);
    await redis.send('XREADGROUP', [
        'GROUP',
        group,
        'consumer',
        'COUNT',
        '10',
        'STREAMS',
        stream,
        '>',
    ]);
    await redis.send('ZADD', [deadlines, String(Date.now() + 60000), next[1]]);
    assert.equal(await markDone(next[1], '0'), 1);
    const completionNotices = await drainNotices();
    assert.equal(completionNotices[0]?.channel, deadlineChannel);
    assert.equal(completionNotices[0]?.payload, next[1]);
    assert.deepEqual(completionNotices.slice(1), [{ payload: prefix, channel: receipts }]);
    assert.equal(await markDone(next[1], '0'), 0, 'duplicate completion acknowledged twice');
    const duplicateNotices = await drainNotices();
    assert.equal(
        duplicateNotices.length,
        1,
        'duplicate ACK must not publish a removed deadline again'
    );
    assert.equal(duplicateNotices[0].channel, receipts);
    assert.equal(duplicateNotices[0].payload, prefix);
    assert.equal(Number(await redis.send('EXISTS', [receipts])), 0);

    // Pub/Sub is only a wakeup. A completion with no subscriber still persists
    // the authoritative outcome, clears the PEL and leaves no receipt stream.
    await subscriber.unsubscribe(receipts);
    const disconnected = await publish('', '');
    await drainNotices();
    await redis.send('XREADGROUP', [
        'GROUP',
        group,
        'consumer',
        'COUNT',
        '10',
        'STREAMS',
        stream,
        '>',
    ]);
    await redis.send('ZADD', [deadlines, String(Date.now() + 60000), disconnected[1]]);
    assert.equal(await markDone(disconnected[1], '1'), 1);
    assert.equal(await redis.send('GET', [receipt]), '1');
    assert.deepEqual(await drainNotices(), [
        { payload: disconnected[1], channel: deadlineChannel },
    ]);
    assert.equal(Number(await redis.send('ZCARD', [deadlines])), 0);
    assert.equal(Number(await redis.send('XLEN', [stream])), 0);
    assert.equal(Number(await redis.send('EXISTS', [receipts])), 0);
    console.log(
        'PASS GB28181 durable projection receipt, atomic acknowledgement and direct Pub/Sub delivery'
    );
} finally {
    await redis.send('DEL', [stream, marker, receipt, receipts, deadlines]);
    await subscriber.unsubscribe().catch(() => {});
    subscriber.close();
    redis.close();
}
