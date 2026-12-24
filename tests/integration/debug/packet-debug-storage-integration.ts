import assert from 'node:assert/strict';
import { redisUrl } from '../../fixtures/integration/architecture-fixture';

const redis = new Bun.RedisClient(redisUrl);
const source = await Bun.file('service/features/packet_log/packet_log.processor.h').text();
const start = source.indexOf('local fields={}');
const script = source.slice(start, source.indexOf(')lua";', start));
const tag = crypto.randomUUID();
const identity = (name: string) => `${tag}:${name}`;
const key = (type: string, name: string) => `iot:debug:v4:${type}:${identity(name)}`;
const cleanup = new Set<string>([key('link', 'scope'), key('device', 'scope')]);
async function write(round: string, packet: string, changes: Record<string, string> = {}) {
    for (const value of [
        key('packet', packet),
        key('acquisition', round),
        key('acquisition', round) + ':packets',
        key('acquisition', round) + ':retired',
    ])
        cleanup.add(value);
    const fields = {
        acquisition_prefix: 'iot:debug:v4:acquisition:',
        packet_prefix: 'iot:debug:v4:packet:',
        acquisition_id: identity(round),
        event_id: identity(packet),
        link_id: identity('scope'),
        device_id: identity('scope'),
        direction: 'RX',
        source: 'edge',
        payload_hex: 'AABB',
        offset: '0',
        time_ms: '1000',
        transport_status: 'received',
        parse_status: 'pending',
        acquisition_state: 'running',
        ...changes,
    };
    if (changes.parsed_json)
        for (const [id, value] of Object.entries(JSON.parse(changes.parsed_json).values))
            (fields as Record<string, string>)[`parsed_value:${id}`] =
                changes[`parsed_value:${id}`] ?? JSON.stringify(value);
    return redis.send('EVAL', [
        script,
        '2',
        key('link', 'scope'),
        key('device', 'scope'),
        ...Object.entries(fields).flat(),
    ]);
}
try {
    await write('round', 'one');
    await write('round', 'two');
    const revision = await redis.send('HGET', [key('packet', 'one'), 'revision']);
    const created = await redis.send('HGET', [key('acquisition', 'round'), 'created_ms']);
    await write('round', 'one');
    assert.equal(await redis.send('HGET', [key('packet', 'one'), 'revision']), revision);
    assert.equal(Number(await redis.send('ZCARD', [key('acquisition', 'round') + ':packets'])), 2);
    assert.equal(Number(await redis.send('ZCARD', [key('device', 'scope')])), 1);
    await write('round', 'one', {
        parsed_json: '{"values":{"level":1}}',
        parse_status: 'success',
        acquisition_state: 'success',
    });
    await write('round', 'one', {
        payload_hex: '',
        update_only: '1',
        parsed_json: '{"values":{"flow":2}}',
        parse_status: 'success',
    });
    await write('round', 'one', { parsed_json: '{"values":{}}' });
    assert.deepEqual(
        await redis.send('HMGET', [
            key('packet', 'one'),
            'parsed_value:level',
            'parsed_value:flow',
        ]),
        ['1', '2']
    );
    await write('round', 'one', {
        payload_hex: '',
        update_only: '1',
        parsed_json: '{"values":{"total":18446744073709551615}}',
        'parsed_value:total': '18446744073709551615',
    });
    assert.match(
        (await redis.send('HGET', [key('packet', 'one'), 'parsed_value:total'])) as string,
        /18446744073709551615/
    );
    assert.equal(await redis.send('HGET', [key('acquisition', 'round'), 'parsed_json']), null);
    assert.equal(await redis.send('HGET', [key('packet', 'one'), 'history_id']), null);
    assert.equal(await redis.send('HGET', [key('packet', 'one'), 'storage_status']), null);
    assert.equal(await redis.send('HGET', [key('acquisition', 'round'), 'state']), 'success');
    assert.equal(await redis.send('HGET', [key('acquisition', 'round'), 'created_ms']), created);
    await assert.rejects(write('wrong', 'one'));
    await assert.rejects(write('round', 'one', { payload_hex: 'FFFF' }));
    await write('large', 'fragmented', { offset: '4096', payload_hex: 'CCDD' });
    await write('large', 'fragmented', { payload_hex: 'AA'.repeat(4096) });
    assert.equal(
        await redis.send('HGET', [key('packet', 'fragmented'), 'payload_hex']),
        'AA'.repeat(4096) + 'CCDD'
    );
    assert.equal(Number(await redis.send('ZCARD', [key('acquisition', 'large') + ':packets'])), 1);
    await write('empty', 'metadata', { payload_hex: '' });
    assert.equal(Number(await redis.send('EXISTS', [key('acquisition', 'empty')])), 1);
    assert.equal(Number(await redis.send('EXISTS', [key('packet', 'metadata')])), 0);
    assert.equal(await write('history', 'one', { update_only: '1' }), 0);
    assert.equal(
        await redis.send('HGET', [key('packet', 'one'), 'acquisition_id']),
        identity('round')
    );
    for (let index = 0; index < 101; index++) await write(`retained-${index}`, `packet-${index}`);
    assert.equal(Number(await redis.send('ZCARD', [key('device', 'scope')])), 100);
    assert.equal(Number(await redis.send('EXISTS', [key('packet', 'one')])), 0);
    await write('round', 'one');
    assert.equal(
        Number(await redis.send('EXISTS', [key('packet', 'one')])),
        0,
        'late event resurrected retired round'
    );
    console.log(
        'PASS round storage: identities, replay, state, fragments, empty rounds, whole-round retention'
    );
} finally {
    await redis.send('DEL', [...cleanup]);
    redis.close();
}
