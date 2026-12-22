import assert from 'node:assert/strict';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import { issueAccessToken } from '../../fixtures/integration/integration-helpers-fixture';

const sql = new Bun.SQL(databaseUrl);
const tag = `offset_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
const token = await issueAccessToken(sql);

// Raw JSON preserves exponent notation and rejects numeric strings at the API boundary.
function payload(name: string, offset: string | undefined, length: string, field: string) {
    const element = `{"id":"offset-element","name":"偏移量","positionMode":"OFFSET","encode":"BCD","digits":0,"length":${length}${offset === undefined ? '' : `,"position":${offset}`}}`;
    return `{"name":${JSON.stringify(name)},"protocol":"SL651","config":{"responseMode":"M3","storagePolicy":"report","funcs":[{"id":"offset-function","funcCode":"E1","dir":"UP","name":"偏移测试","${field}":[${element}]}]}}`;
}

async function write(method: string, path: string, body: string, valid: boolean) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body,
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(reply.code, valid ? 0 : 16004, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, valid);
}

const cases: [string | undefined, string, boolean][] = [
    [undefined, '1', false],
    ['0', '8388608', true],
    ['8388607', '1', true],
    ['1e3', '2e0', true],
    ['8388607', '2', false],
    ['8388608', '1', false],
    ['-1', '1', false],
    ['0.5', '1', false],
    ['"1"', '1', false],
    ['null', '1', false],
    ['true', '1', false],
    ['1e100', '1', false],
    ['0', '0', false],
    ['0', '8388609', false],
    ['0', '"1"', false],
    ['0', '1.5', false],
    ['0', 'null', false],
];
try {
    const baseName = `${tag}_base`;
    await write('POST', '/v1/protocols', payload(baseName, '0', '1', 'elements'), true);
    const [base] = await sql`SELECT id FROM protocol_config WHERE name=${baseName}`;
    assert(base);
    let index = 0;
    for (const field of ['elements', 'responseElements']) {
        for (const [offset, length, valid] of cases) {
            const name = `${tag}_${index++}`;
            const body = payload(name, offset, length, field);
            await write('POST', '/v1/protocols', body, valid);
            const [before] = await sql`SELECT config FROM protocol_config WHERE id=${base.id}`;
            await write(
                'PUT',
                `/v1/protocols/${base.id}`,
                payload(baseName, offset, length, field),
                valid
            );
            const [after] = await sql`SELECT config FROM protocol_config WHERE id=${base.id}`;
            if (!valid)
                assert.deepEqual(
                    after.config,
                    before.config,
                    'rejected update changed stored config'
                );
            else
                assert.deepEqual(
                    after.config,
                    JSON.parse(body).config,
                    'accepted config changed during storage'
                );
        }
    }
    console.log(
        'PASS SL651 OFFSET create/update: defaults, exact boundary, exponent normalization, malformed values and failed-write isolation'
    );
} finally {
    await sql`DELETE FROM protocol_config WHERE name LIKE ${tag + '%'}`;
    await sql.close();
}
