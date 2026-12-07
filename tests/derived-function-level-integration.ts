import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { apiBase, databaseUrl, redisUrl } from './architecture-fixture';
import { ADMIN_USER_ID, TEST_ACCESS_SECRET, until } from './integration-helpers-fixture';

// 边缘派生点的公式函数级别门控：旧固件（不上报级别）只能计算基础函数，保存使用扩展函数的
// 边缘派生点被拒绝；上报级别 2 的节点可保存且配置下发包含该派生点；固件降级时拒绝下发。
const db = new Bun.SQL(databaseUrl),
    redis = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001',
    admin = ADMIN_USER_ID;
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString('base64url');
const now = Math.floor(Date.now() / 1000);
const unsigned = `${encode({ alg: 'HS256', typ: 'JWT' })}.${encode({ iss: 'iot-engine', aud: 'iot-engine-web', sub: admin, user_id: admin, username: 'admin', token_type: 'access', iat: now, exp: now + 3600 })}`;
const token = `${unsigned}.${createHmac('sha256', TEST_ACCESS_SECRET).update(unsigned).digest('base64url')}`;

function integer(input: bigint | number) {
    let n = BigInt(input);
    const output: number[] = [];
    do {
        let byte = Number(n & 127n);
        n >>= 7n;
        if (n) byte |= 128;
        output.push(byte);
    } while (n);
    return Buffer.from(output);
}
function field(tag: number, value: bigint | number | string | Buffer) {
    if (typeof value === 'bigint' || typeof value === 'number')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const buffer = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(buffer.length), buffer]);
}
function decode(data: Buffer) {
    const result = new Map<number, bigint | Buffer>();
    let position = 0;
    const read = () => {
        let n = 0n,
            shift = 0n;
        for (;;) {
            const b = data[position++];
            assert(b !== undefined);
            n |= BigInt(b & 127) << shift;
            if (!(b & 128)) return n;
            shift += 7n;
        }
    };
    while (position < data.length) {
        const key = Number(read()),
            wire = key & 7;
        if (!wire) result.set(key >> 3, read());
        else if (wire === 2) {
            const n = Number(read());
            result.set(key >> 3, data.subarray(position, position + n));
            position += n;
        } else if (wire === 1 || wire === 5) {
            const n = wire === 1 ? 8 : 4;
            result.set(key >> 3, data.subarray(position, position + n));
            position += n;
        } else throw Error(`invalid wire ${wire}`);
    }
    return result;
}
/** code 为 null 时只要求请求被拒绝。 */
async function request(method: string, path: string, body: unknown, code: number | null = 0) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    if (code === null) assert.notEqual(reply.code, 0, `${method} ${path} must be rejected`);
    else assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    return reply;
}
function imei() {
    const base = '98' + String(Math.floor(Math.random() * 1e12)).padStart(12, '0');
    let sum = 0;
    for (let i = 0; i < 14; i++) {
        let n = Number(base[i]) * (i % 2 ? 2 : 1);
        if (n > 9) n -= 9;
        sum += n;
    }
    return base + String((10 - (sum % 10)) % 10);
}

interface Node {
    id: string;
    imei: string;
    name: string;
    socket?: WebSocket;
    epoch: bigint;
    sequence: bigint;
    items: Buffer[];
}

const envelope = (node: Node, tag: number, payload: Buffer) =>
    Buffer.concat([
        field(1, 6),
        field(2, bytes(crypto.randomUUID())),
        field(3, bytes(node.id)),
        field(4, bytes(platform)),
        field(5, node.epoch),
        field(6, Date.now()),
        field(8, node.sequence++),
        field(tag, payload),
    ]);

// Capability report as deployed firmware sends it; level is omitted by 0.3.44-era firmware.
function reportCapability(node: Node, level?: number) {
    const serial = field(
        2,
        Buffer.concat([field(1, '/dev/ttyS1'), field(2, 'RS485'), field(3, 1), field(4, 1)])
    );
    node.socket!.send(
        envelope(
            node,
            26,
            Buffer.concat([
                field(7, Buffer.from([2])),
                serial,
                field(10, 1),
                ...(level === undefined ? [] : [field(13, level)]),
            ])
        )
    );
}

async function connect(node: Node, level?: number) {
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status) VALUES(${node.id},${platform},${node.imei},${node.name},'approved')`;
    await redis.send('SET', [`iot:edge:auth:${node.imei}`, `${node.id}|approved`]);
    const socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    node.socket = socket;
    const hello = Promise.withResolvers<void>();
    const timer = setTimeout(() => hello.reject(Error('Hello timeout')), 10000);
    socket.onopen = () =>
        socket.send(
            envelope(
                node,
                20,
                Buffer.concat([
                    field(1, node.imei),
                    field(2, 'Ebyte T113-I ECM30'),
                    field(3, node === current ? '0.3.89' : '0.3.70'),
                    field(11, 1),
                    field(23, 1),
                    ...(node === current ? [field(45, 1)] : []),
                ])
            )
        );
    socket.onerror = () => hello.reject(Error('WebSocket error'));
    socket.onmessage = (event) => {
        const message = decode(Buffer.from(event.data as ArrayBuffer));
        if (message.has(21)) {
            node.epoch = message.get(5) as bigint;
            clearTimeout(timer);
            hello.resolve();
        }
        if (message.has(80)) socket.send(envelope(node, 81, message.get(80) as Buffer));
        if (message.has(31)) node.items.push(message.get(31) as Buffer);
    };
    await hello.promise;
    reportCapability(node, level);
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node.id} AND capability->>'derivedPoints'='true' AND capability->>'deviceConfig'='true'`
            ).length > 0 &&
            (
                await db`SELECT 1 FROM edge_node_serial WHERE node_id=${node.id} AND path='/dev/ttyS1' AND available`
            ).length > 0,
        `capability of ${node.name} not projected`
    );
}

const derivedExpressions = (node: Node) =>
    node.items
        .map(decode)
        .filter((item) => item.has(19))
        .map((item) => (decode(item.get(19) as Buffer).get(6) as Buffer).toString());

const tag = `derived_level_${crypto.randomUUID().slice(0, 8)}`;
const legacy: Node = {
    id: crypto.randomUUID(),
    imei: imei(),
    name: `${tag}_legacy`,
    epoch: 0n,
    sequence: 1n,
    items: [],
};
const current: Node = {
    id: crypto.randomUUID(),
    imei: imei(),
    name: `${tag}_current`,
    epoch: 0n,
    sequence: 1n,
    items: [],
};
const register = crypto.randomUUID();
const extendedFormula = 'round(scale(p, 4, 20, 0, 100), 2)';
const derived = (expression: string) => ({
    id: crypto.randomUUID(),
    name: `${tag}_scaled`,
    kind: 'expression',
    valueType: 'number',
    expression,
    inputs: [{ alias: 'p', pointId: register }],
    unit: '%',
    unitMode: 'fixed',
    maxAgeSeconds: 30,
    visible: true,
});
const modelConfig = (expression: string) => ({
    storagePolicy: 'report',
    readInterval: 1,
    byteOrder: 'BIG_ENDIAN',
    registers: [
        {
            id: register,
            name: 'current',
            registerType: 'HOLDING_REGISTER',
            dataType: 'UINT16',
            address: 0,
            quantity: 1,
        },
    ],
    derivedPoints: [derived(expression)],
});
const connection = (node: Node) => ({
    name: `${node.name}_serial`,
    edge_node_id: node.id,
    protocol: 'Modbus',
    endpoint: {
        transport: 'serial',
        interface: '/dev/ttyS1',
        baud_rate: 9600,
        data_bits: 8,
        stop_bits: 1,
        parity: 'none',
        rs485: true,
    },
    status: 'enabled',
});
const device = (name: string, model: string, node: Node, code: string) => ({
    name,
    device_code: code,
    protocol_config_id: model,
    slave_id: Number(code),
    modbus_mode: 'RTU',
    edge_connection: connection(node),
});

try {
    await until(
        async () => (await fetch(apiBase + '/internal/health/ready')).status === 200,
        'fixture not ready'
    );
    await connect(legacy);
    await connect(current, 2);
    assert.deepEqual(
        (
            await db`SELECT capability->'derivedFunctionLevel' AS level FROM edge_node WHERE id=${legacy.id}`
        )[0].level,
        1,
        'firmware without the level field must be recorded as level 1'
    );
    assert.deepEqual(
        (
            await db`SELECT capability->'derivedFunctionLevel' AS level FROM edge_node WHERE id=${current.id}`
        )[0].level,
        2
    );
    assert.equal(
        (
            await db`SELECT capability->'derivedOutputTypes' AS supported FROM edge_node WHERE id=${legacy.id}`
        )[0].supported,
        false
    );
    assert.equal(
        (
            await db`SELECT capability->'derivedOutputTypes' AS supported FROM edge_node WHERE id=${current.id}`
        )[0].supported,
        true
    );
    assert.equal(
        (await request('GET', `/v1/edge/${legacy.id}`, undefined)).data.capability
            .derivedOutputTypes,
        false
    );
    assert.equal(
        (await request('GET', `/v1/edge/${current.id}`, undefined)).data.capability
            .derivedOutputTypes,
        true
    );

    await request('POST', '/v1/protocol/configs', {
        name: `${tag}_basic`,
        protocol: 'Modbus',
        config: modelConfig('p * 2'),
    });
    await request('POST', '/v1/protocol/configs', {
        name: `${tag}_extended`,
        protocol: 'Modbus',
        config: modelConfig(extendedFormula),
    });
    const basic = (await db`SELECT id FROM protocol_config WHERE name=${`${tag}_basic`}`)[0].id;
    const extended = (await db`SELECT id FROM protocol_config WHERE name=${`${tag}_extended`}`)[0]
        .id;

    // 旧固件节点：保存使用扩展函数的边缘派生点被拒绝，且不留下设备或链路。
    const links = (await db`SELECT count(*)::int AS n FROM link WHERE edge_node_id=${legacy.id}`)[0]
        .n;
    const rejected = await request(
        'POST',
        '/v1/device',
        device(`${tag}_legacy_extended`, extended, legacy, '1'),
        18002
    );
    for (const part of [
        `${tag}_legacy_extended`,
        legacy.name,
        `${tag}_scaled`,
        'scale',
        'round(a, n)',
        '级别 2',
        '级别 1',
        '升级',
    ])
        assert(rejected.message.includes(part), `rejection must name ${part}: ${rejected.message}`);
    assert.equal(
        (await db`SELECT count(*)::int AS n FROM device WHERE name=${`${tag}_legacy_extended`}`)[0]
            .n,
        0
    );
    assert.equal(
        (await db`SELECT count(*)::int AS n FROM link WHERE edge_node_id=${legacy.id}`)[0].n,
        links,
        'rejected save must roll back its edge endpoint'
    );

    // 基础函数仍可下发到旧固件；之后把型号公式改为扩展函数、或把设备换到扩展型号均被拒绝。
    await request('POST', '/v1/device', device(`${tag}_legacy_basic`, basic, legacy, '1'));
    const legacyDevice = (await db`SELECT id FROM device WHERE name=${`${tag}_legacy_basic`}`)[0]
        .id;
    await until(
        async () => derivedExpressions(legacy).includes('p * 2'),
        'basic derived point was not delivered to legacy firmware'
    );
    const modelRejection = await request(
        'PUT',
        `/v1/protocol/configs/${basic}`,
        { config: { derivedPoints: [derived(extendedFormula)] } },
        16004
    );
    assert(
        modelRejection.message.includes(legacy.name) && modelRejection.message.includes('级别 2'),
        modelRejection.message
    );
    assert.equal(
        (
            await db`SELECT config->'derivedPoints'->0->>'expression' AS expression FROM protocol_config WHERE id=${basic}`
        )[0].expression,
        'p * 2',
        'rejected model edit was persisted'
    );
    await request(
        'PUT',
        `/v1/device/${legacyDevice}`,
        device(`${tag}_legacy_basic`, extended, legacy, '1'),
        18002
    );
    assert.equal(
        (await db`SELECT protocol_config_id::text AS id FROM device WHERE id=${legacyDevice}`)[0]
            .id,
        basic
    );
    for (const dataType of ['BOOL', 'DOUBLE', 'FLOAT64']) {
        const point = { ...derived('p'), dataType, rounding: 'round' };
        const invalid = await request(
            'POST',
            '/v1/protocol/configs',
            {
                name: `${tag}_invalid_${dataType}`,
                protocol: 'Modbus',
                config: { ...modelConfig('p'), derivedPoints: [point] },
            },
            16004
        );
        assert(
            invalid.message.includes('类型') || invalid.message.includes('整数'),
            invalid.message
        );
    }
    const typedRejection = await request(
        'PUT',
        `/v1/protocol/configs/${basic}`,
        {
            config: {
                derivedPoints: [{ ...derived('p'), dataType: 'INT16', rounding: 'truncate' }],
            },
        },
        16004
    );
    assert(
        typedRejection.message.includes('0.3.89') && typedRejection.message.includes(legacy.name),
        typedRejection.message
    );
    assert.equal(
        (
            await db`SELECT config->'derivedPoints'->0->>'dataType' AS type FROM protocol_config WHERE id=${basic}`
        )[0].type,
        null,
        'rejected type edit must not mutate model'
    );

    // 上报级别 2 的节点：可保存，配置下发包含扩展公式原文。
    await request('POST', '/v1/device', device(`${tag}_current_extended`, extended, current, '2'));
    const currentDevice = (
        await db`SELECT id FROM device WHERE name=${`${tag}_current_extended`}`
    )[0].id;
    await until(
        async () => derivedExpressions(current).includes(extendedFormula),
        'extended derived point was not delivered to level 2 firmware'
    );
    // 设备迁移到旧固件节点同样被拒绝。
    await request(
        'PUT',
        `/v1/device/${currentDevice}`,
        device(`${tag}_current_extended`, extended, legacy, '2'),
        18002
    );
    assert.equal(
        (
            await db`SELECT l.edge_node_id::text AS node FROM device d JOIN link l ON l.id=d.link_id WHERE d.id=${currentDevice}`
        )[0].node,
        current.id
    );
    const typed = { ...derived(extendedFormula), dataType: 'INT16', rounding: 'truncate' };
    await request('PUT', `/v1/protocol/configs/${extended}`, {
        config: { derivedPoints: [typed] },
    });
    await until(
        async () =>
            current.items
                .map(decode)
                .filter((item) => item.has(19))
                .some((item) => {
                    const point = decode(item.get(19) as Buffer);
                    return (
                        point.has(14) &&
                        (point.get(14) as Buffer).toString() === 'INT16' &&
                        (point.get(15) as Buffer).toString() === 'truncate'
                    );
                }),
        'typed output fields were not delivered'
    );
    await db`UPDATE edge_node SET capability=jsonb_set(capability,'{derivedOutputTypes}','false'::jsonb) WHERE id=${current.id}`;
    await request('POST', `/v1/edge/${current.id}/sync`, {}, null);
    const [typedState] =
        await db`SELECT status->'config'->>'message' AS message FROM edge_node WHERE id=${current.id}`;
    assert(
        typedState.message.includes('0.3.89'),
        'lost output capability must reject configuration, not send Double'
    );
    await db`UPDATE edge_node SET capability=jsonb_set(capability,'{derivedOutputTypes}','true'::jsonb) WHERE id=${current.id}`;

    // 固件降级为不上报级别：配置构建被拒绝并记录原因，不降级下发。
    reportCapability(current);
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${current.id} AND capability->'derivedFunctionLevel'='1'::jsonb`
            ).length > 0,
        'downgraded capability not projected'
    );
    await request('POST', `/v1/edge/${current.id}/sync`, {}, null);
    const [state] =
        await db`SELECT status->'config'->>'message' AS message FROM edge_node WHERE id=${current.id}`;
    assert(
        state.message.includes(`${tag}_current_extended`) &&
            state.message.includes('级别 2') &&
            state.message.includes('scale'),
        `rejected build reason: ${state.message}`
    );
    console.log('derived function level integration passed');
} finally {
    for (const node of [legacy, current]) node.socket?.close();
    await db`UPDATE device SET deleted_at=NOW() WHERE name LIKE ${`${tag}%`} AND deleted_at IS NULL`;
    await db`UPDATE link SET status='disabled',deleted_at=NOW() WHERE edge_node_id IN (${legacy.id}, ${current.id}) AND deleted_at IS NULL`;
    await db`UPDATE protocol_config SET deleted_at=NOW() WHERE name LIKE ${`${tag}%`} AND deleted_at IS NULL`;
    for (const node of [legacy, current]) await redis.send('DEL', [`iot:edge:auth:${node.imei}`]);
    await db.close();
    redis.close();
}
