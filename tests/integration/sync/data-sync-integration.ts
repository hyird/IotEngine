import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';

// 真实链路：HTTP 建规则 → 源设备经 EdgeNode 上报遥测 → 服务端同步规则提交指令 → EdgeNode 收到命令并回执。
const db = new Bun.SQL(databaseUrl),
    redis = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001',
    admin = ADMIN_USER_ID;
const id = () => crypto.randomUUID();
const tag = `sync_${id().slice(0, 8)}`;
const bytes = (value: string) => Buffer.from(value.replaceAll('-', ''), 'hex');
type Json = Record<string, any>;

const token = (userId) => signAccessToken(userId);
async function call(method: string, path: string, body?: unknown, actor = admin) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token(actor)}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    return { status: response.status, body: (await response.json()) as Json };
}
async function ok(method: string, path: string, body?: unknown, actor = admin) {
    const reply = await call(method, path, body, actor);
    assert.equal(reply.status, 200, `${method} ${path}: ${JSON.stringify(reply.body)}`);
    assert.equal(reply.body.code, 0, `${method} ${path}: ${JSON.stringify(reply.body)}`);
    return reply.body.data;
}
async function rejected(
    method: string,
    path: string,
    body: unknown,
    status: number,
    code: number,
    actor = admin
) {
    const reply = await call(method, path, body, actor);
    assert.equal(reply.status, status, `${method} ${path}: ${JSON.stringify(reply.body)}`);
    assert.equal(reply.body.code, code, `${method} ${path}: ${JSON.stringify(reply.body)}`);
    return reply.body;
}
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
function field(number: number, value: bigint | number | string | Buffer) {
    if (typeof value === 'bigint' || typeof value === 'number')
        return Buffer.concat([integer(number * 8), integer(value)]);
    const buffer = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(number * 8 + 2), integer(buffer.length), buffer]);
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

const node = id(),
    offlineNode = id(),
    identity = imei();
// 同一链路内设备地址唯一；每个设备使用自己的边缘链路。
const link = id(),
    targetLink = id(),
    manualLink = id(),
    offlineLink = id();
const source = id(),
    target = id(),
    manual = id(),
    offline = id();
const pointA = id(),
    pointB = id(),
    derived = id();
const denied = id(),
    limited = id(),
    limitedRole = id();
const received = new Map<number, Buffer[]>();
let socket: WebSocket | undefined,
    sequence = 1n,
    epoch = 0n,
    model = '';
const envelope = (number: number, payload: Buffer, messageId = id()) =>
    Buffer.concat([
        field(1, 6),
        field(2, bytes(messageId)),
        field(3, bytes(node)),
        field(4, bytes(platform)),
        field(5, epoch),
        field(6, Date.now()),
        field(8, sequence++),
        field(number, payload),
    ]);
const reportValue = (point: string, value: number) =>
    field(
        9,
        Buffer.concat([
            field(1, point),
            field(2, 'A'),
            field(3, ''),
            field(4, Buffer.concat([field(1, 3), field(4, value)])),
        ])
    );
// MC = 4；observed_at_ms 是设备采集时间，迟到判定以它为准。
function report(device: string, value: number, observedAtMs = Date.now(), recordId = id()) {
    const record = Buffer.concat([
        field(1, bytes(recordId)),
        field(2, bytes(device)),
        field(3, bytes(link)),
        field(4, 4),
        field(5, 'POLL'),
        field(7, 'UP'),
        field(8, observedAtMs),
        reportValue(pointA, value),
        field(14, Buffer.from([1, 2])),
        field(15, bytes(recordId)),
        field(17, 1),
        field(18, bytes(id())),
    ]);
    return { recordId, wire: envelope(40, field(1, record)) };
}
const commands = () => (received.get(50) ?? []).map(decode);
const commandValue = (command: Map<number, bigint | Buffer>) => {
    const value = decode(command.get(3) as Buffer);
    return {
        element: (value.get(1) as Buffer).toString(),
        value: (decode(value.get(2) as Buffer).get(6) as Buffer).toString(),
    };
};
// 网关每个会话只允许一条在途命令。模拟节点逐条返回实际写入值，不能等超时让路。
function readback(command: Map<number, bigint | Buffer>) {
    const { element, value } = commandValue(command);
    const number = Number(value);
    let scalar: Buffer;
    if (Number.isSafeInteger(number)) {
        scalar = Buffer.concat([field(1, 3), field(4, number)]);
    } else {
        const encoded = Buffer.alloc(9);
        encoded[0] = 5 * 8 + 1;
        encoded.writeDoubleLE(number, 1);
        scalar = Buffer.concat([field(1, 4), encoded]);
    }
    return envelope(
        52,
        Buffer.concat([
            field(1, command.get(1) as Buffer),
            field(2, 3),
            field(3, 'readback verified'),
            field(
                4,
                Buffer.concat([field(1, element), field(2, 'B'), field(3, ''), field(4, scalar)])
            ),
            field(5, 0),
            field(6, Date.now()),
            field(7, command.get(2) as Buffer),
        ])
    );
}
const state = async (rule: string) =>
    (
        await db`SELECT synced_source AS source_value, synced_target AS target_value, synced_command_id::text AS command,
    synced_status AS status, synced_error AS error, synced_clamped AS clamped, synced_at FROM data_sync_rule WHERE id=${rule}`
    )[0];
const sources = async () =>
    (await db`SELECT sync_sources FROM telemetry_state WHERE device_id=${source}`)[0].sync_sources;
async function sampleAcknowledged(recordId: string) {
    const key = bytes(recordId).toString('hex');
    await until(
        () =>
            (received.get(41) ?? []).some(
                (ack) => (decode(ack).get(1) as Buffer).toString('hex') === key
            ),
        `telemetry ${recordId} was not acknowledged`
    );
}
// 确认表示样本已提交；同步在提交后异步执行，留出判定时间再断言没有写入。
async function processed(recordId: string) {
    await sampleAcknowledged(recordId);
    await Bun.sleep(300);
}
// 样本时间取过去的固定时钟偏移，确保设备时间不被接收时间截断，重放时观测时间不变。
const clock = Date.now() - 120000;
async function send(value: number, offsetMs: number, recordId = id()) {
    const sample = report(source, value, clock + offsetMs, recordId);
    socket!.send(sample.wire);
    return sample;
}
// 规则变更经通知异步生效。
const ruleChanges = await watchTopic(redisUrl, 'sync');
const commandChanges = await watchTopic(redisUrl, 'command');
const rulesApplied = () => ruleChanges.changed();
const rulePayload = (overrides: Json = {}) => ({
    name: `${tag}-a`,
    source_device_id: source,
    source_point_id: pointA,
    target_device_id: target,
    target_point_id: pointB,
    expression: 'x * 2 + 1',
    deadband: 5,
    status: 'enabled',
    ...overrides,
});

try {
    await ensureAuthSession(db, admin);
    await until(
        async () => (await fetch(apiBase + '/internal/health/ready')).status === 200,
        'fixture workers are not ready'
    );
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status,capability) VALUES(${offlineNode},${platform},${imei()},'approved','{"derivedPoints":true}'::jsonb)`;
    socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('Hello timeout')), 10000);
        socket!.onopen = () =>
            socket!.send(
                envelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'fixture'),
                        field(3, '0.3.70'),
                        field(23, 1),
                        field(36, 1),
                    ])
                )
            );
        socket!.onerror = () => reject(Error('WebSocket error'));
        socket!.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                epoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) socket!.send(envelope(81, message.get(80) as Buffer));
            for (const number of [31, 32, 41, 50])
                if (message.has(number)) {
                    const queue = received.get(number) ?? [];
                    queue.push(message.get(number) as Buffer);
                    received.set(number, queue);
                    if (number === 50) socket!.send(readback(decode(message.get(50) as Buffer)));
                }
        };
    });
    socket.send(
        envelope(26, Buffer.concat([field(7, Buffer.from([1, 2, 3, 4, 5, 6])), field(10, 1)]))
    );
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->'protocols' ? 'MC' AND capability->>'derivedPoints'='true'`
            ).length > 0,
        'capabilities not persisted'
    );

    const point = (pointId: string, name: string, address: number) => ({
        id: pointId,
        name,
        unit: '',
        writable: true,
        dataType: 'UINT16',
        area: 'D',
        address,
        bit: 0,
        byteOrder: 'LITTLE_ENDIAN',
    });
    const config = {
        storagePolicy: 'report',
        readInterval: 1,
        connection: { frame: '4E', network: 2 },
        points: [point(pointA, 'A', 100), point(pointB, 'B', 101)],
        derivedPoints: [
            {
                id: derived,
                name: 'B double',
                kind: 'expression',
                valueType: 'number',
                expression: 'x * 2',
                inputs: [{ alias: 'x', pointId: pointB }],
                unit: '',
                unitMode: 'fixed',
                maxAgeSeconds: 300,
                visible: true,
            },
        ],
    };
    await ok('POST', '/v1/protocols', { name: tag, protocol: 'MC', config });
    model = (await db`SELECT id::text AS id FROM protocol_config WHERE name=${tag}`)[0].id;
    const endpoint = (port: number) => ({
        transport: 'tcp',
        interface: 'lo',
        mode: 'TCP Client',
        ip: '127.0.0.1',
        port,
    });
    for (const [linkId, name, owner, port] of [
        [link, tag, node, 5014],
        [targetLink, `${tag}-target`, node, 5015],
        [manualLink, `${tag}-manual`, node, 5016],
        [offlineLink, `${tag}-offline`, offlineNode, 5014],
    ] as const) {
        await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,edge_node_id,created_by) VALUES(${linkId},${name},'MC',${endpoint(port)}::jsonb,'enabled','edge',${owner},${admin})`;
    }
    for (const [device, code, params, deviceLink] of [
        [source, '000000000101', { remote_control: true }, link],
        [target, '000000000102', { remote_control: true }, targetLink],
        [manual, '000000000103', { remote_control: false }, manualLink],
        [offline, '000000000104', { remote_control: true }, offlineLink],
    ] as const) {
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by) VALUES(${device},${`${tag}-${code}`},${deviceLink},${model},${{ device_code: code, ...params }}::jsonb,${admin})`;
    }
    // SQL 夹具绕过设备接口；保存协议触发边缘配置下发。首报之前也应能直接读取完整点位目录。
    await ok('PUT', `/v1/protocols/${model}`, { config });
    for (const device of [source, target, manual, offline]) {
        const detail = await ok('GET', `/v1/devices/${device}`);
        assert.deepEqual(
            detail.elements.map((point: Json) => [point.id, point.name, point.quality]),
            [
                [pointA, 'A', 'missing'],
                [pointB, 'B', 'missing'],
                [derived, 'B double', 'missing'],
            ],
            `incomplete point catalog for ${device}`
        );
    }
    const acknowledged = new Set<bigint>();
    await until(async () => {
        for (const commit of (received.get(32) ?? []).map(decode)) {
            const revision = commit.get(1) as bigint;
            if (!acknowledged.has(revision)) {
                acknowledged.add(revision);
                socket!.send(
                    envelope(
                        33,
                        Buffer.concat([field(1, revision), field(2, commit.get(2) as Buffer)])
                    )
                );
            }
        }
        const configured = new Set(
            (received.get(31) ?? [])
                .map(decode)
                .filter((item) => item.has(11))
                .map((item) => (decode(item.get(11) as Buffer).get(1) as Buffer).toString('hex'))
        );
        const [row] =
            await db`SELECT status->'config'->>'state' AS state, status->'config'->>'activeVersion' AS active, status->'config'->>'desiredVersion' AS desired FROM edge_node WHERE id=${node}`;
        return (
            configured.has(bytes(source).toString('hex')) &&
            configured.has(bytes(target).toString('hex')) &&
            row?.state === 'applied' &&
            row.active === row.desired
        );
    }, 'edge configuration of both devices was not applied');
    console.log('PASS edge fixture applied source and target device configuration');

    // 接口权限：无权限账号全部 403；有接口权限但无设备权限时业务权限 fail closed。
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${denied},${denied},'unused-test-password')`;
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${limited},${limited},'unused-test-password')`;
    await ensureAuthSession(db, denied);
    await ensureAuthSession(db, limited);
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${limitedRole},${limitedRole},${limitedRole},'["iot:sync:query","iot:sync:add","iot:sync:edit","iot:sync:delete","iot:device:command"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${id()},${limited},${limitedRole})`;
    for (const [method, path] of [
        ['GET', '/v1/sync/rules'],
        ['GET', `/v1/sync/points?device_id=${source}`],
        ['POST', '/v1/sync/rules'],
        ['PUT', `/v1/sync/rules/${source}`],
        ['DELETE', `/v1/sync/rules/${source}`],
    ] as const) {
        await rejected(
            method,
            path,
            method === 'GET' || method === 'DELETE' ? undefined : rulePayload(),
            403,
            11007,
            denied
        );
    }
    await rejected(
        'POST',
        '/v1/sync/rules',
        rulePayload({ name: `${tag}-limited` }),
        404,
        18001,
        limited
    );
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by) VALUES(${id()},'user',${limited},'device',${source},'["read"]'::jsonb,${admin})`;
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by) VALUES(${id()},'user',${limited},'device',${target},'["read"]'::jsonb,${admin})`;
    await rejected(
        'POST',
        '/v1/sync/rules',
        rulePayload({ name: `${tag}-limited` }),
        403,
        18005,
        limited
    );
    await rejected('GET', `/v1/sync/points?device_id=${offline}`, undefined, 404, 18001, limited);
    console.log(
        'PASS sync routes require iot:sync permissions; source view and target operate access fail closed'
    );

    const sourcePoints = (await ok('GET', `/v1/sync/points?device_id=${source}`)) as Json[];
    assert.deepEqual(
        sourcePoints.map((item) => [item.id, item.kind, item.writable]).sort(),
        [
            [pointA, 'native', true],
            [pointB, 'native', true],
            [derived, 'derived', false],
        ].sort()
    );

    // 保存校验。
    await rejected(
        'POST',
        '/v1/sync/rules',
        rulePayload({ target_device_id: source, target_point_id: pointA }),
        400,
        22004
    );
    await rejected('POST', '/v1/sync/rules', rulePayload({ target_point_id: derived }), 400, 22004);
    await rejected('POST', '/v1/sync/rules', rulePayload({ source_point_id: id() }), 400, 22004);
    await rejected('POST', '/v1/sync/rules', rulePayload({ target_point_id: id() }), 400, 22004);
    await rejected('POST', '/v1/sync/rules', rulePayload({ expression: 'x + y' }), 400, 22006);
    await rejected('POST', '/v1/sync/rules', rulePayload({ expression: 'x +' }), 400, 22006);
    await rejected('POST', '/v1/sync/rules', rulePayload({ deadband: -1 }), 400, 22001);
    await rejected(
        'POST',
        '/v1/sync/rules',
        rulePayload({ lower_limit: 10, upper_limit: 5 }),
        400,
        22001
    );
    await rejected('POST', '/v1/sync/rules', rulePayload({ lower_limit: '1' }), 400, 22001);
    await rejected('POST', '/v1/sync/rules', rulePayload({ target_device_id: manual }), 403, 18005);
    await ok('POST', '/v1/sync/rules', rulePayload());
    const [rule] =
        await db`SELECT id::text AS id FROM data_sync_rule WHERE name=${`${tag}-a`} AND deleted_at IS NULL`;
    await rejected(
        'POST',
        '/v1/sync/rules',
        rulePayload({
            source_device_id: target,
            target_device_id: manual,
            target_point_id: pointA,
            status: 'disabled',
        }),
        409,
        22003
    );
    // 直接回路：target.B → source.A；派生回路：target.B 的派生点 → source.A（A 写入 → B 变化 → 派生点变化）。
    await rejected(
        'POST',
        '/v1/sync/rules',
        rulePayload({
            name: `${tag}-loop`,
            source_device_id: target,
            source_point_id: pointB,
            target_device_id: source,
            target_point_id: pointA,
        }),
        409,
        22005
    );
    await rejected(
        'POST',
        '/v1/sync/rules',
        rulePayload({
            name: `${tag}-derived-loop`,
            source_device_id: target,
            source_point_id: derived,
            target_device_id: source,
            target_point_id: pointA,
        }),
        409,
        22005
    );
    // 可见范围：源、目标设备均可查看即可见；撤销任一设备访问后不可见。
    const visibleTo = async (actor: string) =>
        (await ok('GET', '/v1/sync/rules', undefined, actor)).list.some(
            (item: Json) => item.id === rule.id
        );
    assert.equal(await visibleTo(limited), true, 'rule hidden although both devices are visible');
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${limited} AND resource_type='device' AND resource_id=${target}`;
    assert.equal(await visibleTo(limited), false, 'rule visible without target device access');
    const taskGrant = id();
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
        VALUES(${taskGrant},'user',${limited},'sync_task',${rule.id},'["read"]'::jsonb,${admin})`;
    assert.equal(
        await visibleTo(limited),
        true,
        'an explicit rule grant must not require both devices'
    );
    await rejected('GET', `/v1/sync/points?device_id=${target}`, undefined, 404, 18001, limited);
    await db`DELETE FROM sys_resource_grant WHERE id=${taskGrant}`;
    assert.equal(await visibleTo(limited), false, 'revoked rule grant still allows access');
    console.log(
        'PASS rule validation: distinct points, writable native target, formula, deadband, write limits, remote control, unique name, direct and derived cycles'
    );

    // 源值变化 → 目标设备收到公式结果的写指令，状态与命令记录一致。
    await rulesApplied();
    const first = await send(20, 0);
    await until(
        async () => commands().length === 1,
        'target device did not receive the sync command'
    );
    const command = commands()[0];
    assert(
        (command.get(2) as Buffer).equals(bytes(target)),
        'sync command was sent to the wrong device'
    );
    assert.deepEqual(commandValue(command), { element: pointB, value: '41' });
    const commandId = [...(command.get(1) as Buffer)]
        .map((byte) => byte.toString(16).padStart(2, '0'))
        .join('')
        .replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, '$1-$2-$3-$4-$5');
    await until(
        async () => (await state(rule.id))?.status === 'SUBMITTED',
        'sync state was not recorded'
    );
    const submitted = await state(rule.id);
    assert.equal(submitted.source_value, '20');
    assert.equal(submitted.target_value, '41');
    assert.equal(submitted.command, commandId);
    await until(
        () => commandChanges.payloads.some((ids) => ids.split(',').includes(commandId)),
        'committed synchronization command was not published to the live view'
    );
    const [operation] =
        await db`SELECT o.device_id::text AS device, o.elements, r.actor, r.idempotency_key::text AS key
        FROM command_operation o JOIN command_request r ON r.id=o.request_id WHERE o.id=${commandId}`;
    assert.equal(operation.device, target);
    assert.deepEqual(operation.elements, [{ elementId: pointB, value: '41' }]);
    assert.equal(operation.actor, `data-sync:${rule.id}`);
    const [revision] =
        await db`SELECT floor(extract(epoch FROM updated_at)*1000000)::bigint::text AS value FROM data_sync_rule WHERE id=${rule.id}`;
    const hash = createHash('sha256')
        .update(`data-sync:${rule.id}:${revision.value}:${first.recordId}`)
        .digest('hex');
    assert.equal(
        operation.key,
        `${hash.slice(0, 8)}-${hash.slice(8, 12)}-5${hash.slice(13, 16)}-8${hash.slice(17, 20)}-${hash.slice(20, 32)}`,
        'idempotency key is not derived from rule and source message'
    );
    await until(
        async () =>
            (await db`SELECT status FROM command_operation WHERE id=${commandId}`)[0]?.status ===
            'SUCCEEDED',
        'sync command result was not recorded'
    );
    const listed = (await ok('GET', `/v1/sync/rules?keyword=${tag}`)).list.find(
        (item: Json) => item.id === rule.id
    );
    assert.equal(listed.source_point_name, 'A');
    assert.equal(listed.target_point_name, 'B');
    assert.equal(listed.last_source_value, '20');
    assert.equal(listed.last_target_value, '41');
    assert.equal(listed.sync_status, 'SUBMITTED');
    assert.equal(listed.command_status, 'SUCCEEDED');
    assert.equal(typeof listed.last_synced_at, 'string');
    console.log(
        'PASS source change writes the formula result through the device command chain and records state and command'
    );

    // 死区内不写；迟到样本跳过；超出死区再次写入。
    const inside = await send(23, 1000);
    await processed(inside.recordId);
    assert.equal(commands().length, 1, 'change inside deadband was written');
    assert.equal(
        (await state(rule.id)).source_value,
        '20',
        'deadband sample moved the synced baseline'
    );
    const insideSources = await sources();
    assert.equal(insideSources[rule.id].value, '23', 'deadband hid a changed recovery value');
    await sampleAcknowledged((await send(23, 1050)).recordId);
    assert.deepEqual(
        await sources(),
        insideSources,
        'an equal deadband sample rewrote its recovery key'
    );
    const late = await send(500, -60000);
    await processed(late.recordId);
    assert.equal(commands().length, 1, 'late sample was written');
    await send(30, 2000);
    await until(async () => commands().length === 2, 'change beyond deadband was not written');
    assert.deepEqual(commandValue(commands()[1]), { element: pointB, value: '61' });
    await until(
        async () => (await state(rule.id)).source_value === '30',
        'beyond-deadband sample state missing'
    );
    console.log(
        'PASS deadband suppresses small changes, late samples are skipped and larger changes are written'
    );

    const beforeRename = await state(rule.id);
    const saved = await sources();
    assert.equal(saved[rule.id].value, '30');
    await ok('PUT', `/v1/sync/rules/${rule.id}`, rulePayload({ name: `${tag}-renamed` }));
    assert.deepEqual(await state(rule.id), beforeRename, 'renaming a rule erased its baseline');
    assert.deepEqual(await sources(), saved, 'renaming a rule discarded a valid recovery key');
    await rulesApplied();
    await sampleAcknowledged((await send(30, 2500)).recordId);
    assert.deepEqual(await sources(), saved, 'rebinding an unchanged rule lost the stored source');

    // 禁用不写；重新启用后下一样本重新建立基线并写入。
    await ok('PUT', `/v1/sync/rules/${rule.id}`, rulePayload({ status: 'disabled' }));
    assert.equal((await state(rule.id)).status, 'IDLE', 'rule update did not clear sync state');
    assert.equal(await sources(), null, 'disabled rule retained its recovery key');
    await rulesApplied();
    const whileDisabled = await send(80, 3000);
    await processed(whileDisabled.recordId);
    assert.equal(commands().length, 2, 'disabled rule wrote a command');
    assert.equal((await state(rule.id)).status, 'IDLE', 'disabled rule recorded state');
    // 重新启用并设置上下限：公式结果 161 在写入前截断为上限 100，状态与列表标记已限幅。
    await ok('PUT', `/v1/sync/rules/${rule.id}`, rulePayload({ lower_limit: 0, upper_limit: 100 }));
    await rulesApplied();
    await send(80, 4000);
    await until(async () => commands().length === 3, 're-enabled rule did not write');
    assert.deepEqual(commandValue(commands()[2]), { element: pointB, value: '100' });
    await until(
        async () => (await state(rule.id))?.target_value === '100',
        'clamped sync state was not recorded'
    );
    assert.equal((await state(rule.id)).clamped, true, 'clamped write was not marked');
    const limitedRule = (await ok('GET', `/v1/sync/rules?keyword=${tag}`)).list.find(
        (item: Json) => item.id === rule.id
    );
    assert.equal(limitedRule.lower_limit, 0);
    assert.equal(limitedRule.upper_limit, 100);
    assert.equal(limitedRule.clamped, true);
    // PUT 完整替换：null 清空上下限，同时清空同步状态。
    await ok(
        'PUT',
        `/v1/sync/rules/${rule.id}`,
        rulePayload({ lower_limit: null, upper_limit: null })
    );
    const [cleared] =
        await db`SELECT lower_limit, upper_limit FROM data_sync_rule WHERE id=${rule.id}`;
    assert.deepEqual(
        [cleared.lower_limit, cleared.upper_limit],
        [null, null],
        'null did not clear the write limits'
    );
    assert.equal((await state(rule.id)).status, 'IDLE', 'limit update did not clear sync state');
    const unlimitedRule = (await ok('GET', `/v1/sync/rules?keyword=${tag}`)).list.find(
        (item: Json) => item.id === rule.id
    );
    assert.equal(
        'lower_limit' in unlimitedRule || 'upper_limit' in unlimitedRule,
        false,
        'cleared limits were listed'
    );
    assert.equal(unlimitedRule.clamped, false);
    console.log(
        'PASS disabled rules do not write; re-enabling resynchronizes; write limits clamp before conversion and clear with null'
    );

    // 目标离线：记录失败，不重试；同值样本不再尝试。
    await ok(
        'POST',
        '/v1/sync/rules',
        rulePayload({
            name: `${tag}-offline`,
            target_device_id: offline,
            expression: 'x',
            deadband: 0,
        })
    );
    const [offlineRule] =
        await db`SELECT id::text AS id FROM data_sync_rule WHERE name=${`${tag}-offline`} AND deleted_at IS NULL`;
    await rulesApplied();
    await send(90, 5000);
    await until(async () => commands().length === 4, 'source rule did not write the 90 sample');
    assert.deepEqual(commandValue(commands()[3]), { element: pointB, value: '181' });
    await until(
        async () => (await state(rule.id))?.target_value === '181',
        'unlimited sync state missing'
    );
    assert.equal((await state(rule.id)).clamped, false, 'unclamped write was marked as clamped');
    await until(
        async () => (await state(offlineRule.id))?.status === 'FAILED',
        'offline target failure was not recorded'
    );
    const failure = await state(offlineRule.id);
    assert(
        failure.error.length > 0 && failure.command === null,
        `offline failure lacks an error: ${JSON.stringify(failure)}`
    );
    const beforeRepeat = await sources();
    const repeated = await send(90, 6000);
    await processed(repeated.recordId);
    assert.deepEqual(
        await sources(),
        beforeRepeat,
        'an equal source refreshed submitted or rejected rules'
    );
    const afterRepeat = await state(offlineRule.id);
    assert.equal(
        String(afterRepeat.synced_at),
        String(failure.synced_at),
        'unchanged value retried a failed write'
    );
    assert.equal(
        (await db`SELECT count(*)::int AS count FROM command_request WHERE device_id=${offline}`)[0]
            .count,
        0
    );
    console.log('PASS offline target records the failure without a retry storm');

    // 同步公式由平台计算，可使用扩展函数库：scale(90, 0, 200, 0, 100) = 45，bitand(90, 3) = 2。
    await ok(
        'PUT',
        `/v1/sync/rules/${rule.id}`,
        rulePayload({
            expression: 'round(scale(x, 0, 200, 0, 100), 0) + bitand(x, 3)',
            deadband: 0,
        })
    );
    await rulesApplied();
    const rebound = await send(90, 6500);
    await until(async () => commands().length === 5, 'extended-function rule did not write');
    assert.deepEqual(commandValue(commands()[4]), { element: pointB, value: '47' });
    await until(
        async () => (await state(rule.id)).target_value === '47',
        'extended-function sync state missing'
    );
    const reboundSources = await sources();
    assert.equal(
        reboundSources[rule.id].frame,
        rebound.recordId,
        'a changed revision reused a stale key'
    );
    assert.deepEqual(
        reboundSources[offlineRule.id],
        beforeRepeat[offlineRule.id],
        'rebinding a sibling replaced an unchanged recovery key'
    );
    console.log('PASS sync formulas evaluate the extended function library');

    const waitingForSubmission = (tx: Bun.TransactionSQL, phase: string) =>
        until(
            async () =>
                (
                    await tx`SELECT EXISTS (
                        SELECT 1 FROM pg_locks WHERE relation='data_sync_rule'::regclass
                        AND mode='RowShareLock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
                    ) AS waiting`
                )[0].waiting,
            `sync submission did not reach the ${phase} lock`,
            5000
        );

    // 在规则行锁前回落：只处理最新值；在目标设备行锁前回落：旧命令已在提交，须补写。
    for (const [phase, offset, expected] of [
        ['rule', 6600, 6],
        ['target', 6800, 8],
        ['revision', 6950, 9],
    ] as const) {
        const previous = (await state(rule.id)).command;
        await db.begin(async (tx) => {
            if (phase === 'rule') {
                // 另一写入者改变了库中基线，回到内存基线 90 也要在锁内与 110 比较。
                await tx`UPDATE data_sync_rule SET synced_source='110' WHERE id=${rule.id}`;
            } else if (phase === 'target') {
                await tx`SELECT id FROM device WHERE id=${target} FOR UPDATE`;
            } else {
                // 规则仍启用、源和目标不变，但旧版本的 120 不能套用新公式。
                await tx`UPDATE data_sync_rule SET expression='x * 3', updated_at=clock_timestamp(),
                    synced_source=NULL, synced_target=NULL, synced_status='IDLE',
                    synced_command_id=NULL, synced_at=NULL WHERE id=${rule.id}`;
            }
            await send(120, offset);
            await waitingForSubmission(tx, phase);
            if (phase === 'rule') {
                await until(
                    async () => (await state(offlineRule.id)).source_value === '120',
                    'an independent target waited for the first rule lock'
                );
                const waiting = await sources();
                await sampleAcknowledged((await send(120, offset + 10)).recordId);
                assert.deepEqual(
                    await sources(),
                    waiting,
                    'a duplicate changed the waiting candidate'
                );
            }
            if (phase !== 'revision') {
                const recovery = await send(90, offset + 50);
                await sampleAcknowledged(recovery.recordId);
                if (phase === 'rule') {
                    await until(
                        async () => (await state(offlineRule.id)).source_value === '90',
                        'new work waited for a batch join behind another target'
                    );
                    const returned = await sources();
                    assert.equal(
                        returned[rule.id].frame,
                        recovery.recordId,
                        'a return during lock acquisition was not persisted'
                    );
                }
            }
        });
        if (phase === 'revision') {
            // 锁内的 SQL 只模拟并发版本冲突；提交真实配置事件后才切换内存路由。
            await ok(
                'PUT',
                `/v1/sync/rules/${rule.id}`,
                rulePayload({ expression: 'x', deadband: 0 })
            );
            await rulesApplied();
            await send(90, offset + 25);
        }
        await until(async () => {
            const latest = await state(rule.id);
            return latest.source_value === '90' && latest.command && latest.command !== previous;
        }, `return to the previous value during the ${phase} lock was lost`);
        const [row] =
            await db`SELECT count(*)::int AS count FROM command_request WHERE actor=${`data-sync:${rule.id}`}`;
        assert.equal(row.count, expected, `unexpected writes at the ${phase} lock`);
    }
    assert.equal((await state(rule.id)).target_value, '90', 'new rule used the old formula');
    await until(() => commands().length === 9, 'recovery commands were not delivered');
    console.log('PASS pending and in-flight writes converge on the latest committed source value');

    // 同一目标的两条规则，后一条在等锁时前一条必须已独立提交，且仍能接收新候选。
    await ok('DELETE', `/v1/sync/rules/${offlineRule.id}`);
    assert.deepEqual(
        Object.keys(await sources()),
        [rule.id],
        'deleted sibling recovery key survived'
    );
    await ok(
        'POST',
        '/v1/sync/rules',
        rulePayload({
            name: `${tag}-peer`,
            target_point_id: pointA,
            expression: 'x + 1',
            deadband: 0,
        })
    );
    const [peer] =
        await db`SELECT id::text AS id FROM data_sync_rule WHERE name=${`${tag}-peer`} AND deleted_at IS NULL`;
    await rulesApplied();
    const [early, blocked] = [rule.id, peer.id].sort();
    await db.begin(async (tx) => {
        await tx`SELECT id FROM data_sync_rule WHERE id=${blocked} FOR UPDATE`;
        await send(120, 7000);
        await waitingForSubmission(tx, 'second rule');
        const [committed] =
            await tx`SELECT synced_source FROM data_sync_rule WHERE id=${early} FOR UPDATE NOWAIT`;
        assert.equal(committed.synced_source, '120', 'the first rule did not commit independently');
        const latest = await send(100, 7050);
        await sampleAcknowledged(latest.recordId);
    });
    await until(
        async () =>
            (await state(rule.id)).source_value === '100' &&
            (await state(peer.id)).source_value === '100' &&
            commands().length === 12,
        'rules sharing a target did not converge after the second lock was released'
    );
    assert.equal((await state(rule.id)).target_value, '100');
    assert.equal((await state(peer.id)).target_value, '101');
    assert.deepEqual(
        commands()
            .slice(9)
            .map(commandValue)
            .map(({ element, value }) => [element, value])
            .sort(),
        [
            [pointA, '101'],
            [pointB, '100'],
            early === rule.id ? [pointB, '120'] : [pointA, '121'],
        ].sort()
    );
    console.log(
        'PASS shared targets retain independent commits and the latest update during a sibling lock'
    );

    const previousSources = await sources();
    assert.deepEqual(Object.keys(previousSources).sort(), [rule.id, peer.id].sort());
    await ok(
        'PUT',
        `/v1/sync/rules/${peer.id}`,
        rulePayload({
            name: `${tag}-peer`,
            source_device_id: manual,
            target_point_id: pointA,
            expression: 'x + 1',
            deadband: 0,
        })
    );
    assert.deepEqual(await sources(), { [rule.id]: previousSources[rule.id] });
    await ok('DELETE', `/v1/sync/rules/${peer.id}`);
    await rulesApplied();

    // 旧路由的快照写入等在剪枝事务后面。即使它在旧快照上开始执行，也不能把键补回去。
    const staleId = id();
    await db.begin(async (tx) => {
        await tx`UPDATE data_sync_rule SET expression='x + 5', updated_at=clock_timestamp() WHERE id=${rule.id}`;
        await tx`UPDATE telemetry_state SET sync_sources=NULL WHERE device_id=${source}`;
        await send(125, 7100, staleId);
        await until(
            async () =>
                (
                    await tx`SELECT EXISTS (
                        SELECT FROM pg_locks WHERE relation='telemetry_state'::regclass
                        AND mode='RowExclusiveLock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
                    ) AS waiting`
                )[0].waiting,
            'old route did not reach the locked telemetry state',
            5000
        );
    });
    await sampleAcknowledged(staleId);
    assert.equal(await sources(), null, 'the old revision was restored after pruning');
    await ok('PUT', `/v1/sync/rules/${rule.id}`, rulePayload({ expression: 'x / 2', deadband: 0 }));
    await rulesApplied();

    // 首次预取还是整数模型。等到提交已开始、目标设备锁还未取得时切换浮点点位。
    await db.begin(async (tx) => {
        await tx`SELECT id FROM device WHERE id=${target} FOR UPDATE`;
        await send(25, 7150);
        await waitingForSubmission(tx, 'target model');
        await tx`UPDATE protocol_config SET config=jsonb_set(config, '{points,1,dataType}', '"FLOAT32"'::jsonb),
            updated_at=clock_timestamp() WHERE id=${model}`;
    });
    await until(() => commands().length === 13, 'a changed target model blocked synchronization');
    assert.deepEqual(commandValue(commands()[12]), { element: pointB, value: '12.5' });
    assert.equal(
        (await state(rule.id)).target_value,
        '12.5',
        'the old integer model rounded first'
    );

    // 让提交在源行上等待。采集目录尚未刷新时，不能为已经删除的源设备写物理命令。
    const removedId = id();
    try {
        await db.begin(async (tx) => {
            await tx`UPDATE device SET deleted_at=clock_timestamp() WHERE id=${source}`;
            await send(27, 7200, removedId);
            await sampleAcknowledged(removedId);
            await waitingForSubmission(tx, 'source removal');
        });
        // 提交方仍持有规则行锁；等它完成后检查持久化命令，而非按估计的派发时长等待。
        const [unchanged] =
            await db`SELECT synced_source FROM data_sync_rule WHERE id=${rule.id} FOR UPDATE`;
        assert.equal(unchanged.synced_source, '25');
        const [requests] =
            await db`SELECT count(*)::int AS count FROM command_request WHERE device_id=${target}`;
        assert.equal(requests.count, 13, 'a removed source wrote a command');
        assert.equal(commands().length, 13);
    } finally {
        await db`UPDATE device SET deleted_at=NULL WHERE id=${source}`;
    }

    // 删除后不再写入。
    await ok('DELETE', `/v1/sync/rules/${rule.id}`);
    assert.equal(await sources(), null);
    await rejected('DELETE', `/v1/sync/rules/${rule.id}`, undefined, 404, 22002);
    await rulesApplied();
    const afterDelete = await send(200, 7250);
    await processed(afterDelete.recordId);
    assert.equal(commands().length, 13, 'deleted rule wrote a command');
    assert.equal(await sources(), null, 'telemetry restored the deleted rule');
    assert.equal((await ok('GET', `/v1/sync/rules?keyword=${tag}`)).total, 0);
    console.log('PASS deleted rules stop synchronizing');
} finally {
    socket?.close();
    await ruleChanges.close();
    await commandChanges.close();
    await db`UPDATE data_sync_rule SET deleted_at=NOW() WHERE name LIKE ${`${tag}%`} AND deleted_at IS NULL`;
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${limited}`;
    await db`UPDATE device SET deleted_at=NOW() WHERE id IN ${db([source, target, manual, offline])}`;
    await db`UPDATE link SET deleted_at=NOW(),status='disabled' WHERE id IN ${db([link, targetLink, manualLink, offlineLink])}`;
    if (model) await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
    redis.close();
    await db.close();
}
