import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { access, readdir, unlink, utimes, writeFile } from 'node:fs/promises';
import path from 'node:path';
import {
    apiBase,
    databaseUrl,
    fixtureDirectory,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001';
const admin = ADMIN_USER_ID;
const token = await issueAccessToken(db, admin);
const authorization = { Authorization: `Bearer ${token}` };
const node = crypto.randomUUID();
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
function integer(input: bigint | number) {
    let value = BigInt(input);
    const output: number[] = [];
    do {
        let byte = Number(value & 127n);
        value >>= 7n;
        if (value) byte |= 128;
        output.push(byte);
    } while (value);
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
        let value = 0n,
            shift = 0n;
        for (;;) {
            const byte = data[position++];
            assert(byte !== undefined);
            value |= BigInt(byte & 127) << shift;
            if (!(byte & 128)) return value;
            shift += 7n;
        }
    };
    while (position < data.length) {
        const key = Number(read()),
            wire = key & 7;
        if (!wire) result.set(key >> 3, read());
        else if (wire === 2) {
            const size = Number(read());
            result.set(key >> 3, data.subarray(position, position + size));
            position += size;
        } else if (wire === 1 || wire === 5) {
            const size = wire === 1 ? 8 : 4;
            result.set(key >> 3, data.subarray(position, position + size));
            position += size;
        } else throw Error(`Invalid wire ${wire}`);
    }
    return result;
}
async function exists(file: string) {
    try {
        await access(file);
        return true;
    } catch {
        return false;
    }
}
function imei() {
    const base = '99' + String(Math.floor(Math.random() * 1e12)).padStart(12, '0');
    let sum = 0;
    for (let index = 0; index < 14; index++) {
        let digit = Number(base[index]) * (index % 2 ? 2 : 1);
        if (digit > 9) digit -= 9;
        sum += digit;
    }
    return base + String((10 - (sum % 10)) % 10);
}
const identity = imei(),
    hash = (buffer: Buffer) => createHash('sha256').update(buffer).digest('hex');
const content = Buffer.concat([
    Buffer.from('firmware integration fixture only\n'),
    crypto.getRandomValues(new Uint8Array(17000)),
]);
const commands: Map<number, bigint | Buffer>[] = [],
    networks: Map<number, bigint | Buffer>[] = [],
    chunks: Map<number, bigint | Buffer>[] = [];
const levels: string[] = [];
const gatewaySettings: Buffer[] = [];
const sessionKey = `iot:edge:session:${node}`;
const queue = `iot:edge:egress:${node}`;
let socket: WebSocket | undefined,
    sequence = 1n,
    epoch = 0n;
const envelope = (tag: number, payload: Buffer) =>
    Buffer.concat([
        field(1, 6),
        field(2, bytes(crypto.randomUUID())),
        field(3, bytes(node)),
        field(4, bytes(platform)),
        field(5, epoch),
        field(6, Date.now()),
        field(8, sequence++),
        field(tag, payload),
    ]);
async function reuse(buffer: Buffer, keepSettings = true, target = node) {
    return fetch(`${apiBase}/v1/edge-nodes/${target}/firmware/reuse`, {
        method: 'POST',
        headers: { ...authorization, 'Content-Type': 'application/json' },
        body: JSON.stringify({ sha256: hash(buffer), sizeBytes: buffer.length, keepSettings }),
    });
}
async function upload(buffer: Buffer, name: string) {
    const query = new URLSearchParams({
        fileName: name,
        sizeBytes: String(buffer.length),
        keepSettings: 'true',
    });
    const response = await fetch(`${apiBase}/v1/edge-nodes/${node}/firmware?${query}`, {
        method: 'POST',
        headers: { ...authorization, 'Content-Type': 'application/octet-stream' },
        body: buffer,
    });
    assert.equal(response.status, 200, await response.text());
}
function setLevel(level: string) {
    return fetch(`${apiBase}/v1/edge-nodes/${node}/logs/level`, {
        method: 'PUT',
        headers: { ...authorization, 'Content-Type': 'application/json' },
        body: JSON.stringify({ level }),
        signal: AbortSignal.timeout(15000),
    });
}
async function connect() {
    sequence = 1n;
    epoch = 0n;
    const connection = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket = connection;
    connection.binaryType = 'arraybuffer';
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('Hello timeout')), 10000);
        connection.onopen = () =>
            connection.send(
                envelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'fixture'),
                        field(3, '0.3.70'),
                        field(12, 1),
                        field(15, 1),
                        field(24, 5),
                        field(32, 1),
                        field(34, 1),
                    ])
                )
            );
        connection.onerror = () => reject(Error('Node WebSocket error'));
        connection.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            if (message.has(21)) {
                epoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) connection.send(envelope(81, message.get(80) as Buffer));
            if (message.has(62)) commands.push(decode(message.get(62) as Buffer));
            if (message.has(60)) networks.push(decode(message.get(60) as Buffer));
            if (message.has(79)) chunks.push(decode(message.get(79) as Buffer));
            if (message.has(91)) gatewaySettings.push(message.get(91) as Buffer);
            if (message.has(74)) {
                const request = decode(message.get(74) as Buffer);
                const level = (request.get(2) as Buffer).toString();
                levels.push(level);
                connection.send(
                    envelope(
                        75,
                        Buffer.concat([
                            field(1, request.get(1) as Buffer),
                            field(2, 1),
                            field(3, level),
                        ])
                    )
                );
            }
        };
    });
    return connection;
}
async function disconnect() {
    assert(socket);
    socket.close();
    await until(async () => !(await redis.get(sessionKey)), 'node session did not close');
    socket = undefined;
}
const planted: string[] = [];
try {
    await until(
        async () => (await fetch(apiBase + '/internal/health/ready')).status === 200,
        'Workers not ready'
    );
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    socket = await connect();
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->>'firmwareUpdate'='true' AND capability->>'firmwareStream'='true'`
            ).length > 0,
        'Firmware capability missing'
    );
    const miss = await reuse(content);
    assert.equal(miss.status, 200);
    assert.equal((await miss.json()).reused, false);
    assert.equal(
        (
            await fetch(`${apiBase}/v1/edge-nodes/${node}/firmware/reuse`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ sha256: hash(content), sizeBytes: content.length }),
            })
        ).status,
        401
    );
    await upload(content, 'first.bin');
    await until(async () => commands.length === 1, 'Stream upgrade not delivered');
    const command = commands[0];
    assert.equal((command.get(2) as Buffer | undefined)?.length ?? 0, 0);
    for (const offset of [0, 8192, 16384, 8192]) {
        const count = chunks.length;
        socket.send(
            envelope(78, Buffer.concat([field(1, command.get(1) as Buffer), field(2, offset)]))
        );
        await until(async () => chunks.length > count, 'Firmware chunk not delivered');
        const chunk = chunks.at(-1)!;
        assert.equal(chunk.get(2) ?? 0n, BigInt(offset));
        assert.deepEqual(
            chunk.get(3),
            content.subarray(offset, Math.min(offset + 8192, content.length))
        );
        assert.equal((chunk.get(5) as Buffer | undefined)?.length ?? 0, 0);
    }
    const hit = await reuse(content, false, node.toUpperCase());
    assert.equal(hit.status, 200);
    assert.equal((await hit.json()).reused, true);
    await until(async () => commands.length === 2, 'Reused upgrade not delivered');
    assert.equal(commands[1].get(6) ?? 0n, 0n, 'keepSettings was not retained');
    await Promise.all([upload(content, 'second-name.bin'), upload(content, 'third-name.bin')]);
    const stored =
        await db`SELECT id,storage_path FROM edge_firmware WHERE sha256=${hash(content)}`;
    assert.equal(stored.length, 1, 'Concurrent upload created duplicate records');
    assert.equal(
        (
            await db`SELECT 1 FROM edge_task WHERE node_id=${node} AND request->>'firmware_id'=${stored[0].id}`
        ).length,
        4
    );
    const directory = path.dirname(stored[0].storage_path);
    assert(
        directory.startsWith(path.resolve(fixtureDirectory) + path.sep),
        'File test must stay in disposable fixture'
    );
    assert.equal(
        (await readdir(directory)).filter((file) => file.endsWith('.bin')).length,
        1,
        'Duplicate file remained'
    );

    // 缺失文件不能命中去重；重新上传后创建可用记录。
    const missing = Buffer.from(`missing-${crypto.randomUUID()}`);
    await upload(missing, 'missing.bin');
    const [missingRecord] =
        await db`SELECT id,storage_path FROM edge_firmware WHERE sha256=${hash(missing)}`;
    await unlink(missingRecord.storage_path);
    assert.equal((await (await reuse(missing)).json()).reused, false);
    await upload(missing, 'restored.bin');
    assert.equal((await (await reuse(missing)).json()).reused, true);

    const recent = Buffer.from(`recent-${crypto.randomUUID()}`),
        active = Buffer.from(`active-${crypto.randomUUID()}`);
    await upload(recent, 'recent.bin');
    await upload(active, 'active.bin');
    const [recentRecord] =
        await db`SELECT id,storage_path FROM edge_firmware WHERE sha256=${hash(recent)}`;
    const [activeRecord] =
        await db`SELECT id,storage_path FROM edge_firmware WHERE sha256=${hash(active)}`;
    await until(async () => commands.length === 9, 'Firmware commands not delivered');
    const lease = await redis.get(sessionKey);
    assert(lease);
    await disconnect();

    // A lost process can leave its lease until expiry. Reject before queueing
    // instead of waiting for an HTTP timeout when there is no actual socket.
    await redis.send('SET', [sessionKey, lease, 'EX', '30']);
    const offline = await setLevel('silent');
    assert.equal(offline.status, 409);
    assert.equal((await offline.json()).code, 17019);
    assert.equal(Number(await redis.send('LLEN', [queue])), 0);
    await redis.send('DEL', [sessionKey]);

    // Both commands must survive an offline owner without a Redis queue entry.
    assert.equal((await (await reuse(content, false)).json()).reused, true);
    const network = await fetch(`${apiBase}/v1/edge-nodes/${node}/network`, {
        method: 'POST',
        headers: { ...authorization, 'Content-Type': 'application/json' },
        body: JSON.stringify({
            interfaces: [{ operation: 'delete', name: 'temp_route' }],
            rollbackTimeoutSec: 73,
        }),
    });
    assert.equal(network.status, 200, await network.text());
    const pending = await db`SELECT id,task_type,request FROM edge_task
        WHERE node_id=${node} AND status='pending' ORDER BY task_type`;
    assert.deepEqual(
        pending.map((row) => row.task_type),
        ['firmware', 'network']
    );
    for (const row of pending) assert.match(row.request.delivery, /^v1:/);
    assert(!JSON.stringify(pending).includes('temp_route'));
    assert.equal(Number(await redis.send('LLEN', [queue])), 0, 'durable tasks leaked into Redis');

    // Hold the database claim long enough to replace the lease *before* the
    // socket write. This is a definite non-send, unlike a missing response.
    await db.begin(async (tx) => {
        await tx`SELECT id FROM edge_task WHERE node_id=${node} AND status='pending' FOR UPDATE`;
        const first = await connect();
        await until(
            async () =>
                (
                    await tx`SELECT 1 FROM pg_stat_activity
                        WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))`
                ).length > 0,
            'the owner did not attempt delivery'
        );
        // This socket is real, but its task queue is blocked on the row lock.
        // Both short controls must expire before it can write to the socket.
        await db`UPDATE edge_node SET capability = capability ||
            '{"modbusGateway":true,"modbusGatewayConfig":true}'::jsonb WHERE id=${node}`;
        await db`INSERT INTO edge_node_resource(node_id,kind,resource_key,address_mode)
            VALUES(${node},'network','lan','dhcp')`;
        const timedOut = setLevel('silent');
        await until(
            async () => Number(await redis.send('LLEN', [queue])) === 1,
            'control was not staged'
        );
        const staged = await redis.send('EVAL', [
            `local s=redis.call('LINDEX',KEYS[1],0)
             return (s:gsub('.',function(c) return string.format('%02x',string.byte(c)) end))`,
            '1',
            queue,
        ]);
        const original = decode(Buffer.from(String(staged), 'hex'));
        assert.equal(original.get(5), epoch, 'control not bound to the original session');
        assert(original.has(74));
        const gateway = fetch(`${apiBase}/v1/edge-nodes/${node}/modbus-gateway`, {
            method: 'PUT',
            headers: { ...authorization, 'Content-Type': 'application/json' },
            body: JSON.stringify({ enabled: true, port: 1502, interfaceName: 'lan', unitId: 7 }),
            signal: AbortSignal.timeout(15000),
        });
        await until(
            async () => Number(await redis.send('LLEN', [queue])) === 2,
            'Modbus settings were not staged'
        );
        for (const reply of await Promise.all([timedOut, gateway])) {
            assert.equal(reply.status, 504);
            assert.equal((await reply.json()).code, 17027);
        }
        const owner = await redis.get(sessionKey);
        assert(owner);
        await redis.send('SET', [
            sessionKey,
            owner.replace(/^\d+/, String(epoch + 1n)),
            'EX',
            '30',
        ]);
        assert.equal(first.readyState, WebSocket.OPEN);
    });
    // The old socket is aborted only after the claim. Its cleanup runs on
    // the Worker lifetime and can still be committing after the close event.
    await until(
        async () =>
            socket?.readyState === WebSocket.CLOSED &&
            (
                await db`SELECT id FROM edge_task WHERE node_id=${node} AND status='pending'
                    AND request ? 'delivery' AND NOT (request ? 'sessionEpoch')`
            ).length === 2,
        'pre-write failure did not restore the requests for the next owner'
    );
    assert.equal(commands.length, 9);
    assert.equal(networks.length, 0);
    await redis.send('DEL', [sessionKey]);
    socket = await connect();
    await until(
        async () => commands.length === 10 && networks.length === 1,
        'reconnect did not recover both durable requests'
    );
    assert.deepEqual(commands[9].get(1), bytes(pending[0].id));
    assert.equal(commands[9].get(6) ?? 0n, 0n);
    assert.deepEqual(networks[0].get(1), bytes(pending[1].id));
    assert.equal(networks[0].get(3), 73n);
    assert.equal((decode(networks[0].get(2) as Buffer).get(10) as Buffer).toString(), 'temp_route');
    assert.equal((await setLevel('info')).status, 200);
    assert.deepEqual(levels, ['info'], 'a timed-out control crossed sessions');
    assert.equal(gatewaySettings.length, 0, 'expired Modbus settings reached a new session');
    // No results have been sent. A later reconnect is not proof of non-delivery.
    await disconnect();
    assert.equal((await (await reuse(content)).json()).reused, true);
    socket = await connect();
    await until(async () => commands.length === 11, 'new firmware operation not delivered');
    const delivered = new Set(commands.map((item) => (item.get(1) as Buffer).toString('hex')));
    assert.equal(delivered.size, 11, 'an unacknowledged firmware command was replayed');
    assert.equal(networks.length, 1, 'an unacknowledged network command was replayed');
    // A network change may itself force the node to reconnect before reporting.
    socket.send(
        envelope(
            61,
            Buffer.concat([field(1, bytes(pending[1].id)), field(2, 1), field(4, 'applied')])
        )
    );
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_task WHERE id=${pending[1].id} AND node_id=${node}
                    AND status='succeeded' AND result->>'message'='applied'`
            ).length === 1,
        'current owner could not settle a network change issued before reconnect'
    );
    await disconnect();
    const old = new Date(Date.now() - 7200000);
    const orphan = path.join(directory, `${crypto.randomUUID()}.bin`),
        fresh = path.join(directory, `${crypto.randomUUID()}.bin`);
    const unrelated = path.join(directory, 'retain.bin'),
        uploading = path.join(directory, `${crypto.randomUUID()}.upload`);
    planted.push(orphan, fresh, unrelated, uploading);
    for (const file of planted) await writeFile(file, 'fixture');
    for (const file of [
        orphan,
        unrelated,
        uploading,
        recentRecord.storage_path,
        activeRecord.storage_path,
    ])
        await utimes(file, old, old);
    // 直接改库/改 mtime 不触发回收，通过删除待处理注册节点唤醒唯一的回收者。
    const cleanupTrigger = crypto.randomUUID();
    const triggerImei = `99${String(Math.floor(Math.random() * 1e12)).padStart(12, '0')}9`;
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${cleanupTrigger},${platform},${triggerImei},'pending')`;
    await db.begin(async (tx) => {
        // 模拟正在登记的固件任务。回收者须在锁释放后读取引用，并保留刚提交的运行中任务。
        await tx`SELECT pg_advisory_xact_lock(17011, 1)`;
        await tx`UPDATE edge_firmware SET created_at=now()-interval '2 hours' WHERE id IN
            (SELECT (request->>'firmware_id')::uuid FROM edge_task WHERE node_id=${node} AND task_type='firmware')`;
        await tx`UPDATE edge_task SET status='succeeded',completed_at=now()-interval '2 hours',updated_at=now()-interval '2 hours' WHERE node_id=${node}`;
        await tx`UPDATE edge_task SET completed_at=now() WHERE node_id=${node} AND request->>'firmware_id'=${recentRecord.id}`;
        await tx`UPDATE edge_task SET status='running',completed_at=NULL WHERE node_id=${node} AND request->>'firmware_id'=${activeRecord.id}`;
        await tx`UPDATE edge_firmware SET storage_path=${path.relative(path.dirname(directory), activeRecord.storage_path)} WHERE id=${activeRecord.id}`;
        await tx`UPDATE edge_firmware SET storage_path=${activeRecord.storage_path} WHERE id=${missingRecord.id}`;
        const cleanupReply = await fetch(`${apiBase}/v1/edge-nodes/${cleanupTrigger}`, {
            method: 'DELETE',
            headers: authorization,
            signal: AbortSignal.timeout(15000),
        });
        assert.equal(cleanupReply.status, 200);
        const result: unknown = await cleanupReply.json();
        assert(result && typeof result === 'object' && 'code' in result);
        assert.equal(result.code, 0);
        await until(
            async () =>
                (
                    await tx`SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted
                    AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                    AND classid=17011 AND objid=1 AND objsubid=2`
                ).length > 0,
            'Cleanup did not wait for the firmware registration lock',
            5000
        );
        assert(await exists(stored[0].storage_path), 'Cleanup deleted a file before commit');
    });
    await until(
        async () => !(await exists(stored[0].storage_path)) && !(await exists(orphan)),
        'Expired firmware cleanup did not run'
    );
    assert.equal(
        (await db`SELECT 1 FROM edge_firmware WHERE id IN (${stored[0].id}, ${missingRecord.id})`)
            .length,
        0
    );
    assert(
        (await db`SELECT 1 FROM edge_task WHERE node_id=${node}`).length > 0,
        'Task history was deleted'
    );
    for (const file of [
        recentRecord.storage_path,
        activeRecord.storage_path,
        fresh,
        unrelated,
        uploading,
    ])
        assert(await exists(file), `Protected file removed: ${file}`);
    console.log(
        'PASS firmware: hash reuse, concurrent dedup, WS resume, missing-file recovery, one-hour retention, active/recent task and upload protection'
    );
} finally {
    socket?.close();
    await redis.send('DEL', [queue, sessionKey]);
    redis.close();
    // 夹具目录与其他固件测试共享；上传恢复只在启动时执行一次。
    for (const file of planted)
        await unlink(file).catch((error) => {
            if (error.code !== 'ENOENT') throw error;
        });
    await db.close();
}
