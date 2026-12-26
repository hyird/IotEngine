import assert from 'node:assert/strict';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const actor: string | null = ADMIN_USER_ID;
const admin = ADMIN_USER_ID;
const tag = `protocol_http_${crypto.randomUUID()}`;
const token = (userId) => signAccessToken(userId);
async function send(method: string, path: string, data?: unknown, raw = false) {
    const headers = new Headers({ 'Content-Type': 'application/json', Accept: 'application/json' });
    if (actor) headers.set('Authorization', `Bearer ${token(actor)}`);
    const response = await fetch(apiBase + path, {
        method,
        headers,
        body: data === undefined ? undefined : raw ? String(data) : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(response.ok, reply.code === 0, `${method} ${path}: ${JSON.stringify(reply)}`);
    return reply;
}
async function request(method: string, path: string, data?: unknown, code = 0, raw = false) {
    const reply = await send(method, path, data, raw);
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    return reply.data;
}

const node = crypto.randomUUID(),
    model = crypto.randomUUID();
await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,capability) VALUES(${node},'00000000-0000-7000-8000-000000000001','999999999999996','设备连接验收','approved','{"deviceConfig":true,"dtu":true}'::jsonb)`;
await db`INSERT INTO edge_node_resource(node_id,kind,resource_key,available,ipv4,address_mode) VALUES
    (${node},'serial','/dev/ttyS1',true,NULL,NULL),
    (${node},'interface','br-lan',false,'192.168.1.1',NULL),
    (${node},'network','lan',false,'192.168.1.1','static')`;
await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${tag},'Modbus','{"byteOrder":"BIG_ENDIAN","readInterval":10,"storagePolicy":"report","registers":[]}'::jsonb,${admin})`;
const endpoint = {
    transport: 'serial',
    interface: '/dev/ttyS1',
    baud_rate: 9600,
    data_bits: 8,
    stop_bits: 1,
    parity: 'none',
    rs485: true,
};
const connection = {
    name: '测试串口连接',
    edge_node_id: node,
    protocol: 'Modbus',
    endpoint,
    status: 'enabled',
};
const body = {
    name: tag,
    device_code: '1',
    protocol_config_id: model,
    slave_id: 1,
    modbus_mode: 'RTU',
    edge_connection: connection,
};
try {
    await ensureAuthSession(db, admin);
    await request('POST', '/v1/devices', body);
    const device = (await db`SELECT id,link_id FROM device WHERE name=${tag}`)[0];
    const deviceId = device.id,
        firstLink = device.link_id;
    const detail = await request('GET', `/v1/devices/${deviceId}`);
    assert.equal(detail.edge_node_id, node);
    assert.equal(detail.edge_interface, '/dev/ttyS1');
    assert.equal(detail.serial_baud_rate, 9600);
    const page = await request('GET', '/v1/links?page=1&pageSize=100');
    assert(page.list.some((item: any) => item.id === firstLink));
    await request('POST', '/v1/links', { ...connection, execution: 'edge' }, 15002);
    await request('PUT', `/v1/links/${firstLink}`, { ...connection, execution: 'edge' }, 15002);
    await request('DELETE', `/v1/links/${firstLink}`, undefined, 15002);
    // Packet debugging stays available on device-managed edge links of an approved node.
    await request('PUT', `/v1/links/${firstLink}/debug`, { enabled: true });
    assert.equal(
        (await db`SELECT debug_enabled FROM link WHERE id=${firstLink}`)[0].debug_enabled,
        true
    );
    await request('PUT', `/v1/links/${firstLink}/debug`, { enabled: false });
    assert.equal(
        (await db`SELECT debug_enabled FROM link WHERE id=${firstLink}`)[0].debug_enabled,
        false
    );
    // Repeated saving must reuse the endpoint rather than generating a new row.
    await request('PUT', `/v1/devices/${deviceId}`, body);
    assert.equal((await db`SELECT link_id FROM device WHERE id=${deviceId}`)[0].link_id, firstLink);
    await request('PUT', `/v1/devices/${deviceId}`, {
        ...body,
        edge_connection: { ...connection, endpoint: { ...endpoint, baud_rate: 19200 } },
    });
    assert.equal((await request('GET', `/v1/devices/${deviceId}`)).serial_baud_rate, 19200);
    await request(
        'POST',
        '/v1/devices',
        { ...body, name: tag + 'conflict', device_code: '2', slave_id: 2 },
        15009
    );
    const count = (await db`SELECT count(*)::int n FROM link WHERE edge_node_id=${node}`)[0].n;
    // Failure after endpoint resolution must roll back its insertion.
    await request(
        'POST',
        '/v1/devices',
        {
            ...body,
            edge_connection: {
                ...connection,
                endpoint: {
                    transport: 'tcp',
                    interface: 'br-lan',
                    mode: 'TCP Client',
                    ip: '192.168.1.51',
                    port: 502,
                },
            },
        },
        18004
    );
    assert.equal(
        (await db`SELECT count(*)::int n FROM link WHERE edge_node_id=${node}`)[0].n,
        count
    );
    await request('POST', '/v1/devices', {
        ...body,
        name: tag + 'shared',
        device_code: '2',
        slave_id: 2,
        edge_connection: { ...connection, endpoint: { ...endpoint, baud_rate: 19200 } },
    });
    const sibling = (await db`SELECT id,link_id FROM device WHERE name=${tag + 'shared'}`)[0];
    assert.equal(sibling.link_id, firstLink);
    await request('PUT', `/v1/devices/${sibling.id}`, { slave_id: 1 }, 18006);
    const dtu = {
        channelId: crypto.randomUUID(),
        name: 'serial relay',
        enabled: true,
        southMode: 'serial',
        serialPath: endpoint.interface,
        northHost: '127.0.0.1',
        northPort: 35002,
        maxClients: 1,
        queueBytes: 4096,
        serialFrameMs: 0,
    };
    await request('PUT', `/v1/edge-nodes/${node}/dtu`, dtu, 17006);

    // A simultaneous removal of the target scheme wins before any device lock is taken.
    const alternate = crypto.randomUUID();
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        SELECT ${alternate},${alternate},protocol,config,created_by FROM protocol_config WHERE id=${model}`;
    let retarget: Promise<unknown> | undefined;
    try {
        await db.begin(async (tx) => {
            await tx`UPDATE protocol_config SET deleted_at=now() WHERE id=${alternate}`;
            retarget = request(
                'PUT',
                `/v1/devices/${deviceId}`,
                {
                    protocol_config_id: alternate,
                },
                18003
            ).then(
                () => null,
                (error) => error
            );
            await until(
                async () =>
                    (
                        await tx`SELECT EXISTS (
                        SELECT FROM pg_locks WHERE NOT granted
                        AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
                    ) AS waiting`
                    )[0].waiting,
                'device write did not protect the new protocol reference',
                3000
            );
            await request('PUT', `/v1/devices/${deviceId}`, { remark: 'independent metadata' });
        });
        assert.equal(await retarget, null);
        const [persisted] =
            await db`SELECT protocol_config_id,remark FROM device WHERE id=${deviceId}`;
        assert.equal(persisted.protocol_config_id, model);
        assert.equal(persisted.remark, 'independent metadata');
    } finally {
        await db`DELETE FROM protocol_config WHERE id=${alternate}`;
    }

    const groups = [crypto.randomUUID(), crypto.randomUUID()];
    const viewer = crypto.randomUUID();
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${viewer},${viewer},'unused')`;
    await db`INSERT INTO device_group(id,name,created_by)
        VALUES(${groups[0]},${groups[0]},${admin}), (${groups[1]},${groups[1]},${admin})`;
    const share = { subject_type: 'user', subject_id: viewer, access_level: 'view' };
    const direct = `/v1/devices/${deviceId}/shares`;
    const inherited = `/v1/devices/groups/${groups[0]}/shares`;
    try {
        const sameName = crypto.randomUUID();
        const competing = await Promise.all(
            groups.map((id) => send('PUT', `/v1/devices/groups/${id}`, { name: sameName }))
        );
        assert.deepEqual(competing.map((m) => m.code).sort(), [0, 18009]);
        assert.equal((await db`SELECT id FROM device_group WHERE name=${sameName}`).length, 1);

        // Queue the first move behind its source row, then let the opposite move
        // reach the same lock chain before releasing either request.
        const pending: Promise<{ code: number }>[] = [];
        await db.begin(async (tx) => {
            await tx`SELECT id FROM device_group WHERE id=${groups[0]} FOR UPDATE`;
            for (const [index, id] of groups.entries()) {
                pending.push(
                    send('PUT', `/v1/devices/groups/${id}`, { parent_id: groups[1 - index] })
                );
                await until(
                    async () =>
                        (
                            await tx`SELECT count(DISTINCT pid)::int AS waiting FROM pg_locks
                                WHERE NOT granted AND pid IN (
                                    SELECT pid FROM pg_locks
                                    WHERE granted AND relation='device_group'::regclass
                                )`
                        )[0].waiting === pending.length,
                    'opposite group moves did not reach the row lock barrier',
                    3000
                );
            }
        });
        const moves = await Promise.all(pending);
        assert.deepEqual(moves.map((m) => m.code).sort(), [0, 18009]);
        const moved = moves.findIndex((m) => m.code === 0);
        const [child] = await db`SELECT parent_id FROM device_group WHERE id=${groups[moved]}`;
        assert.equal(child.parent_id, groups[1 - moved]);
        await request('PUT', `/v1/devices/groups/${groups[moved]}`, {
            parent_id: '',
            remark: 'detached',
        });
        const [root] =
            await db`SELECT parent_id,remark FROM device_group WHERE id=${groups[moved]}`;
        assert.equal(root.parent_id, null);
        assert.equal(root.remark, 'detached');

        await request('PUT', direct, {
            shares: [{ ...share, subject_id: viewer.toUpperCase() }],
        });
        await request(
            'PUT',
            direct,
            { shares: [share, { ...share, subject_id: viewer.toUpperCase() }] },
            18010
        );
        assert.equal((await request('GET', direct))[0].subject_id, viewer);

        let revoke: Promise<unknown> | undefined;
        await db.begin(async (tx) => {
            await tx`SELECT id FROM protocol_config WHERE id=${model} FOR UPDATE`;
            await tx`SELECT id FROM device WHERE id=${deviceId} FOR UPDATE`;
            await tx`SELECT id FROM edge_node WHERE id=${node} FOR UPDATE`;
            await tx`SELECT id FROM link WHERE id=${firstLink} FOR UPDATE`;
            revoke = request('PUT', `/v1/devices/${deviceId.toUpperCase()}/shares`, {
                shares: [],
            }).then(
                () => null,
                (error) => error
            );
            await until(
                async () =>
                    (
                        await tx`SELECT EXISTS (
                        SELECT FROM pg_locks WHERE NOT granted
                        AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
                    ) AS waiting`
                    )[0].waiting,
                'share revocation did not wait for the device row',
                3000
            );
            // Neither the blocked revocation nor configuration locks may stall unrelated edits.
            await request('PUT', inherited, { shares: [share] });
            await request('PUT', `/v1/devices/${sibling.id}`, {
                group_id: groups[0],
                remark: 'independent edit',
                sort_order: 81,
            });
            assert.equal(
                (await request('GET', `/v1/devices/${sibling.id}/shares`))[0].inherited,
                true
            );
            await request('PUT', '/v1/devices/order', {
                device_ids: [sibling.id],
                group_id: null,
            });
            assert.deepEqual(await request('GET', `/v1/devices/${sibling.id}/shares`), []);
            const [saved] =
                await tx`SELECT group_id,remark,protocol_params->>'sort_order' AS position
                FROM device WHERE id=${sibling.id}`;
            assert.equal(saved.group_id, null);
            assert.equal(saved.remark, 'independent edit');
            assert.equal(saved.position, '0');
        });
        assert.equal(await revoke, null);
        assert.deepEqual(await request('GET', direct), []);
        await request('PUT', `/v1/devices/groups/${groups[0].toUpperCase()}/shares`, {
            shares: [],
        });
        assert.deepEqual(await request('GET', inherited), []);
    } finally {
        await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${viewer}`;
        await db`UPDATE device SET group_id=NULL WHERE id=${sibling.id}`;
        await db`DELETE FROM device_group WHERE id IN (${groups[0]},${groups[1]})`;
        await db`DELETE FROM sys_user WHERE id=${viewer}`;
    }
    const tcp = {
        transport: 'tcp',
        interface: 'br-lan',
        mode: 'TCP Client',
        ip: '192.168.1.50',
        port: 502,
    };
    // A logical network with an IPv4 address is not a physical TCP endpoint.
    await request(
        'PUT',
        `/v1/devices/${deviceId}`,
        {
            ...body,
            modbus_mode: 'TCP',
            edge_connection: { ...connection, endpoint: { ...tcp, interface: 'lan' } },
        },
        15009
    );
    await request('PUT', `/v1/devices/${deviceId}`, {
        ...body,
        modbus_mode: 'TCP',
        edge_connection: { ...connection, endpoint: tcp },
    });
    const changed = await request('GET', `/v1/devices/${deviceId}`);
    assert.equal(changed.edge_ip, '192.168.1.50');
    assert.equal(changed.edge_port, 502);
    const nextPage = await request('GET', '/v1/links?page=1&pageSize=100');
    assert(nextPage.list.some((item: any) => item.id === firstLink));
    await request('DELETE', `/v1/devices/${sibling.id}`);
    assert(
        !(await request('GET', '/v1/links?page=1&pageSize=100')).list.some(
            (item: any) => item.id === firstLink
        )
    );
    // Retiring the last member releases the serial port; an active DTU then owns it.
    await request('PUT', `/v1/edge-nodes/${node}/dtu`, dtu);
    await request('POST', '/v1/devices', { ...body, name: `${tag}_blocked` }, 15009);
    await request('DELETE', `/v1/edge-nodes/${node}/dtu/${dtu.channelId}`);
    assert(nextPage.list.some((item: any) => item.id === changed.link_id));
    await request('DELETE', `/v1/devices/${deviceId}`);
    assert(
        !(await request('GET', '/v1/links?page=1&pageSize=100')).list.some(
            (item: any) => item.id === changed.link_id
        )
    );
    assert.equal(
        (await db`SELECT status FROM link WHERE id=${changed.link_id}`)[0].status,
        'disabled'
    );
    console.log(
        'Device endpoint integration passed: device-owned configuration, read-only link list, atomic rollback, reuse and update.'
    );
} finally {
    await db.close();
}
