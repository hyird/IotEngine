import assert from 'node:assert/strict';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const actor: string | null = ADMIN_USER_ID;
const admin = ADMIN_USER_ID;
const tag = `protocol_http_${crypto.randomUUID()}`;
const token = (userId) => signAccessToken(userId);
async function request(method: string, path: string, data?: unknown, code = 0, raw = false) {
    const headers = new Headers({ 'Content-Type': 'application/json', Accept: 'application/json' });
    if (actor) headers.set('Authorization', `Bearer ${token(actor)}`);
    const response = await fetch(apiBase + path, {
        method,
        headers,
        body: data === undefined ? undefined : raw ? String(data) : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    return reply.data;
}

const node = crypto.randomUUID(),
    model = crypto.randomUUID();
await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,capability) VALUES(${node},'00000000-0000-7000-8000-000000000001','999999999999996','设备连接验收','approved','{"deviceConfig":true}'::jsonb)`;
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
