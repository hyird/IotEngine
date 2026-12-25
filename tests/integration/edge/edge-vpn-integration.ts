import assert from 'node:assert/strict';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

// A VPN config result is projected by the Edge projector (edge_task) and then
// delivered to the VPN feature (vpn_route) as an RPC event. When delivering the
// event fails, the projector entry stays unacknowledged and is projected again;
// by then edge_task has already moved. Re-projecting the same result must still
// deliver the event, otherwise the route state is lost.
// Creating an edge peer maps its routes while the row is still revoked, then
// reactivates it; the API result must be the same as a direct activation.
const db = new Bun.SQL(databaseUrl);
const platform = '00000000-0000-7000-8000-000000000001';
const admin = ADMIN_USER_ID;
const network = '00000000-0000-7000-8000-000000000004';
const node = crypto.randomUUID(),
    route = crypto.randomUUID(),
    task = crypto.randomUUID(),
    peerNode = crypto.randomUUID();
const authorization = `Bearer ${signAccessToken(admin)}`;
type ApiReply = { code: unknown; id: string };
// Returns the code of an API reply and the id in its data, if any.
async function apiCall(method: string, path: string, body?: unknown): Promise<ApiReply> {
    const response = await fetch(`${apiBase}/v1${path}`, {
        method,
        headers: { Authorization: authorization, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    const result: unknown = await response.json();
    assert(
        result && typeof result === 'object' && 'code' in result,
        `${method} ${path}: ${JSON.stringify(result)}`
    );
    const data = 'data' in result ? result.data : undefined;
    const id =
        data && typeof data === 'object' && 'id' in data && typeof data.id === 'string'
            ? data.id
            : '';
    return { code: result.code, id };
}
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
function hasHelloAck(data: Buffer) {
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
    let epoch: bigint | undefined,
        ack = false;
    while (position < data.length) {
        const key = Number(read()),
            wire = key & 7;
        if (!wire) {
            const value = read();
            if (key >> 3 === 5) epoch = value;
        } else if (wire === 2) {
            const size = Number(read());
            if (key >> 3 === 21) ack = true;
            position += size;
        } else if (wire === 1 || wire === 5) position += wire === 1 ? 8 : 4;
        else throw Error(`Invalid wire ${wire}`);
    }
    return ack ? (epoch ?? 0n) : undefined;
}
function imei() {
    const base = '98' + String(Math.floor(Math.random() * 1e12)).padStart(12, '0');
    let sum = 0;
    for (let index = 0; index < 14; index++) {
        let digit = Number(base[index]) * (index % 2 ? 2 : 1);
        if (digit > 9) digit -= 9;
        sum += digit;
    }
    return base + String((10 - (sum % 10)) % 10);
}
const identity = imei();
const address = `100.96.${100 + Math.floor(Math.random() * 100)}.${2 + Math.floor(Math.random() * 250)}`;
const virtualCidr = `172.29.${2 + Math.floor(Math.random() * 250)}.0/24`;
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
const routeStatus = async () =>
    (await db`SELECT status FROM vpn_route WHERE id=${route}`)[0].status as string;
const reportedKey = crypto.getRandomValues(Buffer.alloc(32)).toString('base64');
function reportBridge(ip: string, { up = true, prefix = 24, mode = 2 } = {}) {
    const bridge = Buffer.concat([
        field(1, 'lan'),
        ...(mode ? [field(2, mode)] : []),
        field(3, 'lan'),
        ...(up ? [field(4, 1)] : []),
        field(5, 1),
        ...(ip ? [field(7, ip), field(8, prefix)] : []),
    ]);
    const vpn = Buffer.concat([field(1, 1), field(4, reportedKey)]);
    socket!.send(envelope(26, Buffer.concat([field(5, bridge), field(6, vpn)])));
}
async function expectSuspended(reason: RegExp, manualCode: number) {
    await until(async () => {
        const [row] = await db`SELECT status,last_error FROM vpn_route WHERE id=${route}`;
        return row.status === 'disabled' && reason.test(row.last_error);
    }, `LAN did not suspend: ${reason}`);
    const [peer] =
        await db`SELECT p.status,p.public_key,host(p.assigned_ipv4) AS address,r.virtual_cidr
        FROM vpn_peer p JOIN vpn_route r ON p.id=r.edge_peer_id WHERE r.id=${route}`;
    assert.equal(peer.status, 'active');
    assert.equal(peer.public_key, reportedKey);
    assert.equal(peer.address, address);
    assert.equal(peer.virtual_cidr, virtualCidr);
    assert.equal((await apiCall('POST', `/vpn/peers/${node}/sync`)).code, manualCode);
}
// VpnConfigResult{request_id, config_version: 1, applied: true}.
const vpnResult = Buffer.concat([field(1, bytes(task)), field(2, 1), field(3, 1)]);
try {
    await ensureAuthSession(db, admin);
    await until(
        async () => (await fetch(apiBase + '/internal/health/ready')).status === 200,
        'Workers not ready'
    );
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    await db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,public_key,assigned_ipv4,status) VALUES
        (${node},${network},'edge',${node},'Result retry',${crypto.getRandomValues(Buffer.alloc(32)).toString('base64')},${address}::inet,'active')`;
    await db`INSERT INTO vpn_route(id,network_id,edge_peer_id,lan_interface,target_cidr,virtual_cidr,created_by,status) VALUES
        (${route},${network},${node},'lan','192.168.77.0/24',${virtualCidr},${admin},'error')`;
    await db`INSERT INTO edge_task(id,node_id,task_type,status,request,created_by) VALUES
        (${task},${node},'vpn','running',jsonb_build_object('peerId',${node}::text,'enabled',true,'configVersion',1),${admin})`;

    socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('Hello timeout')), 10000);
        socket!.onopen = () =>
            socket!.send(
                envelope(
                    20,
                    Buffer.concat([field(1, identity), field(2, 'fixture'), field(3, '0.3.70')])
                )
            );
        socket!.onerror = () => reject(Error('Node WebSocket error'));
        socket!.onmessage = (event) => {
            const acknowledged = hasHelloAck(Buffer.from(event.data as ArrayBuffer));
            if (acknowledged !== undefined) {
                epoch = acknowledged;
                clearTimeout(timer);
                resolve();
            }
        };
    });

    await db.begin(async (tx) => {
        // A bridge allocation elsewhere cannot block this peer's receipt.
        await tx`SELECT pg_advisory_xact_lock(5282804697543808068::bigint)`;
        assert(socket);
        socket.send(envelope(85, vpnResult));
        await until(
            async () =>
                (await db`SELECT 1 FROM edge_task WHERE id=${task} AND status='succeeded'`).length >
                0,
            'VPN task not completed'
        );
        await until(
            async () => (await routeStatus()) === 'active',
            'unrelated VPN allocation blocked a route receipt'
        );
    });
    const [completed] = await db`SELECT completed_at FROM edge_task WHERE id=${task}`;
    console.log('PASS VPN config result moves edge_task and reaches the VPN feature');

    // Simulates the event lost after edge_task moved, then the same entry projected again.
    await db`UPDATE vpn_route SET status='error' WHERE id=${route}`;
    // Before a replacement revision is queued, a current ACK must still skip
    // a LAN which has already lost its lease.
    const suspended = crypto.randomUUID();
    await db`INSERT INTO vpn_route(id,network_id,edge_peer_id,lan_interface,target_cidr,virtual_cidr,status,last_error)
        VALUES(${suspended},${network},${node},'guest','192.168.76.0/24',${virtualCidr.replace('172.29.', '172.30.')},'disabled','DHCP')`;
    socket.send(envelope(85, vpnResult));
    await until(
        async () => (await routeStatus()) === 'active',
        'Re-projected VPN result was not delivered again'
    );
    const [after] = await db`SELECT status,completed_at FROM edge_task WHERE id=${task}`;
    assert.equal(after.status, 'succeeded');
    assert.equal(
        after.completed_at.getTime(),
        completed.completed_at.getTime(),
        'a re-projected result must not move the task again'
    );
    const [untouched] = await db`SELECT status,last_error FROM vpn_route WHERE id=${suspended}`;
    assert.equal(untouched.status, 'disabled');
    assert.equal(untouched.last_error, 'DHCP');
    console.log('PASS re-projected VPN result is delivered again from the persisted terminal task');

    const [settled] = await db`SELECT xmin::text AS written FROM vpn_route WHERE id=${route}`;
    socket.send(envelope(85, vpnResult));
    await until(async () => {
        const [row] = await db`SELECT count(*)::int AS delivered FROM outbox_event
            WHERE aggregate_id=${node} AND event_type='edge-config-result' AND published_at IS NOT NULL`;
        return row.delivered >= 3;
    }, 'Duplicate VPN result was not delivered');
    assert.deepEqual(
        (await db`SELECT xmin::text AS written FROM vpn_route WHERE id=${route}`)[0],
        settled,
        'an already applied result must not rewrite the route'
    );
    await db`UPDATE vpn_route SET last_error='stale error' WHERE id=${route}`;
    socket.send(envelope(85, vpnResult));
    await until(async () => {
        const [row] = await db`SELECT status,last_error FROM vpn_route WHERE id=${route}`;
        return row.status === 'active' && row.last_error === '';
    }, 'A success with unchanged status must still clear an old error');

    reportBridge('192.168.77.1', { up: false });
    await expectSuspended(/链路/, 21008);
    const invalidGrant = await apiCall('POST', '/vpn/peers', {
        name: 'Suspended LAN',
        peerType: 'windows',
        publicKey: crypto.getRandomValues(Buffer.alloc(32)).toString('base64'),
        allowedRoutes: [virtualCidr],
    });
    assert.equal(invalidGrant.code, 21011);
    reportBridge('');
    await expectSuspended(/静态/, 21008);
    reportBridge('10.0.0.1', { prefix: 8 });
    await expectSuspended(/没有可用/, 21010);
    reportBridge('192.168.77.255');
    await expectSuspended(/静态/, 21008);
    reportBridge('192.168.77.1', { mode: 0 });
    await until(async () => (await routeStatus()) === 'active', 'legacy LAN did not recover');
    const [restored] =
        await db`SELECT id,virtual_cidr,last_error FROM vpn_route WHERE edge_peer_id=${node} AND status='active'`;
    assert.equal(restored.id, route);
    assert.equal(restored.virtual_cidr, virtualCidr);
    assert.equal(restored.last_error, '');
    console.log(
        'PASS link loss, invalid static IP and exhausted pool suspend without revoking the peer'
    );

    const registrationKey = crypto.getRandomValues(Buffer.alloc(32)).toString('base64');
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status,capability) VALUES
        (${peerNode},${platform},${imei()},'approved',jsonb_build_object('vpn',jsonb_build_object('supportsVpn',true,'publicKey',${registrationKey}::text)))`;
    // Only a logical bridge network can authorize VPN mappings, not a same-named NIC.
    await db`INSERT INTO edge_node_resource(node_id,kind,resource_key,is_up,is_bridge,ipv4,prefix_length)
        VALUES(${peerNode},'interface','lan',true,true,'192.168.78.1',24)`;
    const createBody = { name: 'Created edge', peerType: 'edge', edgeNodeId: peerNode };
    const unmapped = await apiCall('POST', '/vpn/peers', createBody);
    assert.equal(unmapped.code, 21008, 'an EdgeNode without a bridge LAN cannot be mapped');
    assert.equal(
        (await db`SELECT count(*)::int AS count FROM vpn_peer WHERE edge_node_id=${peerNode}`)[0]
            .count,
        0,
        'a failed mapping must discard the new peer'
    );
    await db`INSERT INTO edge_node_resource(node_id,kind,resource_key,address_mode,device,is_up,is_bridge,ipv4,prefix_length)
        VALUES(${peerNode},'network','lan','static','br-lan',true,true,'192.168.78.1',24)`;
    // The registration preflight still sees the old key and LAN. A capability
    // update takes the node lock before changing its inventory. No later
    // report will replay these changes for the previously unregistered node.
    const rotatedKey = crypto.getRandomValues(Buffer.alloc(32)).toString('base64');
    async function registerDuringChange(withdraw: boolean) {
        let registering!: Promise<ApiReply>;
        await db.begin(async (tx) => {
            if (withdraw) {
                await tx`UPDATE edge_node SET enrollment_status='pending' WHERE id=${peerNode}`;
            } else {
                await tx`UPDATE edge_node SET capability=jsonb_set(capability,'{vpn,publicKey}',to_jsonb(${rotatedKey}::text))
                    WHERE id=${peerNode}`;
                await tx`UPDATE edge_node_resource SET ipv4='192.168.79.1'
                    WHERE node_id=${peerNode} AND kind='network'`;
            }
            registering = apiCall('POST', '/vpn/peers', createBody);
            await until(
                async () => {
                    const [reservation] = await tx`SELECT status,revoked_at,release_id FROM vpn_peer
                    WHERE edge_node_id=${peerNode}`;
                    return (
                        reservation?.status === 'revoked' &&
                        !reservation.revoked_at &&
                        !reservation.release_id
                    );
                },
                'registration did not reserve the peer before activation',
                5000
            );
        });
        return registering;
    }
    assert.equal(
        (await registerDuringChange(true)).code,
        21003,
        'activation ignored lost approval'
    );
    assert.equal((await db`SELECT id FROM vpn_peer WHERE edge_node_id=${peerNode}`).length, 0);
    await db`UPDATE edge_node SET enrollment_status='approved' WHERE id=${peerNode}`;
    const created = await registerDuringChange(false);
    assert.equal(created.code, 0);
    const peerRow = async () =>
        (await db`SELECT status,public_key,revoked_at FROM vpn_peer WHERE id=${created.id}`)[0];
    let peer = await peerRow();
    assert.equal(peer.status, 'active');
    assert.equal(peer.public_key, rotatedKey, 'activation used the preflight public key');
    assert.equal(
        (await db`SELECT target_cidr FROM vpn_route WHERE edge_peer_id=${created.id}`)[0]
            .target_cidr,
        '192.168.79.0/24',
        'activation used a bridge from another capability generation'
    );
    assert.equal(peer.revoked_at, null);
    assert.equal(
        (await db`SELECT count(*)::int AS count FROM vpn_peer WHERE edge_node_id=${peerNode}`)[0]
            .count,
        1
    );
    assert.equal(
        (await db`SELECT count(*)::int AS count FROM vpn_route WHERE edge_peer_id=${created.id}`)[0]
            .count,
        1
    );
    const [otherMapping] =
        await db`SELECT id,virtual_cidr FROM vpn_route WHERE edge_peer_id=${created.id}`;
    reportBridge(otherMapping.virtual_cidr.replace('.0/24', '.1'));
    await expectSuspended(/重叠/, 21002);
    reportBridge('192.168.77.1');
    await until(
        async () => (await routeStatus()) === 'active',
        'LAN did not recover after conflict'
    );
    console.log(
        'PASS automatic overlap suspends the old route and manual sync still returns 21002'
    );
    async function manualSync() {
        assert.equal((await apiCall('POST', `/vpn/peers/${node}/sync`)).code, 0);
        return (
            await db`SELECT p.config_revision::text AS version,r.xmin::text AS route_write
            FROM vpn_peer p JOIN vpn_route r ON r.edge_peer_id=p.id WHERE r.id=${route}`
        )[0];
    }
    const previous = await manualSync();
    const forced = await manualSync();
    assert.equal(BigInt(forced.version), BigInt(previous.version) + 1n);
    assert.equal(forced.route_write, previous.route_write);
    console.log('PASS manual sync resends an unchanged configuration without rewriting its LAN');

    // The node is offline with no desktop demand. Changing its LAN must
    // publish one new revision even though both requests are disabled.
    const tasks = async () => db`SELECT request->>'enabled' AS enabled,
        request->>'configVersion' AS version,created_by FROM edge_task
        WHERE node_id=${peerNode} AND task_type='vpn'
        ORDER BY (request->>'configVersion')::bigint`;
    const beforePatch = await tasks();
    assert.equal(beforePatch.at(-1).enabled, 'false');
    const nextVersion = BigInt(beforePatch.at(-1).version) + 1n;
    let patch!: Promise<ApiReply>;
    await db.begin(async (tx) => {
        await tx`LOCK TABLE security_audit_log IN ACCESS EXCLUSIVE MODE`;
        // Stop reconciliation at its demand read. A fresh process must be
        // able to discover the new revision and actor from SQL alone.
        await tx`SAVEPOINT before_demand`;
        await tx`LOCK TABLE edge_task IN ACCESS EXCLUSIVE MODE`;
        patch = apiCall('PATCH', `/vpn/routes/${otherMapping.id}`, {
            virtualCidr: '172.28.78.0/24',
        });
        await until(
            async () => {
                const [row] = await tx`SELECT p.config_pending_by,p.config_revision::text AS version
                FROM vpn_peer p JOIN vpn_route r ON r.edge_peer_id=p.id
                WHERE r.id=${otherMapping.id} AND r.virtual_cidr='172.28.78.0/24'`;
                return row?.config_pending_by === admin && BigInt(row.version) === nextVersion;
            },
            'the committed route had no durable delivery intent',
            5000
        );
        await tx`ROLLBACK TO SAVEPOINT before_demand`;
        await until(
            async () => {
                const [row] = await tx`SELECT p.config_pending_by FROM vpn_peer p JOIN edge_task t
                ON t.node_id=p.edge_node_id AND t.request->>'configVersion'=p.config_revision::text
                WHERE p.id=${created.id} AND p.config_revision=${nextVersion}
                  AND t.task_type='vpn' AND t.request->>'enqueued'='true'`;
                return row?.config_pending_by === null;
            },
            'the audit write delayed VPN delivery',
            5000
        );
    });
    assert.equal((await patch).code, 0);
    const afterPatch = await tasks();
    assert.equal(afterPatch.length, beforePatch.length + 1);
    assert.equal(afterPatch.at(-1).enabled, 'false');
    assert.equal(afterPatch.at(-1).created_by, admin);
    assert.equal((await apiCall('POST', `/vpn/peers/${created.id}/revoke`)).code, 0);
    assert.equal((await peerRow()).status, 'revoked');
    const revoked = await tasks();
    assert.equal(revoked.length, afterPatch.length + 1, 'one persistent stop per revocation');
    assert.equal(BigInt(revoked.at(-1).version), nextVersion + 1n);
    assert.equal(revoked.at(-1).enabled, 'false');
    const revocation = async () =>
        (
            await db`SELECT id,status,revoked_at,release_id,config_revision,config_pending_by,host(assigned_ipv4) AS assigned_ipv4
            FROM vpn_peer WHERE id=${created.id}`
        )[0];
    const original = await revocation();
    assert.ok(original.revoked_at);
    await db`UPDATE edge_node_resource SET is_up=false WHERE node_id=${peerNode} AND kind='network'`;
    assert.equal((await apiCall('POST', '/vpn/peers', createBody)).code, 21008);
    assert.deepEqual(
        await revocation(),
        original,
        'failed reactivation turned a revocation into a temporary registration'
    );
    assert.deepEqual(
        [...(await tasks())],
        [...revoked],
        'failed reactivation lost stop delivery progress'
    );
    await db`UPDATE edge_node_resource SET is_up=true WHERE node_id=${peerNode} AND kind='network'`;
    const reactivated = await apiCall('POST', '/vpn/peers', {
        ...createBody,
        name: 'Reactivated edge',
    });
    assert.equal(reactivated.code, 0);
    assert.equal(reactivated.id, created.id, 'a revoked edge peer is reused');
    assert.equal(
        (await revocation()).assigned_ipv4,
        original.assigned_ipv4,
        'reactivation changed the reserved address'
    );
    peer = await peerRow();
    assert.equal(peer.status, 'active');
    assert.equal(peer.revoked_at, null);
    console.log('PASS new and reused edge peers are mapped while revoked, then activated');
} finally {
    socket?.close();
    await db`DELETE FROM vpn_peer WHERE edge_node_id IN (${node},${peerNode})`.catch(
        () => undefined
    );
    await db`DELETE FROM edge_node WHERE id IN (${node},${peerNode})`.catch(() => undefined);
    await db.close();
}
