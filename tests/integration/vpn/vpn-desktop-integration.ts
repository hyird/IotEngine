import assert from 'node:assert/strict';
import { pbkdf2Sync, randomBytes, randomUUID } from 'node:crypto';
import { consumeServerSentEvents } from '../../../web/lib/sse';
import {
    apiBase as api,
    databaseUrl,
    redisUrl,
} from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
} from '../../fixtures/integration/integration-helpers-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const presence = new Bun.RedisClient(redisUrl);
const platform = '00000000-0000-7000-8000-000000000001';
const admin = ADMIN_USER_ID;
const network = '00000000-0000-7000-8000-000000000004';
const edgeA = randomUUID(),
    edgeB = randomUUID(),
    routeA = randomUUID();
const imeiA = '900000000000001',
    imeiB = '900000000000002';
const roleVpn = randomUUID(),
    roleEdge = randomUUID(),
    user = randomUUID(),
    other = randomUUID();
const suffix = randomBytes(4).toString('hex');
const username = `vpn-${suffix}`,
    othername = `other-${suffix}`;
const password = 'DisposableVpnTest123!';
const releases: Array<() => void> = [];
let seeded = false;
let token = '',
    otherToken = '';
type Reply = { data?: any; error?: { code: number; message: string } };
type DesktopDevice = { id: string; online: boolean };
function check(reply: Reply, code = 0) {
    assert.equal(reply.error?.code ?? 0, code, JSON.stringify(reply.error));
    return reply.data;
}
async function request(
    method: string,
    path: string,
    payload?: unknown,
    bearer = token
): Promise<Reply> {
    const response = await fetch(api + path, {
        method,
        headers: {
            'Content-Type': 'application/json',
            ...(bearer ? { Authorization: `Bearer ${bearer}` } : {}),
        },
        body: payload === undefined ? undefined : JSON.stringify(payload),
        signal: AbortSignal.timeout(15000),
    });
    const result = (await response.json()) as { code: number; message: string; data?: unknown };
    assert.equal(response.ok, result.code === 0, `${method} ${path}: ${JSON.stringify(result)}`);
    return result.code
        ? { error: { code: result.code, message: result.message } }
        : { data: result.data };
}
async function openStream(
    path: string,
    bearer = token,
    expectedCode = 0,
    accept = 'text/event-stream'
) {
    const controller = new AbortController();
    const response = await fetch(api + path, {
        headers: { Accept: accept, ...(bearer ? { Authorization: `Bearer ${bearer}` } : {}) },
        signal: controller.signal,
    });
    if (expectedCode) {
        const error = (await response.json()) as { code: number };
        assert.equal(response.ok, false);
        assert.equal(error.code, expectedCode);
        controller.abort();
        return null!;
    }
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type') ?? '', /text\/event-stream/);
    assert(response.body);
    const queue: Reply[] = [];
    let wake: (() => void) | undefined;
    let ended = false,
        failure: unknown,
        received = 0;
    let lastRoutes: unknown;
    void consumeServerSentEvents(
        response.body,
        (event) => {
            if (event.event === 'heartbeat') return;
            const value = JSON.parse(event.data);
            received++;
            lastRoutes = value.data?.allowedRoutes ?? value.code;
            queue.push(
                value.code
                    ? { error: { code: value.code, message: value.message } }
                    : { data: value.data }
            );
            wake?.();
        },
        controller.signal
    )
        .catch((error) => {
            if (!controller.signal.aborted) failure = error;
        })
        .finally(() => {
            ended = true;
            wake?.();
        });
    const release = () => controller.abort();
    releases.push(release);
    async function next(predicate: (value: Reply) => boolean = () => true): Promise<Reply> {
        for (;;) {
            const item = queue.shift();
            if (item) {
                if (predicate(item)) return item;
                continue;
            }
            if (failure) throw failure;
            assert(!ended, 'SSE ended before expected update: ' + path);
            await new Promise<void>((resolve, reject) => {
                const timer = setTimeout(() => {
                    wake = undefined;
                    reject(
                        new Error(
                            `SSE subscription timed out: ${path}; expected ${predicate}; received=${received}, last routes=${JSON.stringify(lastRoutes)}`
                        )
                    );
                }, 20000);
                wake = () => {
                    clearTimeout(timer);
                    wake = undefined;
                    resolve();
                };
            });
        }
    }
    return { close: release, next };
}
const publicKey = () => randomBytes(32).toString('base64');
const edgeKey = publicKey();
const enroll = (key: string, ids: unknown, bearer = token) =>
    request(
        'POST',
        '/v1/vpn/desktop/peers',
        { name: 'Integration Windows', publicKey: key, edgeNodeIds: ids },
        bearer
    );
const patch = (peer: string, ids: unknown, bearer = token) =>
    request('PATCH', `/v1/vpn/desktop/peers/${peer}`, { edgeNodeIds: ids }, bearer);
function wireField(tag: number, value: number | bigint | Buffer | string) {
    const integer = (input: number | bigint) => {
        let n = BigInt(input);
        const result: number[] = [];
        do {
            let b = Number(n & 127n);
            n >>= 7n;
            if (n) b |= 128;
            result.push(b);
        } while (n);
        return Buffer.from(result);
    };
    if (typeof value === 'number' || typeof value === 'bigint')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const data = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(data.length), data]);
}
function wireFields(data: Buffer, visitBytes?: (tag: number, value: Buffer) => void) {
    const result = new Map<number, bigint | Buffer>();
    let position = 0;
    const integer = () => {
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
        const tag = Number(integer());
        if ((tag & 7) === 0) result.set(tag >> 3, integer());
        else {
            assert.equal(tag & 7, 2);
            const size = Number(integer());
            const value = data.subarray(position, position + size);
            visitBytes?.(tag >> 3, value);
            result.set(tag >> 3, value);
            position += size;
        }
    }
    return result;
}
async function connectEdge() {
    const id = (value: string) => Buffer.from(value.replaceAll('-', ''), 'hex');
    const socket = new WebSocket(api.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    releases.push(() => socket.close());
    let epoch = 0n,
        sequence = 1n;
    const configurations: { version: bigint; target: string }[] = [];
    let targets: string[] = [];
    let virtualCidrs: string[] = [];
    let lastAck: (() => void) | undefined;
    let release: ((error?: string) => void) | undefined;
    let hold = false;
    const envelope = (tag: number, payload: Buffer) =>
        Buffer.concat([
            wireField(1, 6),
            wireField(2, id(randomUUID())),
            wireField(3, id(edgeA)),
            wireField(4, id(platform)),
            wireField(5, epoch),
            wireField(6, Date.now()),
            wireField(8, sequence++),
            wireField(tag, payload),
        ]);
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('Edge Hello timed out')), 10000);
        socket.onopen = () =>
            socket.send(
                envelope(
                    20,
                    Buffer.concat([
                        wireField(1, imeiA),
                        wireField(2, 'fixture'),
                        wireField(35, 1),
                        wireField(37, 1),
                    ])
                )
            );
        socket.onerror = () => {
            clearTimeout(timer);
            reject(new Error('Edge connection failed'));
        };
        socket.onmessage = (event) => {
            const incoming = wireFields(Buffer.from(event.data as ArrayBuffer));
            if (incoming.has(21)) {
                epoch = incoming.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (incoming.has(84)) {
                targets = [];
                virtualCidrs = [];
                const request = wireFields(incoming.get(84) as Buffer, (tag, value) => {
                    if (tag !== 7) return;
                    const route = wireFields(value);
                    virtualCidrs.push(String(route.get(2)));
                    targets.push(String(route.get(3)));
                });
                const version = request.get(2) as bigint;
                configurations.push({ version, target: targets.at(-1) ?? '' });
                const acknowledge = (error?: string) =>
                    socket.send(
                        envelope(
                            85,
                            Buffer.concat([
                                wireField(1, request.get(1) as Buffer),
                                wireField(2, version),
                                error ? wireField(5, error) : wireField(3, 1),
                            ])
                        )
                    );
                if (hold) {
                    hold = false;
                    release = acknowledge;
                } else {
                    lastAck = acknowledge;
                    acknowledge();
                }
            }
        };
    });
    return {
        configurations,
        epoch: String(epoch),
        holdNext() {
            hold = true;
        },
        acknowledge(error?: string) {
            assert.ok(release);
            release(error);
            release = undefined;
        },
        get targets() {
            return targets;
        },
        get virtualCidrs() {
            return virtualCidrs;
        },
        repeatAck() {
            assert.ok(lastAck);
            lastAck();
        },
        report(address: string, options: { dhcp?: boolean; extra?: string } = {}) {
            const bridge = (name: string, ip: string, dhcp = false) =>
                wireField(
                    5,
                    Buffer.concat([
                        wireField(1, name),
                        wireField(2, dhcp ? 1 : 2),
                        wireField(3, name),
                        wireField(4, 1),
                        wireField(5, 1),
                        ...(ip ? [wireField(7, ip), wireField(8, 24)] : []),
                    ])
                );
            const networks = [bridge('lan', address, options.dhcp)];
            if (options.extra !== undefined) networks.push(bridge('br-extra', options.extra, true));
            const vpn = Buffer.concat([wireField(1, 1), wireField(4, edgeKey)]);
            socket.send(envelope(26, Buffer.concat([...networks, wireField(6, vpn)])));
        },
        close: () => socket.close(),
    };
}
const adminToken = await issueAccessToken(db, admin);
const viewChanged = (topic: string, id = '') =>
    presence.send('PUBLISH', [sharedChannel(redisUrl, `live:topic:${topic}`), id]);
async function permissions(role: string, values: string[]) {
    check(await request('PUT', `/v1/roles/${role}`, { permissions: values }, adminToken));
}
async function waitForVpn(predicate: () => Promise<boolean>, description: string) {
    const until = performance.now() + 10000;
    do {
        if (await predicate()) return;
        await Bun.sleep(10);
    } while (performance.now() < until);
    assert.fail(description);
}

async function otherEdgeAccess(enabled: boolean) {
    check(
        await request(
            'PUT',
            `/v1/users/${other}`,
            {
                role_ids: enabled ? [roleVpn, roleEdge] : [roleVpn],
            },
            adminToken
        )
    );
}

// Hold the SQL read after a real change to the other VPN user's Edge access.
// The first user's demand must still be visible in the blocked snapshot.
async function holdDemandSnapshot(change: () => Promise<void>) {
    await db.begin(async (tx) => {
        await tx`LOCK TABLE edge_task IN ACCESS EXCLUSIVE MODE`;
        await otherEdgeAccess(false);
        await waitForVpn(async () => {
            const [state] = await tx`SELECT EXISTS(
              SELECT 1 FROM pg_locks WHERE relation='edge_task'::regclass AND NOT granted
                AND mode='AccessShareLock' AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
            ) AS blocked`;
            return state.blocked;
        }, 'Hub did not reach its Edge demand read');
        const [locks] = await tx`SELECT
            pg_try_advisory_xact_lock(5282804697543808071::bigint) AS reconciliation,
            pg_try_advisory_xact_lock(5282804697543808068::bigint) AS allocation`;
        assert.ok(locks.reconciliation && locks.allocation, 'snapshot read held a VPN transaction');
        await change();
    });
}

const sqlState = (expected: string) => (error: { errno?: string; code?: string }) =>
    error.errno === expected || error.code === expected;

async function routeOwnership() {
    const isolated = randomUUID();
    const gateway = randomUUID();
    const windows = randomUUID();
    const route = randomUUID();
    await db`INSERT INTO vpn_network(id,name,overlay_cidr,status)
        VALUES (${isolated},${'isolated-' + suffix},'100.97.0.0/16','disabled')`;
    try {
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,assigned_ipv4,status)
            VALUES (${gateway},${isolated},'edge',${edgeA},'Gateway','100.97.0.2','pending')`;
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4)
            VALUES (${windows},${isolated},'windows',${user},'Client',${publicKey()},'100.97.0.3')`;
        await assert.rejects(
            db`INSERT INTO vpn_route(id,network_id,edge_peer_id,lan_interface,target_cidr,virtual_cidr)
                VALUES (${route},${isolated},${edgeA},'lan','192.168.8.0/24','172.31.18.0/24')`,
            sqlState('23503'),
            'a peer for the same Edge node in another network cannot own this route'
        );
        await db`INSERT INTO vpn_route(id,network_id,edge_peer_id,lan_interface,target_cidr,virtual_cidr)
            VALUES (${route},${isolated},${gateway},'lan','192.168.8.0/24','172.31.18.0/24')`;
        await assert.rejects(
            db`UPDATE vpn_route SET edge_peer_id=${windows} WHERE id=${route}`,
            sqlState('23503'),
            'a Windows peer cannot own a route'
        );
        await assert.rejects(
            db`UPDATE vpn_route SET edge_peer_id=${windows},edge_peer_type='windows' WHERE id=${route}`,
            sqlState('23514'),
            'the route owner type cannot be overridden'
        );
        await assert.rejects(
            db`UPDATE vpn_peer SET peer_type='windows',edge_node_id=NULL,user_id=${user}
                WHERE id=${gateway}`,
            sqlState('23503'),
            'the owner of a route must remain an Edge peer'
        );
        await assert.rejects(
            db`UPDATE vpn_peer SET assigned_ipv4='100.97.0.2/24' WHERE id=${windows}`,
            sqlState('23514'),
            'an address mask cannot bypass the allocation barrier'
        );
        await assert.rejects(
            db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,assigned_ipv4,status)
                VALUES (${randomUUID()},${isolated},'edge',${edgeA},'Duplicate','100.97.0.4','pending')`,
            sqlState('23505'),
            'each Edge node must have one peer per network'
        );
    } finally {
        await db`DELETE FROM vpn_network WHERE id=${isolated}`;
    }
    assert.equal((await db`SELECT 1 FROM vpn_route WHERE id=${route}`).length, 0);
    console.log('PASS network-scoped Edge route ownership and cascading cleanup');
}

async function recoveredDeadlines() {
    const staged = randomUUID(),
        revoked = randomUUID(),
        desktop = randomUUID(),
        firstSweep = randomUUID(),
        canary = randomUUID();
    const key = `iot:vpn:desktop:sessions:${desktop}`;
    const leaseFor = (ms: number) =>
        presence.send('EVAL', [
            `local t=redis.call('TIME'); local now=t[1]*1000+math.floor(t[2]/1000);
             redis.call('ZADD',KEYS[1],now+tonumber(ARGV[1]),'renewing');
             redis.call('PEXPIRE',KEYS[1],ARGV[1]); return 1`,
            '1',
            key,
            String(ms),
        ]);
    const status = async (id: string) =>
        (await db`SELECT status FROM vpn_peer WHERE id=${id}`)[0]?.status;
    try {
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES
            (${staged},${platform},'900000000000061','approved'),
            (${revoked},${platform},'900000000000062','approved')`;
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4,client_managed,updated_at)
            VALUES (${desktop},${network},'windows',${user},'Renewing',${publicKey()},'100.96.0.61',TRUE,now()-interval '1 minute'),
                   (${firstSweep},${network},'windows',${user},'Initial sweep',${publicKey()},'100.96.0.62',TRUE,now()-interval '1 minute')`;
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,assigned_ipv4,status,updated_at,revoked_at,config_pending_by)
            VALUES (${staged},${network},'edge',${staged},'Unfinished','100.96.0.63','revoked',now()-interval '42 seconds',NULL,NULL),
                   (${revoked},${network},'edge',${revoked},'Stopped','100.96.0.64','revoked',now()-interval '1 minute',now()-interval '1 minute',${admin})`;
        await db`INSERT INTO vpn_route(id,network_id,edge_peer_id,lan_interface,target_cidr,virtual_cidr)
            VALUES (${randomUUID()},${network},${staged},'lan','192.168.91.0/24','172.31.91.0/24')`;
        // The first full snapshot discovers a pre-existing reservation still
        // within grace and an earlier Redis lease, as on a short restart.
        await leaseFor(1500);
        await otherEdgeAccess(false);
        await waitForVpn(
            async () => (await status(firstSweep)) === 'revoked',
            'no recovery snapshot'
        );
        assert.equal(await status(staged), 'revoked');
        assert.equal(await status(desktop), 'active');
        await leaseFor(5500);
        // This direct fixture is invisible to the snapshot. Any full Hub
        // reconcile at the old lease deadline would also revoke this peer.
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4,client_managed,updated_at)
            VALUES (${canary},${network},'windows',${user},'No sweep',${publicKey()},'100.96.0.65',TRUE,now()-interval '1 minute')`;
        await waitForVpn(
            async () => !(await status(staged)),
            'abandoned registration was never reclaimed'
        );
        assert.equal((await db`SELECT 1 FROM vpn_route WHERE edge_peer_id=${staged}`).length, 0);
        assert.equal(
            await status(canary),
            'active',
            'renewal or temporary Edge cleanup triggered a full Hub sweep'
        );
        assert.equal(await status(desktop), 'active');
        const [stop] =
            await db`SELECT revoked_at,config_pending_by FROM vpn_peer WHERE id=${revoked}`;
        assert.ok(stop.revoked_at);
        assert.equal(stop.config_pending_by, admin, 'reclaim lost a durable stop');
        await waitForVpn(
            async () => (await status(desktop)) === 'revoked',
            'renewed lease never expired'
        );
        assert.equal(await status(canary), 'revoked', 'actual lease loss did not reconcile');
        await otherEdgeAccess(true);
        console.log(
            'PASS renewed desktop avoids Hub work; abandoned Edge and true lease loss wake independently'
        );
    } finally {
        await presence.del(key);
        await db`DELETE FROM edge_node WHERE id IN (${staged},${revoked})`;
        await db`DELETE FROM vpn_peer WHERE id IN (${desktop},${firstSweep},${canary})`;
    }
}

async function trailingDemand() {
    // The new idle Peer is invisible to the blocked snapshot. Only a later
    // reconciliation can reclaim it, without another RPC or a periodic sweep.
    const stale = randomUUID();
    await holdDemandSnapshot(async () => {
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4,status,client_managed,created_at,updated_at)
            VALUES(${stale},${network},'windows',${user},'Trailing demand',${publicKey()},'100.96.0.31'::inet,'active',TRUE,NOW()-INTERVAL '60 seconds',NOW()-INTERVAL '60 seconds')`;
        await otherEdgeAccess(true);
        const [row] = await db`SELECT count(*)::int AS waiting FROM pg_locks
            WHERE relation='edge_task'::regclass AND NOT granted AND mode='AccessShareLock'
              AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`;
        assert.equal(row.waiting, 1, 'Hub snapshots overlapped');
    });
    await waitForVpn(async () => {
        const [row] = await db`SELECT status,release_id FROM vpn_peer WHERE id=${stale}`;
        return row.status === 'revoked' && !row.release_id;
    }, 'finishing an older snapshot swallowed the pending reconciliation');
    assert.equal(
        await presence.exists('iot:vpn:hub:schedule:v2'),
        false,
        'Hub still uses a global Redis schedule'
    );
    console.log('PASS one Hub writer and trailing local demand recovery');
}

try {
    assert.equal(
        (await db`SELECT to_regclass('public.vpn_effective_edge_access') AS name`)[0].name,
        'vpn_effective_edge_access'
    );
    const salt = randomBytes(16);
    const hash = `pbkdf2_sha256$210000$${salt.toString('hex')}$${pbkdf2Sync(password, salt, 210000, 32, 'sha256').toString('hex')}`;
    await db`INSERT INTO sys_role(id,code,name,status,permissions) VALUES
        (${roleVpn},${'vpn-' + suffix},'VPN','enabled','["iot:vpn:query","iot:vpn:enroll"]'::jsonb),
        (${roleEdge},${'edge-' + suffix},'Edge','enabled','["iot:edge:query"]'::jsonb)`;
    seeded = true;
    await db`INSERT INTO sys_user(id,username,password_hash,nickname,status) VALUES
        (${user},${username},${hash},'VPN test','enabled'),(${other},${othername},${hash},'Other test','enabled')`;
    for (const account of [user, other])
        for (const role of [roleVpn, roleEdge])
            await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES (${randomUUID()},${account},${role})`;
    await db`UPDATE vpn_network SET hub_public_key=${publicKey()},hub_endpoint='127.0.0.1',hub_listen_port=51820,status='enabled' WHERE id=${network}`;
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
        VALUES (${randomUUID()},'user',${user},'vpn_network',${network},'["control"]'::jsonb,${admin})`;
    await trailingDemand();
    await recoveredDeadlines();
    for (const [edge, name, address, imei] of [
        [edgeA, 'Edge A', '100.96.0.20', imeiA],
        [edgeB, 'Edge B', '100.96.0.21', imeiB],
    ]) {
        await db`INSERT INTO edge_node(id,platform_id,imei,name,model,enrollment_status,approved_by,approved_at,capability) VALUES
            (${edge},${platform},${imei},${name},'test','approved',${admin},NOW(),'{"vpn":{"supportsVpn":true}}'::jsonb)`;
        await db`INSERT INTO vpn_peer(id,network_id,peer_type,edge_node_id,name,public_key,assigned_ipv4,status) VALUES
            (${edge},${network},'edge',${edge},${name},${edge === edgeA ? edgeKey : publicKey()},${address}::inet,'active')`;
    }
    await db`INSERT INTO vpn_route(id,network_id,edge_peer_id,lan_interface,target_cidr,virtual_cidr,created_by,status) VALUES
        (${routeA},${network},${edgeA},'lan','192.168.1.0/24','172.31.10.0/24',${admin},'active')`;
    await routeOwnership();
    const login = check(await request('POST', '/v1/auth/login', { username, password }, ''));
    assert.ok(login.token);
    assert.ok(login.refresh_token);
    const refreshed = check(
        await request('POST', '/v1/auth/refresh', { refresh_token: login.refresh_token }, '')
    );
    token = refreshed.token;
    otherToken = check(
        await request('POST', '/v1/auth/login', { username: othername, password }, '')
    ).token;
    console.log('PASS actual login and refresh_token contract');
    const initialDevices = check(await request('GET', '/v1/vpn/desktop/devices'));
    assert.equal(initialDevices.filter((d: any) => [edgeA, edgeB].includes(d.id)).length, 2);
    check(await request('GET', '/v1/vpn/networks?pageSize=101'), 10001);
    check(await request('GET', '/v1/vpn/desktop/peers/invalid/config'), 10001);
    check(await request('POST', '/v1/vpn/desktop/peers', []), 10002);
    check(await request('POST', '/v1/vpn/peers', {}), 11007);
    console.log('PASS ordinary HTTP snapshots, typed query/path validation and write permissions');
    assert.equal(check(await request('GET', '/v1/vpn/networks')).list[0]?.id, network);
    assert.deepEqual(check(await request('GET', '/v1/vpn/networks?page=2&pageSize=1')), {
        list: [],
        total: 1,
        page: 2,
        pageSize: 1,
        totalPages: 1,
    });
    console.log('PASS default network HTTP read');

    assert.equal(initialDevices.find((d: DesktopDevice) => d.id === edgeA).online, false);
    await db`UPDATE edge_node SET last_seen_at=NOW() - INTERVAL '1 day' WHERE id=${edgeA}`;
    await presence.set(`iot:edge:session:${edgeA}`, 'disposable-session');
    assert.equal(
        check(await request('GET', '/v1/vpn/desktop/devices')).find(
            (d: DesktopDevice) => d.id === edgeA
        ).online,
        true
    );
    await db`UPDATE edge_node SET last_seen_at=NOW() WHERE id=${edgeA}`;
    await presence.del(`iot:edge:session:${edgeA}`);
    assert.equal(
        check(await request('GET', '/v1/vpn/desktop/devices')).find(
            (d: DesktopDevice) => d.id === edgeA
        ).online,
        false
    );
    console.log(
        'PASS desktop online follows live Edge session, independent of stale or fresh telemetry timestamp'
    );
    const edge = await connectEdge();
    assert.equal(
        (await db`SELECT vpn_desktop_user_authorized(${user}::uuid) AS allowed`)[0].allowed,
        true
    );
    const staleActivePeer = randomUUID();
    await db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4,status,client_managed,created_at,updated_at)
        VALUES (${randomUUID()},${network},'windows',${user},'Previously revoked client',${publicKey()},'100.96.0.2'::inet,'revoked',TRUE,NOW()-INTERVAL '120 seconds',NOW()-INTERVAL '120 seconds'),
               (${staleActivePeer},${network},'windows',${user},'Unused stale client',${publicKey()},'100.96.0.2'::inet,'active',TRUE,NOW()-INTERVAL '60 seconds',NOW()-INTERVAL '60 seconds')`;
    const key = publicKey();
    const first = check(await enroll(key, [edgeA]));
    const peer = first.peerId;
    assert.equal(
        (await db`SELECT status FROM vpn_peer WHERE id=${staleActivePeer}`)[0].status,
        'revoked',
        'unused active Windows peer must be revoked and reclaimed'
    );
    assert.equal(
        first.assignedIpv4,
        '100.96.0.2',
        'historical revoked and unused rows must no longer reserve an address'
    );
    assert.deepEqual(first.edgeNodeIds, [edgeA]);
    assert.deepEqual(first.allowedRoutes.sort(), [
        '100.96.0.1/32',
        '100.96.0.20/32',
        '172.31.10.0/24',
    ]);
    assert.equal('privateKey' in first, false);
    assert.equal(first.publicKey, key);
    assert.equal(first.persistentKeepalive, 30);
    async function requestedState(enabled: boolean) {
        for (let attempt = 0; attempt < 650; ++attempt) {
            const rows =
                await db`SELECT request->>'enabled' AS enabled,status FROM edge_task WHERE task_type='vpn' AND request->>'peerId'=${edgeA} ORDER BY created_at DESC,id DESC LIMIT 1`;
            if (rows[0]?.enabled === String(enabled) && rows[0]?.status === 'succeeded') return;
            await Bun.sleep(100);
        }
        assert.fail(`node demand did not become ${enabled}`);
    }
    await requestedState(false);
    assert.equal(
        (await db`SELECT virtual_cidr::text AS cidr FROM vpn_route WHERE id=${routeA}`)[0].cidr,
        '172.31.10.0/24'
    );
    assert.equal(
        (await db`SELECT status FROM vpn_route WHERE id=${routeA}`)[0].status,
        'active',
        'a successful tunnel stop must retain allocated route availability'
    );
    assert.deepEqual(
        check(await request('GET', '/v1/vpn/desktop/devices')).find((d: any) => d.id === edgeA)
            .virtualCidrs,
        ['172.31.10.0/24']
    );
    const eventsPath = `/v1/vpn/desktop/peers/${peer}/config/events`;
    const excluded = await fetch(api + eventsPath, {
        headers: { Authorization: `Bearer ${token}`, Accept: '*/*;q=1, text/event-stream;q=0' },
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(excluded.status, 406);
    assert.equal((await excluded.json()).code, 10005);
    assert.equal(
        Number(await presence.send('ZCARD', [`iot:vpn:desktop:sessions:${peer}`])),
        0,
        'an unacceptable stream must not acquire a VPN lease'
    );
    edge.holdNext();
    const demandA = await openStream(eventsPath, token, 0, 'text/*');
    await demandA.next();
    async function waitForConfig(predicate: () => boolean | Promise<boolean>) {
        for (let attempt = 0; attempt < 200; ++attempt) {
            if (await predicate()) return;
            await Bun.sleep(50);
        }
        assert.fail('Edge configuration did not converge');
    }
    await waitForConfig(() => edge.configurations.at(-1)?.target === '192.168.1.0/24');
    const enabling = edge.configurations.at(-1)!;
    edge.report('192.168.1.1');
    edge.report('192.168.1.1');
    edge.report('192.168.2.1');
    await waitForConfig(async () => {
        const [row] =
            await db`SELECT p.config_revision FROM vpn_peer p JOIN vpn_route r ON r.edge_peer_id=p.id
            WHERE p.id=${edgeA} AND r.target_cidr='192.168.2.0/24' AND p.config_revision>${enabling.version}`;
        return !!row;
    });
    assert.equal(edge.configurations.at(-1), enabling, 'do not overlap node VPN operations');
    edge.acknowledge();
    await requestedState(true);
    const remapped = { version: enabling.version + 1n, target: '192.168.2.0/24' };
    assert.deepEqual(
        edge.configurations.at(-1),
        remapped,
        'only the bridge change needs a revision'
    );
    edge.report('192.168.2.1');
    edge.report('192.168.1.1');
    await waitForConfig(() => edge.configurations.at(-1)?.target === enabling.target);
    await requestedState(true);
    const restored = edge.configurations.at(-1)!;
    assert.equal(
        restored.version,
        remapped.version + 1n,
        'successful config survives a repeat report'
    );
    edge.close();
    const reconnected = await connectEdge();
    reconnected.report('192.168.1.1');
    await waitForConfig(() => reconnected.configurations.length > 0);
    await requestedState(true);
    assert.deepEqual(reconnected.configurations, [
        { version: restored.version + 1n, target: enabling.target },
    ]);
    console.log('PASS duplicate capabilities, single-flight remapping and real Edge reconnect');

    const lanCidr = '172.31.10.0/24';
    const overlays = ['100.96.0.1/32', '100.96.0.20/32'];
    const deviceA = async () =>
        check(await request('GET', '/v1/vpn/desktop/devices')).find(
            (d: DesktopDevice) => d.id === edgeA
        );
    const routesA = async () =>
        db`SELECT id,lan_interface,target_cidr,virtual_cidr,enabled,status,last_error
           FROM vpn_route WHERE edge_peer_id=${edgeA} ORDER BY lan_interface`;
    let version = reconnected.configurations.at(-1)!.version;
    async function nextTargets(expected: string[]) {
        const next = ++version;
        await waitForConfig(() => reconnected.configurations.at(-1)!.version >= next);
        await requestedState(true);
        assert.equal(reconnected.configurations.at(-1)!.version, next);
        assert.deepEqual([...reconnected.targets].sort(), expected);
    }

    reconnected.report('', { dhcp: true, extra: '' });
    await nextTargets([]);
    const withdrawn = await demandA.next((x) => x.data?.allowedRoutes.length === 2);
    assert.deepEqual(withdrawn.data.allowedRoutes.sort(), overlays);
    const waiting = await deviceA();
    assert.equal(waiting.online, true, 'DHCP wait does not close the node session');
    assert.deepEqual(waiting.virtualCidrs, []);
    const [reserved, ...unassigned] = await routesA();
    assert.equal(unassigned.length, 0, 'a DHCP bridge without a lease cannot allocate a new route');
    assert.equal(reserved.id, routeA);
    assert.equal(reserved.virtual_cidr, lanCidr);
    assert.equal(reserved.status, 'disabled');
    assert.match(reserved.last_error, /DHCP/);
    reconnected.report('', { dhcp: true });
    reconnected.report('192.168.1.117', { dhcp: true });
    await nextTargets(['192.168.1.0/24']);
    const resumed = await demandA.next((x) => x.data?.allowedRoutes.includes(lanCidr));
    assert.deepEqual(resumed.data.allowedRoutes.sort(), [...overlays, lanCidr]);
    assert.deepEqual(
        (await routesA()).map((row) => row.id),
        [routeA]
    );
    console.log('PASS DHCP lease loss withdraws only the LAN and recovery reuses the mapping');

    const extra = '192.168.9.1';
    const both = ['192.168.1.0/24', '192.168.9.0/24'];
    reconnected.report('192.168.1.117', { dhcp: true });
    reconnected.report('192.168.1.117', { dhcp: true, extra });
    await nextTargets(both);
    const [second, primary] = await routesA();
    assert.equal(second.lan_interface, 'br-extra');
    assert.equal(primary.id, routeA);
    assert.notEqual(second.virtual_cidr, lanCidr);
    await demandA.next((x) => x.data?.allowedRoutes.includes(second.virtual_cidr));
    reconnected.report('192.168.1.117', { dhcp: true });
    await nextTargets(['192.168.1.0/24']);
    const partial = await demandA.next((x) => x.data?.allowedRoutes.length === 3);
    assert.deepEqual(partial.data.allowedRoutes.sort(), [...overlays, lanCidr]);
    assert.deepEqual((await deviceA()).virtualCidrs, [lanCidr]);
    const [missing] = await routesA();
    assert.equal(missing.id, second.id);
    assert.equal(missing.status, 'disabled');
    assert.equal(missing.virtual_cidr, second.virtual_cidr);
    reconnected.report('192.168.1.117', { dhcp: true, extra });
    await nextTargets(both);
    assert.deepEqual([...(await routesA())], [second, primary]);

    await db`UPDATE vpn_route SET enabled=false,status='disabled' WHERE id=${second.id}`;
    reconnected.report('192.168.1.1', { extra });
    await nextTargets(['192.168.1.0/24']);
    const [manual] = await routesA();
    assert.equal(manual.enabled, false);
    assert.equal(manual.status, 'disabled');
    assert.deepEqual((await deviceA()).virtualCidrs, [lanCidr]);
    console.log(
        'PASS one missing bridge is withdrawn independently and admin disable survives reports'
    );
    async function replayCapability(sessionEpoch: string, key = edgeKey) {
        const id = randomUUID();
        const payload = { data: { nodeId: edgeA, publicKey: key, sessionEpoch } };
        await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload)
            VALUES(${id},'edge-capability','vpn',${edgeA},'notify',1,${payload}::jsonb)`;
        // A duplicate terminal receipt activates only the VPN outbox.
        reconnected.repeatAck();
        await waitForConfig(async () =>
            Boolean(
                (await db`SELECT published_at FROM outbox_event WHERE id=${id}`)[0]?.published_at
            )
        );
    }
    const appliedRows = async () =>
        (
            await db`SELECT p.xmin::text AS peer_write,r.xmin::text AS route_write,
            p.config_revision,p.public_key FROM vpn_peer p JOIN vpn_route r ON r.edge_peer_id=p.id
            WHERE r.id=${routeA}`
        )[0];
    const applied = await appliedRows();
    await replayCapability(edge.epoch);
    assert.deepEqual(await appliedRows(), applied, 'late delivery from the previous session');
    await replayCapability(reconnected.epoch, publicKey());
    assert.deepEqual(await appliedRows(), applied, 'delivery for a superseded public key');
    await replayCapability(reconnected.epoch);
    assert.deepEqual(
        await appliedRows(),
        applied,
        'duplicate delivery must not rewrite peer or LAN'
    );

    // A crash between the SQL commit and Redis enqueue leaves a pending task
    // with no queue entry. Redelivery must repair it without a new revision.
    const pending = randomUUID();
    await db`WITH advanced AS (
        UPDATE vpn_peer SET config_revision=config_revision+1 WHERE id=${edgeA} RETURNING config_revision
    ) INSERT INTO edge_task(id,node_id,task_type,request,created_by)
        SELECT ${pending},t.node_id,'vpn',
            jsonb_set(t.request-'sessionEpoch','{configVersion}',to_jsonb(a.config_revision)),t.created_by
        FROM edge_task t CROSS JOIN advanced a
        WHERE t.node_id=${edgeA} AND t.task_type='vpn' AND t.request->>'peerId'=${edgeA}
            AND t.request->>'configVersion'=(a.config_revision-1)::text`;
    reconnected.holdNext();
    await replayCapability(reconnected.epoch);
    const retriedVersion = ++version;
    await waitForConfig(() => reconnected.configurations.at(-1)!.version === retriedVersion);
    assert.equal((await db`SELECT status FROM edge_task WHERE id=${pending}`)[0].status, 'running');
    // Hub configuration is disabled in this fixture, but only a real Hub
    // reconciliation can acknowledge a release. No desktop RPC triggers it.
    const stalePeer = randomUUID();
    await db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4,status,client_managed,updated_at)
        VALUES (${stalePeer},${network},'windows',${user},'Pending route change',${publicKey()},'100.96.0.30'::inet,'active',TRUE,NOW()-INTERVAL '60 seconds')`;
    reconnected.acknowledge('apply rejected');
    await waitForVpn(async () => {
        const [removed] = await db`SELECT status,release_id FROM vpn_peer WHERE id=${stalePeer}`;
        const [, lan] = await routesA();
        return (
            removed.status === 'revoked' &&
            !removed.release_id &&
            lan.status === 'error' &&
            lan.last_error === 'apply rejected'
        );
    }, 'the rejected route did not reach Hub reconciliation');
    assert.deepEqual((await deviceA()).virtualCidrs, []);
    assert.equal(reconnected.configurations.at(-1)?.version, retriedVersion);
    reconnected.report('192.168.1.1', { extra });
    await nextTargets(['192.168.1.0/24']);
    await waitForConfig(async () => {
        const [, lan] = await routesA();
        return lan.status === 'active' && lan.last_error === '';
    });
    assert.deepEqual((await deviceA()).virtualCidrs, [lanCidr]);
    assert.equal((await routesA())[0].enabled, false);
    console.log(
        'PASS fenced replay, lost dispatch recovery and unchanged report after apply failure'
    );

    const demandB = await openStream(`/v1/vpn/desktop/peers/${peer}/config/events`);
    await demandB.next();
    demandA.close();
    for (
        let attempt = 0;
        attempt < 200 &&
        Number(await presence.send('ZCARD', [`iot:vpn:desktop:sessions:${peer}`])) !== 1;
        ++attempt
    )
        await Bun.sleep(100);
    await requestedState(true);
    assert.equal(
        Number(await presence.send('ZCARD', [`iot:vpn:desktop:sessions:${peer}`])),
        1,
        'closing one connection preserves another'
    );
    demandB.close();
    await requestedState(false);
    const demandC = await openStream(`/v1/vpn/desktop/peers/${peer}/config/events`);
    await demandC.next();
    await requestedState(true);
    check(await patch(peer, []));
    await requestedState(false);
    check(await patch(peer, [edgeA]));
    await requestedState(true);
    demandC.close();
    await requestedState(false);
    // No SSE is open: loss of permission cannot be masked by a connection
    // close or an HTTP reconcile. The second auth event lands after the first
    // snapshot was taken and must withdraw actual device access.
    const sessionKey = `iot:vpn:desktop:sessions:${peer}`;
    await permissions(roleEdge, []);
    await presence.send('ZADD', [sessionKey, String(Date.now() + 30000), 'auth-fixture']);
    await presence.send('PEXPIRE', [sessionKey, '30000']);
    await permissions(roleEdge, ['iot:edge:query']);
    await requestedState(true);
    await holdDemandSnapshot(async () => {
        await permissions(roleVpn, ['iot:vpn:query']);
    });
    await waitForVpn(async () => {
        const [task] = await db`SELECT request->>'enabled' AS enabled,status FROM edge_task
           WHERE task_type='vpn' AND node_id=${edgeA} ORDER BY created_at DESC,id DESC LIMIT 1`;
        return task?.enabled === 'false' && task.status === 'succeeded';
    }, 'permission revocation lost behind an in-flight Hub snapshot');
    await presence.del(sessionKey);
    await otherEdgeAccess(true);
    await permissions(roleVpn, ['iot:vpn:query', 'iot:vpn:enroll']);
    console.log('PASS trailing permission revocation stops a real Edge without a desktop RPC');
    // A durable desktop session without an SSE connection models a client whose
    // Worker disappeared without running closeDesktopSession. Only its actual
    // Redis deadline may trigger demand shrinkage; no follow-up RPC does so.
    const expiringPeer = randomUUID();
    await db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4,status,client_managed,created_at,updated_at)
        VALUES (${expiringPeer},${network},'windows',${user},'Expiring idle client',${publicKey()},'100.96.0.3'::inet,'active',TRUE,NOW()-INTERVAL '41 seconds',NOW()-INTERVAL '41 seconds')`;
    await presence.send('EVAL', [
        `local t=redis.call('TIME'); local now=t[1]*1000+math.floor(t[2]/1000);
        redis.call('ZADD',KEYS[1],now+5000,'lost-worker-session');
        redis.call('PEXPIRE',KEYS[1],6000); return 1`,
        '1',
        `iot:vpn:desktop:sessions:${peer}`,
    ]);
    check(await patch(peer, [edgeA]));
    assert.equal(
        (await db`SELECT status FROM vpn_peer WHERE id=${expiringPeer}`)[0].status,
        'active',
        'peer within grace window stays active'
    );
    await requestedState(true);
    const expiryTasks = Number(
        (
            await db`SELECT count(*) AS count FROM edge_task WHERE task_type='vpn' AND request->>'peerId'=${edgeA}`
        )[0].count
    );
    await requestedState(false);
    assert.equal(
        Number(
            (
                await db`SELECT count(*) AS count FROM edge_task WHERE task_type='vpn' AND request->>'peerId'=${edgeA}`
            )[0].count
        ),
        expiryTasks + 1,
        'deadline expiry sends one effective disable across Workers'
    );
    assert.equal(
        (await db`SELECT status FROM vpn_peer WHERE id=${expiringPeer}`)[0].status,
        'revoked',
        'scheduled reconciliation revokes idle Windows peer and reclaims its IP'
    );
    await presence.del(`iot:vpn:desktop:sessions:${peer}`);
    assert.equal(
        (await db`SELECT host(assigned_ipv4) AS address FROM vpn_peer WHERE id=${edgeA}`)[0]
            .address,
        '100.96.0.20'
    );
    assert.equal(
        (await db`SELECT virtual_cidr::text AS cidr FROM vpn_route WHERE id=${routeA}`)[0].cidr,
        '172.31.10.0/24'
    );
    console.log(
        'PASS saved capability and preallocated mappings stay off, live selection enables VPN, last client closes it without reallocating'
    );
    // Make an otherwise invisible database edit observable on the *next*
    // snapshot. Payload deduplication alone cannot hide a redundant requery.
    const observer = check(await enroll(publicKey(), []));
    const observerPath = `/v1/vpn/desktop/peers/${observer.peerId}`;
    const observing = await openStream(`${observerPath}/config/events`);
    assert.deepEqual((await observing.next()).data.edgeNodeIds, []);
    await db`UPDATE vpn_peer SET name='private desktop change' WHERE id=${observer.peerId}`;
    const sharedClient = check(await enroll(publicKey(), [edgeA]));
    const sharedA = await openStream(`/v1/vpn/desktop/peers/${peer}/config/events`);
    await sharedA.next();
    const sharedB = await openStream(`/v1/vpn/desktop/peers/${sharedClient.peerId}/config/events`);
    await sharedB.next();
    await requestedState(true);
    const tasksBefore = Number(
        (
            await db`SELECT count(*) AS count FROM edge_task WHERE task_type='vpn' AND request->>'peerId'=${edgeA}`
        )[0].count
    );
    await Bun.sleep(16000);
    assert.equal(
        Number(
            (
                await db`SELECT count(*) AS count FROM edge_task WHERE task_type='vpn' AND request->>'peerId'=${edgeA}`
            )[0].count
        ),
        tasksBefore,
        'lease renewal must not resend a VPN configuration'
    );
    sharedA.close();
    for (
        let attempt = 0;
        attempt < 200 &&
        Number(await presence.send('ZCARD', [`iot:vpn:desktop:sessions:${peer}`])) !== 0;
        ++attempt
    )
        await Bun.sleep(100);
    await requestedState(true);
    check(await request('DELETE', `/v1/vpn/desktop/peers/${sharedClient.peerId}`));
    await requestedState(false);
    sharedB.close();
    const selection = check(await patch(observer.peerId.toUpperCase(), [edgeB]));
    const observed = await observing.next();
    assert.equal(observed.data.name, 'private desktop change');
    assert.deepEqual(
        observed.data.edgeNodeIds,
        [edgeB],
        'unrelated desktop open/close refreshed the observer'
    );
    assert.equal(observed.data.configRevision, selection.configRevision);
    observing.close();
    check(await request('DELETE', observerPath));
    console.log(
        'PASS two distinct clients share one enabled node; renewal sends no duplicate task and only the last user stops VPN'
    );
    // An inaccessible Hub identity must leave a durable release, even on
    // repeat DELETE. The address stays unique until the Hub can confirm it.
    const failedRelease = check(await enroll(publicKey(), [edgeA]));
    const [identity] = await db`SELECT hub_private_key FROM vpn_network WHERE id=${network}`;
    try {
        await db`UPDATE vpn_network SET hub_private_key='invalid-disposable-fixture' WHERE id=${network}`;
        const path = `/v1/vpn/desktop/peers/${failedRelease.peerId}`;
        let pending: string | undefined;
        for (let attempt = 0; attempt < 2; ++attempt) {
            check(await request('DELETE', path), 21005);
            const [row] =
                await db`SELECT release_id FROM vpn_peer WHERE id=${failedRelease.peerId}`;
            assert.ok(row.release_id, 'failed removal released the address');
            pending ??= row.release_id;
            assert.equal(row.release_id, pending, 'retry replaced the release identity');
        }
        await assert.rejects(
            db`INSERT INTO vpn_peer(id,network_id,peer_type,user_id,name,public_key,assigned_ipv4,status)
                VALUES (${randomUUID()},${network},'windows',${user},'Premature reuse',${publicKey()},${failedRelease.assignedIpv4}::inet,'active')`,
            sqlState('23505')
        );
    } finally {
        await db`UPDATE vpn_network SET hub_private_key=${identity.hub_private_key} WHERE id=${network}`;
    }
    await waitForVpn(
        async () =>
            !(await db`SELECT release_id FROM vpn_peer WHERE id=${failedRelease.peerId}`)[0]
                .release_id,
        'no automatic retry after Hub identity recovery'
    );
    const recoveredPeer = check(await enroll(publicKey(), [edgeA]));
    assert.equal(recoveredPeer.assignedIpv4, failedRelease.assignedIpv4);
    check(await request('DELETE', `/v1/vpn/desktop/peers/${recoveredPeer.peerId}`));
    console.log(
        'PASS removal failure reserves IP, preserves retry identity and recovers automatically'
    );

    const retryKey = publicKey();
    const retries = await Promise.all([enroll(retryKey, [edgeA]), enroll(retryKey, [edgeA])]);
    assert.equal(check(retries[0]).peerId, check(retries[1]).peerId);
    const allocated = await Promise.all([
        enroll(publicKey(), [edgeA]),
        enroll(publicKey(), [edgeB]),
    ]);
    assert.notEqual(check(allocated[0]).assignedIpv4, check(allocated[1]).assignedIpv4);
    const secondLogin = check(await request('POST', '/v1/auth/login', { username, password }, ''));
    const secondToken = secondLogin.token;
    assert.ok(secondToken);
    const keyA = publicKey(),
        keyB = publicKey();
    const [computerA, computerB] = await Promise.all([
        enroll(keyA, [edgeA], token),
        enroll(keyB, [edgeA], secondToken),
    ]).then((results) => results.map((result) => check(result)));
    assert.notEqual(computerA.peerId, computerB.peerId);
    assert.notEqual(computerA.assignedIpv4, computerB.assignedIpv4);
    const retriedA = check(await enroll(keyA, [edgeA], token));
    assert.equal(retriedA.peerId, computerA.peerId);
    assert.equal(retriedA.assignedIpv4, computerA.assignedIpv4);
    const streamA = await openStream(
        `/v1/vpn/desktop/peers/${computerA.peerId}/config/events`,
        token
    );
    assert.equal((await streamA.next()).data.assignedIpv4, computerA.assignedIpv4);
    streamA.close();
    check(await request('DELETE', `/v1/vpn/desktop/peers/${computerA.peerId}`, undefined, token));
    const replacementA = check(await enroll(publicKey(), [edgeA], token));
    assert.equal(
        replacementA.assignedIpv4,
        computerA.assignedIpv4,
        'revoked client address must be reused'
    );
    assert.notEqual(replacementA.peerId, computerA.peerId);
    check(await request('DELETE', `/v1/vpn/desktop/peers/${computerA.peerId}`, undefined, token));
    assert.equal(
        (await db`SELECT status FROM vpn_peer WHERE id=${replacementA.peerId}`)[0].status,
        'active',
        'late disconnect for an old peer must not revoke its replacement'
    );
    check(
        await request('DELETE', `/v1/vpn/desktop/peers/${replacementA.peerId}`, undefined, token)
    );
    check(await request('POST', '/v1/auth/logout', {}, token));
    check(await request('GET', '/v1/vpn/desktop/devices', undefined, token), 11006);
    const streamB = await openStream(
        `/v1/vpn/desktop/peers/${computerB.peerId}/config/events`,
        secondToken
    );
    assert.equal((await streamB.next()).data.assignedIpv4, computerB.assignedIpv4);
    streamB.close();
    token = secondToken;
    check(
        await request('DELETE', `/v1/vpn/desktop/peers/${computerB.peerId}`, undefined, secondToken)
    );
    const recycled = await Promise.all([
        enroll(publicKey(), [edgeA], secondToken),
        enroll(publicKey(), [edgeB], secondToken),
    ]).then((results) => results.map((result) => check(result)));
    assert.deepEqual(
        recycled.map((x) => x.assignedIpv4).sort(),
        [computerA.assignedIpv4, computerB.assignedIpv4].sort(),
        'concurrent connections must reuse the two released addresses without a collision'
    );
    await assert.rejects(
        db`UPDATE vpn_peer SET status='active' WHERE id=${computerA.peerId}`,
        'database must reject reactivating an old peer whose address is now occupied'
    );
    let cycling = recycled[0];
    for (let iteration = 0; iteration < 5; ++iteration) {
        check(
            await request(
                'DELETE',
                `/v1/vpn/desktop/peers/${cycling.peerId}`,
                undefined,
                secondToken
            )
        );
        const next = check(await enroll(publicKey(), [edgeA], secondToken));
        assert.equal(
            next.assignedIpv4,
            cycling.assignedIpv4,
            'repeated disconnect/reconnect must not grow the address'
        );
        cycling = next;
    }
    console.log(
        'PASS historical revoked address reuse, concurrent reuse, stale disconnect fencing and repeated reconnect'
    );
    console.log(
        'PASS same account simultaneous logins, distinct client IPs, stable retry IP and independent logout'
    );
    console.log('PASS selected routes, split-role permissions, concurrent enrollment and retry');
    for (const ids of [
        null,
        {},
        [1],
        ['bad'],
        [edgeA, edgeA],
        [edgeA, edgeA.toUpperCase()],
        Array(65).fill(edgeA),
    ])
        check(await enroll(key, ids), 21001);
    for (const invalidKey of ['A'.repeat(43) + '=', 'H'.repeat(43) + '=', '='.repeat(44)])
        check(await enroll(invalidKey, [edgeA]), 21001);
    check(await enroll(publicKey(), [randomUUID()]), 21001);
    check(await patch(peer, [edgeB], otherToken), 21004);
    await openStream(`/v1/vpn/desktop/peers/${peer}/config/events`, otherToken, 21004);
    check(await request('DELETE', `/v1/vpn/desktop/peers/${peer}`, undefined, otherToken), 21004);
    assert.deepEqual(check(await patch(peer, [])).allowedRoutes, []);
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM vpn_peer_edge_selection WHERE peer_id=${peer}`
        )[0].count,
        0
    );
    const updates = await Promise.all([patch(peer, [edgeA]), patch(peer, [edgeB])]);
    updates.forEach((x) => {
        check(x);
    });
    const selected =
        await db`SELECT edge_node_id FROM vpn_peer_edge_selection WHERE peer_id=${peer}`;
    assert.equal(selected.length, 1);
    assert.ok([edgeA, edgeB].includes(selected[0].edge_node_id));
    check(await patch(peer, [edgeA]));
    console.log('PASS validation, ownership, empty selection and concurrent replacement');
    const live = await openStream(`/v1/vpn/desktop/peers/${peer}/config/events`);
    await live.next();
    await requestedState(true);
    const beforePatch = reconnected.configurations.at(-1)?.version;
    assert(beforePatch !== undefined);
    check(
        await request(
            'PATCH',
            `/v1/vpn/routes/${routeA}`,
            { virtualCidr: '172.31.11.0/24' },
            adminToken
        )
    );
    await waitForConfig(() => reconnected.virtualCidrs.includes('172.31.11.0/24'));
    await requestedState(true);
    assert.equal(reconnected.configurations.at(-1)?.version, beforePatch + 1n);
    const changed = await live.next((x) => x.data?.allowedRoutes.includes('172.31.11.0/24'));
    assert.deepEqual(changed.data.edgeNodeIds, [edgeA]);
    assert.ok(!changed.data.allowedRoutes.includes('172.31.10.0/24'));
    await db`UPDATE vpn_route SET enabled=false,status='disabled' WHERE id=${routeA}`;
    // These transitions have no management API. Exercise the corresponding
    // external Live messages explicitly; a SQL fixture alone emits nothing.
    await viewChanged('vpn', network);
    await live.next(
        (x) =>
            x.data?.allowedRoutes.length === 2 && !x.data?.allowedRoutes.includes('172.31.11.0/24')
    );
    await db`UPDATE edge_node SET enrollment_status='pending' WHERE id=${edgeA}`;
    await viewChanged('edge', edgeA);
    await live.next((x) => x.data?.allowedRoutes.length === 0);
    assert.equal(
        check(await enroll(key, [edgeA])).peerId,
        peer,
        'lost HTTP response can recover identity after Edge approval changes'
    );
    check(await patch(peer, [edgeA]), 21001);
    await db`UPDATE edge_node SET enrollment_status='approved' WHERE id=${edgeA}`;
    // This direct database fixture restores a fully applied mapping. Restoring
    // only enabled leaves a concurrent Edge acknowledgement's disabled status.
    await db`UPDATE vpn_route SET enabled=true,status='active' WHERE id=${routeA}`;
    await viewChanged('vpn', network);
    await live.next((x) => x.data?.allowedRoutes.includes('172.31.11.0/24'));
    await permissions(roleVpn, ['iot:vpn:query']);
    const revoked = await live.next((x) => !!x.error);
    assert.equal(revoked.error?.code, 11007);
    assert.equal(
        (await db`SELECT vpn_desktop_user_authorized(${user}::uuid) AS allowed`)[0].allowed,
        false
    );
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM vpn_effective_edge_access WHERE peer_id=${peer}`
        )[0].count,
        0
    );
    check(await request('GET', '/v1/vpn/desktop/devices', undefined, token), 11007);
    console.log(
        'PASS one-stream route changes, Edge approval removal and enroll-permission revocation'
    );
    await permissions(roleVpn, ['iot:vpn:query', 'iot:vpn:enroll']);
    await permissions(roleEdge, []);
    check(await request('GET', '/v1/vpn/desktop/devices', undefined, token), 11007);
    await permissions(roleEdge, ['iot:edge:query']);
    const pauseStream = await openStream(`/v1/vpn/desktop/peers/${peer}/config/events`, token);
    await pauseStream.next();
    await db`UPDATE vpn_network SET status='disabled' WHERE id=${network}`;
    await viewChanged('vpn', network);
    const paused = await pauseStream.next((x) => x.data?.networkEnabled === false);
    assert.deepEqual(paused.data.allowedRoutes, []);
    assert.deepEqual(paused.data.edgeAddresses, []);
    assert.deepEqual(check(await request('GET', '/v1/vpn/desktop/devices')), []);
    check(await enroll(publicKey(), [edgeA]), 21004);
    await db`UPDATE vpn_network SET status='enabled' WHERE id=${network}`;
    await viewChanged('vpn', network);
    await pauseStream.next(
        (x) => x.data?.networkEnabled === true && x.data.allowedRoutes.length > 0
    );
    pauseStream.close();
    check(await request('DELETE', `/v1/vpn/desktop/peers/${peer}`, undefined));
    check(await request('DELETE', `/v1/vpn/desktop/peers/${peer}`, undefined));
    const revokedRegistration = await enroll(key, [edgeA]);
    check(revokedRegistration, 21009);
    assert.equal(
        revokedRegistration.error?.code,
        21009,
        'only confirmed revocation clears a pending registration'
    );
    await openStream(`/v1/vpn/desktop/peers/${peer}/config/events`, token, 21004);
    console.log('PASS disabled network and idempotent revocation');
    console.log('All desktop API integration groups passed');
    for (const path of [
        '/v1/vpn/networks',
        '/v1/vpn/desktop/devices',
        '/v1/vpn/desktop/peers/' + peer + '/config',
    ])
        assert.equal((await fetch(api + path)).status, 401, path);
} finally {
    await presence.del(`iot:edge:session:${edgeA}`);
    presence.close();
    for (const release of releases) release();

    if (seeded) {
        await db`UPDATE vpn_network SET status='enabled' WHERE id=${network}`;
        await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${user}`;
        await db`DELETE FROM vpn_peer WHERE user_id IN (${user},${other}) OR id IN (${edgeA},${edgeB})`;
        await db`DELETE FROM edge_node WHERE id IN (${edgeA},${edgeB})`;
        await db`DELETE FROM sys_user WHERE id IN (${user},${other})`;
        await db`DELETE FROM sys_role WHERE id IN (${roleVpn},${roleEdge})`;
    }
    await db.close();
}
