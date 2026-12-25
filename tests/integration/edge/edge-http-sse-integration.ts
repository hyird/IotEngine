import assert from 'node:assert/strict';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';
import { sharedChannel } from '../../fixtures/redis/redis_channel.fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];
const admin = ADMIN_USER_ID;
const platform = process.env.TEST_EDGE_PLATFORM_ID ?? '00000000-0000-7000-8000-000000000001';
const node = crypto.randomUUID(),
    pending = crypto.randomUUID();
const reconnectPeer = crypto.randomUUID();
const user = crypto.randomUUID(),
    role = crypto.randomUUID();
const tag = `edge_event_${crypto.randomUUID()}`;
const groups: string[] = [];
let device: WebSocket | undefined;
const token = (id) => signAccessToken(id);
async function request(
    method: string,
    path: string,
    data?: unknown,
    code = 0,
    actor = admin,
    status?: number
) {
    const response = await fetch(apiBase + path, {
        method,
        headers: {
            'Content-Type': 'application/json',
            ...(actor ? { Authorization: `Bearer ${token(actor)}` } : {}),
        },
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const reply = (await response.json()) as { code: number; message: string; data: any };
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    if (status !== undefined)
        assert.equal(response.status, status, `${method} ${path}: HTTP status`);
    return reply.data;
}
async function subscribe(path: string, eventName: string) {
    const stream = await openSnapshotSubscription(path, token(admin));
    streams.push(stream);
    async function next() {
        for (;;) {
            const event = await stream.next();
            if (event.event !== eventName) {
                assert.notEqual(event.event, 'error', event.data);
                continue;
            }
            return JSON.parse(event.data);
        }
    }
    return { next, close: () => stream.close() };
}
function imei() {
    const base = '99' + String(Math.floor(Math.random() * 1e12)).padStart(12, '0');
    let sum = 0;
    for (let i = 0; i < 14; i++) {
        let n = Number(base[i]) * (i % 2 ? 2 : 1);
        if (n > 9) n -= 9;
        sum += n;
    }
    return base + String((10 - (sum % 10)) % 10);
}
const identity = imei(),
    pendingIdentity = imei();
function integer(input: bigint | number) {
    let n = BigInt(input);
    const result: number[] = [];
    do {
        let byte = Number(n & 127n);
        n >>= 7n;
        if (n) byte |= 128;
        result.push(byte);
    } while (n);
    return Buffer.from(result);
}
function field(tag: number, value: bigint | number | string | Buffer) {
    if (typeof value === 'number' || typeof value === 'bigint')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const bytes = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(bytes.length), bytes]);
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
            position += n;
        } else throw Error('Invalid device frame');
    }
    return result;
}
try {
    await ensureAuthSession(db, admin);
    await request('GET', '/v1/edge-nodes/groups', undefined, 11004, '');
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,capability) VALUES(${node},${platform},${identity},${tag},'approved','{"logs":true}'::jsonb),(${pending},${platform},${pendingIdentity},${tag + '_pending'},'pending','{}'::jsonb)`;

    assert(Array.isArray(await request('GET', '/v1/edge-nodes/groups')));
    for (const suffix of ['a', 'b', 'c']) {
        const name = `${tag}_${suffix}`;
        await request('POST', '/v1/edge-nodes/groups', {
            name,
            parentId: groups.at(-1),
            status: 'enabled',
            sortOrder: groups.length,
        });
        const group = (await db`SELECT id,created_by FROM edge_node_group WHERE name=${name}`)[0];
        groups.push(group.id);
        assert.equal(group.created_by, admin);
        assert(
            (await request('GET', '/v1/edge-nodes/groups')).some(
                (row: { id: string }) => row.id === group.id
            )
        );
    }
    await request(
        'PUT',
        `/v1/edge-nodes/groups/${groups[0]}`,
        { name: `${tag}_a`, parentId: groups[2], status: 'enabled' },
        17006
    );
    await request('PUT', `/v1/edge-nodes/groups/${groups[1]}`, {
        name: `${tag}_b`,
        parentId: groups[0],
        status: 'enabled',
    });
    await request('DELETE', `/v1/edge-nodes/groups/${groups[0]}`, undefined, 17004);
    await request('POST', '/v1/edge-nodes/groups', { name: `${tag}_a` }, 17002);
    console.log(
        'PASS Edge group HTTP reads after writes, actor, duplicate, cycle and child constraints'
    );

    const detailSubscription = await subscribe(`/v1/edge-nodes/events?nodeId=${node}`, 'detail');
    assert.equal((await detailSubscription.next()).data.id, node);
    const renamed = detailSubscription.next();
    await request('PUT', `/v1/edge-nodes/${node}/name`, { name: `${tag}_renamed` });
    assert.equal((await renamed).data.name, `${tag}_renamed`);
    const nameStamp = () => db`SELECT updated_at::text AS stamp FROM edge_node WHERE id=${node}`;
    const renamedAt = await nameStamp();
    await request('PUT', `/v1/edge-nodes/${node}/name`, { name: `${tag}_renamed` });
    assert.deepEqual(await nameStamp(), renamedAt, 'repeated rename must not rewrite the row');
    await request('PUT', `/v1/edge-nodes/${node}/group`, { groupId: groups[2] });
    assert.equal((await detailSubscription.next()).data.groupId, groups[2]);
    await request('PUT', `/v1/edge-nodes/groups/${groups[0]}`, {
        name: `${tag}_unrelated`,
        status: 'enabled',
    });
    await request('PUT', `/v1/edge-nodes/groups/${groups[2]}`, {
        name: `${tag}_related`,
        parentId: groups[1],
        status: 'enabled',
    });
    assert.equal((await detailSubscription.next()).data.groupName, `${tag}_related`);
    const filtered = await request(
        'GET',
        `/v1/edge-nodes?page=1&pageSize=10&groupId=${groups[2]}&keyword=${tag}&status=approved`
    );
    assert.equal(filtered.total, 1);
    assert.equal(filtered.list[0].id, node);
    assert.equal(filtered.list[0].groupId, groups[2]);
    assert.equal(
        filtered.list[0].sortOrder,
        0,
        'new nodes expose the persisted default card order'
    );
    await request('DELETE', `/v1/edge-nodes/groups/${groups[2]}`, undefined, 17004);
    await request('PUT', `/v1/edge-nodes/${node}/group`, { groupId: '' });
    assert.equal((await detailSubscription.next()).data.groupId, '');
    await detailSubscription.close();
    assert(
        (await request('GET', `/v1/edge-nodes?groupId=ungrouped&keyword=${tag}`)).list.some(
            (row: { id: string }) => row.id === node
        )
    );
    await request('DELETE', `/v1/edge-nodes/${node}`, undefined, 17008);
    await request('DELETE', `/v1/edge-nodes/${pending}`, undefined);
    assert.equal((await db`SELECT id FROM edge_node WHERE id=${pending}`).length, 0);
    await request('DELETE', `/v1/edge-nodes/${pending}`, undefined, 17001);
    console.log('PASS Edge rename push, group filtering/assignment and enrollment guards');
    const inventoryNodes = Array.from({ length: 201 }, () => ({
        id: crypto.randomUUID(),
        imei: imei(),
    }));
    const [renamedNode, removedNode] = inventoryNodes;
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,capability)
        SELECT x.id,${platform}::uuid,x.imei,${tag + '_inventory'},
            CASE WHEN x.id=${removedNode.id} THEN 'pending' ELSE 'approved' END,'{}'::jsonb
        FROM jsonb_to_recordset(${JSON.stringify(inventoryNodes)}::text::jsonb) AS x(id uuid,imei text)`;
    await until(
        async () =>
            (
                await db`SELECT count(*)::int AS n FROM outbox_event WHERE published_at IS NULL AND dead_lettered_at IS NULL`
            )[0].n === 0,
        'seed outbox did not drain'
    );
    const inventory = await openSnapshotSubscription('/v1/edge-nodes/events', token(admin));
    streams.push(inventory);
    const inventoryEvent = await inventory.next();
    assert.equal(inventoryEvent.event, 'nodes');
    const inventoryReply = JSON.parse(inventoryEvent.data);
    assert.equal(inventoryReply.code, 0);
    const inventoryIds = new Set(inventoryReply.data.map((item: { id: string }) => item.id));
    for (const item of inventoryNodes)
        assert(
            inventoryIds.has(item.id),
            'inventory must include nodes beyond the first HTTP page'
        );
    const nextNodes = async () => {
        for (;;) {
            const event = await inventory.next();
            assert.notEqual(event.event, 'error', event.data);
            if (event.event === 'nodes') return JSON.parse(event.data);
        }
    };
    const commentsBefore = inventory.commentCount;
    await redis.send('PUBLISH', [sharedChannel(redisUrl, 'live:topic:edge'), inventoryNodes[0].id]);
    await inventory.expectQuiet(300);
    assert.equal(
        inventory.commentCount,
        commentsBefore,
        'unchanged notification must not send a heartbeat'
    );
    await request('PUT', `/v1/edge-nodes/${renamedNode.id}/name`, {
        name: `${tag}_inventory_renamed`,
    });
    const renamedDelta = await nextNodes();
    assert.equal(renamedDelta.data, undefined, 'entity change must not resend the inventory');
    assert.deepEqual(renamedDelta.delta.remove, []);
    assert.deepEqual(
        renamedDelta.delta.upsert.map((item: { id: string }) => item.id),
        [renamedNode.id]
    );
    assert.equal(renamedDelta.delta.upsert[0].name, `${tag}_inventory_renamed`);
    assert.deepEqual(
        Object.keys(renamedDelta.delta.upsert[0]).sort(),
        Object.keys(
            inventoryReply.data.find((item: { id: string }) => item.id === renamedNode.id)
        ).sort(),
        'delta rows keep the snapshot row shape'
    );
    await request('DELETE', `/v1/edge-nodes/${removedNode.id}`);
    assert.deepEqual(await nextNodes(), {
        code: 0,
        message: 'ok',
        delta: { upsert: [], remove: [removedNode.id] },
    });
    const addedNode = { id: crypto.randomUUID(), imei: imei() };
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status) VALUES(${addedNode.id},${platform},${addedNode.imei},${tag + '_inventory'},'approved')`;
    await request('PUT', `/v1/edge-nodes/${addedNode.id}/name`, {
        name: `${tag}_inventory_added`,
    });
    const added = await nextNodes();
    assert(
        added.data.some((item: { id: string }) => item.id === addedNode.id),
        'a new node resends the complete inventory'
    );
    assert(!added.data.some((item: { id: string }) => item.id === removedNode.id));
    await inventory.close();
    await db`DELETE FROM edge_node WHERE name LIKE ${tag + '_inventory%'}`;
    console.log(
        'PASS 201 additional nodes share one complete inventory; unchanged ids stay quiet, changes and removals are entity deltas'
    );

    for (const [method, path, data] of [
        ['GET', '/v1/edge-nodes?page=0', undefined],
        ['GET', '/v1/edge-nodes?pageSize=101', undefined],
        ['GET', '/v1/edge-nodes/invalid', undefined],
        ['PUT', `/v1/edge-nodes/${node}/name`, { name: 42 }],
        ['PUT', `/v1/edge-nodes/groups/${groups[0]}`, { name: `${tag}_a`, sortOrder: -1 }],
        ['POST', `/v1/edge-nodes/${node}/network`, { switchMode: true }],
        ['GET', `/v1/edge-nodes/events?nodeId=${node}&logs=true&limit=49`, undefined],
        ['PUT', `/v1/edge-nodes/${node}/logs/level`, { level: 'trace' }],
        [
            'PUT',
            `/v1/edge-nodes/${node}/modbus-gateway`,
            { enabled: true, port: 0, interfaceName: 'lan' },
        ],
    ] as const)
        await request(method, path, data, 10001);
    await request('POST', `/v1/edge-nodes/${node}/network`, { interfaces: [] }, 17003);
    await request('PUT', `/v1/edge-nodes/groups/${groups[0]}`, null, 10002);
    await request('GET', '/v1/edge-nodes?page=9223372036854775000&pageSize=100', undefined, 17003);
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${user},${user},'unused-test-password')`;
    await ensureAuthSession(db, user);
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:edge:query"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${crypto.randomUUID()},${user},${role})`;
    await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
        VALUES(${crypto.randomUUID()},'user',${user},'edge_node',${node},'["read"]'::jsonb,${admin})`;
    await request('GET', '/v1/edge-nodes', undefined, 0, user);
    await request('PUT', '/v1/edge-nodes/order', { nodeIds: [node] }, 11007, user, 403);
    await request('PUT', '/v1/edge-nodes/order', { nodeIds: [node] }, 11004, '', 401);
    const orderedNodes = Array.from({ length: 4 }, () => ({
        id: crypto.randomUUID(),
        imei: imei(),
    }));
    const foreignNode = { id: crypto.randomUUID(), imei: imei(), platform: crypto.randomUUID() };
    for (let index = 0; index < orderedNodes.length; index++) {
        await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,sort_order,group_id)
            VALUES(${orderedNodes[index].id},${platform},${orderedNodes[index].imei},${tag + '_sort'},'approved',${(index + 1) * 10},${groups[index % groups.length]})`;
    }
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,sort_order)
        VALUES(${foreignNode.id},${foreignNode.platform},${foreignNode.imei},${tag + '_foreign_sort'},'approved',25)`;
    const beforeSort =
        await db`SELECT id,sort_order,group_id,updated_at FROM edge_node ORDER BY sort_order,created_at DESC,id`;
    for (const body of [
        {},
        { nodeIds: [] },
        { nodeIds: null },
        { nodeIds: [null] },
        { nodeIds: Array(1001).fill(node) },
    ]) {
        await request('PUT', '/v1/edge-nodes/order', body, 10001);
    }
    for (const nodeIds of [
        [node, node],
        [node, node.toUpperCase()],
        [node, 'invalid'],
    ]) {
        await request('PUT', '/v1/edge-nodes/order', { nodeIds }, 17003);
    }
    await request(
        'PUT',
        '/v1/edge-nodes/order',
        { nodeIds: [orderedNodes[0].id, crypto.randomUUID()] },
        17001
    );
    assert.deepEqual(
        await db`SELECT id,sort_order,group_id,updated_at FROM edge_node ORDER BY sort_order,created_at DESC,id`,
        beforeSort,
        'invalid lists must not partially write'
    );
    const sorting = await subscribe('/v1/edge-nodes/events', 'nodes');
    const snapshot = (await sorting.next()).data as {
        id: string;
        sortOrder: number;
        groupId: string;
    }[];
    const sortingView = new Map(snapshot.map((row) => [row.id, row]));
    await request('PUT', `/v1/roles/${role}`, { permissions: ['iot:edge:query', 'iot:edge:edit'] });
    const selectedOrder = [orderedNodes[3].id, orderedNodes[0].id, foreignNode.id];
    await request('PUT', '/v1/edge-nodes/order', { nodeIds: selectedOrder }, 0, user);
    const afterSort =
        await db`SELECT id,sort_order,group_id,updated_at FROM edge_node ORDER BY sort_order,created_at DESC,id`;
    const expectedInventory = beforeSort.map((row: { id: string }) => row.id);
    let nextSelected = 0;
    for (let index = 0; index < expectedInventory.length; index++) {
        if (selectedOrder.includes(expectedInventory[index]))
            expectedInventory[index] = selectedOrder[nextSelected++];
    }
    assert.deepEqual(
        afterSort.map((row: { id: string }) => row.id),
        expectedInventory,
        'partial reorder must exchange only submitted nodes slots'
    );
    const oldGroups = new Map(
        beforeSort.map((row: { id: string; group_id: string | null }) => [row.id, row.group_id])
    );
    const oldUpdatedAt = new Map(
        beforeSort.map((row: { id: string; updated_at: Date }) => [row.id, row.updated_at])
    );
    for (const row of afterSort) {
        assert.equal(row.group_id, oldGroups.get(row.id), 'reorder must never change groups');
        assert.deepEqual(
            row.updated_at,
            oldUpdatedAt.get(row.id),
            'reorder must not change unrelated fields'
        );
    }
    const persistedRanks = new Map(
        afterSort.map((row: { id: string; sort_order: number }) => [row.id, row.sort_order])
    );
    for (const row of beforeSort) {
        if (!selectedOrder.includes(row.id)) {
            assert.equal(persistedRanks.get(row.id), row.sort_order);
        }
    }
    while (
        orderedNodes.some(
            (row) => sortingView.get(row.id)?.sortOrder !== persistedRanks.get(row.id)
        )
    ) {
        const event = await sorting.next();
        if (event.data) {
            sortingView.clear();
            for (const row of event.data) sortingView.set(row.id, row);
        } else {
            for (const row of event.delta.upsert) sortingView.set(row.id, row);
            for (const id of event.delta.remove) sortingView.delete(id);
        }
    }
    await sorting.close();
    const expectedSubset = expectedInventory.filter((id: string) =>
        orderedNodes.some((row) => row.id === id)
    );
    for (let refresh = 0; refresh < 2; refresh++) {
        const page = await request('GET', `/v1/edge-nodes?keyword=${tag}_sort`);
        assert.deepEqual(
            page.list.map((row: { id: string }) => row.id),
            expectedSubset
        );
        for (const row of page.list) assert.equal(row.sortOrder, persistedRanks.get(row.id));
    }
    const refreshedSorting = await subscribe('/v1/edge-nodes/events', 'nodes');
    const refreshedNodes = (await refreshedSorting.next()).data as { id: string }[];
    assert.deepEqual(
        refreshedNodes.map((row) => row.id),
        expectedInventory,
        'a fresh SSE subscription must retain the full global slot order'
    );
    assert.deepEqual(
        refreshedNodes
            .filter((row) => orderedNodes.some((node) => node.id === row.id))
            .map((row) => row.id),
        expectedSubset
    );
    await refreshedSorting.close();
    await request('PUT', '/v1/edge-nodes/order', { nodeIds: selectedOrder });
    await db`UPDATE edge_node SET sort_order=10 WHERE name=${`${tag}_sort`}`;
    const cardIds = async () =>
        (await db`SELECT id FROM edge_node ORDER BY sort_order,created_at DESC,id`).map(
            (row) => row.id
        );
    const tied = await cardIds();
    const first = tied.indexOf(orderedNodes[0].id);
    const last = tied.indexOf(orderedNodes[3].id);
    [tied[first], tied[last]] = [tied[last], tied[first]];
    await request('PUT', '/v1/edge-nodes/order', {
        nodeIds: [tied[Math.min(first, last)], tied[Math.max(first, last)]],
    });
    assert.deepEqual(await cardIds(), tied, 'tied ranks must preserve all unsubmitted slots');
    assert.equal(
        (await db`SELECT sort_order FROM edge_node WHERE id=${foreignNode.id}`)[0].sort_order,
        persistedRanks.get(foreignNode.id),
        'a gap after tied slots must stop renumbering'
    );
    for (const rank of [100, 2147483647]) {
        await db`UPDATE edge_node SET sort_order=${rank} WHERE name=${`${tag}_sort`}`;
        const tailOrder = await cardIds();
        const a = tailOrder.length - 4;
        const b = tailOrder.length - 1;
        [tailOrder[a], tailOrder[b]] = [tailOrder[b], tailOrder[a]];
        await request('PUT', '/v1/edge-nodes/order', { nodeIds: [tailOrder[a], tailOrder[b]] });
        assert.deepEqual(await cardIds(), tailOrder);
        if (rank === 100) {
            assert.equal(
                (await db`SELECT sort_order FROM edge_node WHERE id=${foreignNode.id}`)[0]
                    .sort_order,
                persistedRanks.get(foreignNode.id),
                'a tied tail must not compact earlier ranks'
            );
        }
    }
    await request('PUT', `/v1/roles/${role}`, { permissions: ['iot:edge:query'] });
    await db`DELETE FROM edge_node WHERE name IN (${tag + '_sort'},${tag + '_foreign_sort'})`;
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status) VALUES(${reconnectPeer},${platform},${imei()},${tag + '_reconnect_peer'},'approved')`;
    await request('PUT', '/v1/edge-nodes/order', { nodeIds: [node, reconnectPeer] });
    await request('PUT', '/v1/edge-nodes/order', { nodeIds: [reconnectPeer, node] });
    const persistedCardRank = (await request('GET', `/v1/edge-nodes/${node}`)).sortOrder;
    assert(persistedCardRank > 0, 'reconnect fixture must exercise a non-default persisted rank');
    console.log(
        'PASS persistent global Edge card subset ordering across platforms, refresh/SSE, edit authorization, validation and unchanged groups'
    );
    await request('PUT', `/v1/edge-nodes/${node}/name`, { name: 'forbidden' }, 11007, user);
    await request('PUT', `/v1/edge-nodes/${node}/logs/level`, { level: 'warn' }, 11007, user);
    await request('GET', `/v1/edge-nodes/${node}/modbus-gateway`, undefined, 11004, '');
    await request(
        'PUT',
        `/v1/edge-nodes/${node}/modbus-gateway`,
        { enabled: true, port: 502, interfaceName: 'lan' },
        11007,
        user
    );
    await request('GET', `/v1/edge-nodes/${node}/modbus-gateway`, undefined, 17004);
    console.log(
        'PASS Edge typed arguments, paging overflow and distinct query/edit/config permissions'
    );
    const scoped = await openSnapshotSubscription(
        `/v1/edge-nodes/events?nodeId=${node}&logs=true&vpn=true`,
        token(user)
    );
    streams.push(scoped);
    const scopedEvents = [];
    for (let i = 0; i < 4; i++) scopedEvents.push(await scoped.next());
    assert.deepEqual(
        new Set(scopedEvents.filter((event) => event.event !== 'vpn').map((event) => event.event)),
        new Set(['nodes', 'detail', 'logs'])
    );
    const deniedVpn = scopedEvents.find((event) => event.event === 'vpn');
    assert(deniedVpn);
    assert.equal(JSON.parse(deniedVpn.data).code, 11007);
    await scoped.close();
    console.log('PASS shared edge channels preserve authorized views when VPN is denied');

    let sequence = 1n,
        epoch = 0n,
        captures = 0,
        levelChanges = 0;
    let captureId: Buffer | undefined;
    const retiring = new Map<number, Buffer>();
    let holdReplies = false;
    let gatewayChanges = 0,
        gatewayOrderChanges = 0;
    let gatewayDigest = Buffer.alloc(32, 0x11);
    const gatewayAddresses = Array.from({ length: 9 }, (_, i) => i * 10);
    const gatewayWidths = [1, 4, 2, 1, 4, 4, 4, 4, 4];
    let gatewaySettings = Buffer.concat([field(1, 0), field(2, 502), field(3, 'br-lan')]);
    const gatewayRequests: Map<number, bigint | Buffer>[] = [];
    const networks: Map<number, bigint | Buffer>[] = [];
    const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
    const envelope = (tag: number, body: Buffer) =>
        Buffer.concat([
            field(1, 6),
            field(2, bytes(crypto.randomUUID())),
            field(3, bytes(node)),
            field(4, bytes(platform)),
            field(5, epoch),
            field(6, Date.now()),
            field(8, sequence++),
            field(tag, body),
        ]);
    const reportNetwork = (dhcpServer?: boolean, managed?: Buffer, serialDebug = false) => {
        device!.send(
            envelope(
                26,
                Buffer.concat([
                    ...['br-lan', 'eth0', 'eth1'].map((name) =>
                        field(1, Buffer.concat([field(1, name), field(4, 1)]))
                    ),
                    field(
                        5,
                        Buffer.concat([
                            field(1, 'lan'),
                            field(2, 2),
                            field(3, 'br-lan'),
                            field(4, 1),
                            field(5, 1),
                            field(7, '192.168.10.1'),
                            field(8, 24),
                            ...(dhcpServer === undefined ? [] : [field(10, Number(dhcpServer))]),
                        ])
                    ),
                    ...(serialDebug ? [field(8, 1)] : []),
                    ...(managed === undefined ? [] : [field(14, managed)]),
                ])
            )
        );
    };
    const managedReport = (uplink: number, ports: string[], active = false) =>
        Buffer.concat([
            field(1, uplink),
            ...ports.map((port) => field(2, port)),
            field(3, Number(active)),
        ]);
    const sendNetworkResult = (requestId: Buffer) =>
        device!.send(envelope(61, Buffer.concat([field(1, requestId), field(2, 1)])));
    const connect = async (networkConfigVersion: number, supportsGatewayConfig: boolean) => {
        device = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
        device.binaryType = 'arraybuffer';
        const { promise, resolve, reject } = Promise.withResolvers<void>();
        const timer = setTimeout(() => reject(Error('Device hello timeout')), 10000);
        device!.onopen = () =>
            device!.send(
                envelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'fixture'),
                        field(3, 'event-test'),
                        field(12, 1),
                        field(23, 1),
                        field(24, networkConfigVersion),
                        field(32, 1),
                        field(42, 1),
                        field(43, 1),
                        ...(supportsGatewayConfig ? [field(44, 1)] : []),
                    ])
                )
            );
        device!.onerror = () => reject(Error('Device WebSocket failed'));
        device!.onmessage = (event) => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            assert.deepEqual(
                message.get(4),
                bytes(platform),
                'Every outbound frame must retain the connected platform identity'
            );
            if (message.has(21)) {
                epoch = message.get(5) as bigint;
                clearTimeout(timer);
                resolve();
            }
            if (message.has(80)) device!.send(envelope(81, message.get(80) as Buffer));
            if (message.has(60)) {
                const request = decode(message.get(60) as Buffer);
                networks.push(request);
                // Managed requests below are completed explicitly, including after reconnect.
                if (request.has(2)) sendNetworkResult(request.get(1) as Buffer);
            }
            if (holdReplies) {
                for (const tag of [68, 74, 91]) {
                    if (message.has(tag)) {
                        retiring.set(tag, decode(message.get(tag) as Buffer).get(1) as Buffer);
                        return;
                    }
                }
            }
            if (message.has(68)) {
                captures++;
                const request = decode(message.get(68) as Buffer);
                captureId = request.get(1) as Buffer;
                const line = Buffer.concat([
                    field(1, 1789516800000),
                    field(2, 'warn'),
                    field(3, 'fixture'),
                    field(4, `capture-${captures}`),
                    field(5, 'node-push'),
                ]);
                device!.send(
                    envelope(
                        69,
                        Buffer.concat([
                            field(1, request.get(1) as Buffer),
                            field(2, 1),
                            field(4, line),
                        ])
                    )
                );
            }
            if (message.has(91)) {
                const request = decode(message.get(91) as Buffer);
                gatewayRequests.push(request);
                const proposed = request.get(2) as Buffer | undefined;
                let rejected = Boolean(proposed && decode(proposed).get(2) === 1102n);
                let orderApplied = false;
                if (request.has(6)) {
                    const order = decode(request.get(6) as Buffer);
                    rejected = !(order.get(1) as Buffer).equals(gatewayDigest);
                    if (!rejected) {
                        const raw = order.get(2) as Buffer;
                        const addresses = Array.from({ length: raw.length / 2 }, (_, i) =>
                            raw.readUInt16BE(i * 2)
                        );
                        const destinations = [...addresses].sort((a, b) => a - b),
                            previous = [...gatewayAddresses];
                        for (let i = 0; i < addresses.length; i++)
                            gatewayAddresses[previous.indexOf(addresses[i])] = destinations[i];
                        gatewayOrderChanges++;
                        orderApplied = true;
                        gatewayDigest = Buffer.alloc(32, 0x22);
                    }
                }
                if (proposed && !rejected) {
                    gatewaySettings = proposed;
                    gatewayChanges++;
                }
                const pointFields: Buffer[] = [];
                const offset = Number(request.get(3) ?? 0n),
                    limit = Number(request.get(5) ?? 0n);
                if (request.get(4) === 1n) {
                    for (let index = offset; index < Math.min(9, offset + limit); index++) {
                        let valueAddress = 0;
                        for (let other = 0; other < gatewayAddresses.length; other++) {
                            if (
                                index !== 3 &&
                                other !== 3 &&
                                gatewayAddresses[other] < gatewayAddresses[index]
                            )
                                valueAddress += gatewayWidths[other];
                        }
                        const point = Buffer.concat([
                            field(1, bytes(node)),
                            field(2, `point-${index}`),
                            field(3, `counter-${index}`),
                            field(5, 'fixture-device'),
                            field(6, 'Modbus'),
                            field(7, 'UINT64'),
                            field(8, 1),
                            field(9, 'active'),
                            field(10, gatewayAddresses[index]),
                            field(11, 10),
                            field(12, index === 0 ? 6 : index === 2 ? 10 : index === 3 ? 2 : 4),
                            field(13, 1),
                            field(14, 1789516800000),
                            field(
                                15,
                                index === 0
                                    ? '123'
                                    : index === 2
                                      ? '1.5'
                                      : index === 3
                                        ? 'true'
                                        : '18446744073709551615'
                            ),
                            field(16, 'ABCD'),
                            field(18, `holding:${index}`),
                            field(19, index === 3 ? 'DISCRETE_INPUT' : 'HOLDING_REGISTER'),
                            field(20, valueAddress),
                            field(21, gatewayWidths[index]),
                        ]);
                        pointFields.push(field(5, point));
                    }
                    pointFields.push(field(6, 9), field(7, offset));
                }
                device!.send(
                    envelope(
                        92,
                        Buffer.concat([
                            field(1, request.get(1) as Buffer),
                            field(2, rejected ? 0 : 1),
                            field(3, rejected ? 'bind failed' : 'ok'),
                            field(4, gatewaySettings),
                            field(8, orderApplied ? 1 : 0),
                            field(9, gatewayDigest),
                            field(10, 1),
                            ...pointFields,
                        ])
                    )
                );
            }
            if (message.has(74)) {
                levelChanges++;
                const request = decode(message.get(74) as Buffer);
                device!.send(
                    envelope(
                        75,
                        Buffer.concat([
                            field(1, request.get(1) as Buffer),
                            field(2, 1),
                            field(3, request.get(2) as Buffer),
                        ])
                    )
                );
            }
        };
        await promise;
    };
    const waitForSessionRelease = async () => {
        await until(
            async () => !(await redis.send('GET', [`iot:edge:session:${node}`])),
            'Device session not removed'
        );
        epoch = 0n;
        sequence = 1n;
    };
    const disconnect = async () => {
        const closed = Promise.withResolvers<void>();
        device!.onclose = () => closed.resolve();
        device!.close();
        await closed.promise;
        await waitForSessionRelease();
    };
    const detailPath = `/v1/edge-nodes/${node}`;
    const networkPath = `${detailPath}/network`;
    const lanNetwork = (detail: { networks: { name: string; dhcpServer?: boolean }[] }) =>
        detail.networks.find((network) => network.name === 'lan');
    const dhcpClient = { operation: 'upsert', name: 'lan', mode: 'dhcp', device: 'eth1' };
    const staticLan = { ...dhcpClient, mode: 'static', ip: '192.168.10.1', prefixLength: 24 };
    const queueNetwork = async (config: object, code = 0) => {
        await request('POST', networkPath, { interfaces: [config], rollbackTimeoutSec: 45 }, code);
    };
    await connect(3, false);
    reportNetwork();
    await until(
        async () => Boolean(await redis.send('GET', [`iot:edge:session:${node}`])),
        'Device session not registered'
    );
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->>'networkConfigVersion'='3' AND capability->>'modbusGatewayConfig'='false'`
            ).length > 0,
        'Legacy Hello capabilities not projected'
    );
    await request('POST', networkPath, { interfaces: [], uplinkPreference: 'wired_first' }, 17004);
    await until(
        async () => Boolean(lanNetwork(await request('GET', detailPath))),
        'Legacy network report not projected'
    );
    assert.equal(Object.hasOwn(lanNetwork(await request('GET', detailPath))!, 'dhcpServer'), false);
    await queueNetwork({ ...dhcpClient, device: 'lan' }, 17003);
    for (const dhcpServer of [true, false]) {
        await queueNetwork({ ...staticLan, dhcpServer }, 17004);
    }
    await queueNetwork(dhcpClient);
    await until(
        async () => networks.length === 1,
        'Legacy network command not sent to connected device'
    );
    assert.equal(networks[0].get(3), 45n);
    assert.equal(networks[0].has(4), false);
    assert.equal(networks[0].has(5), false);
    const networkInterface = decode(networks[0].get(2) as Buffer);
    assert.equal((networkInterface.get(10) as Buffer).toString(), 'lan');
    assert.equal((networkInterface.get(11) as Buffer).toString(), 'eth1');
    assert.equal(
        networkInterface.has(13),
        false,
        'v3 network requests must omit the DHCP server field'
    );
    assert.equal(
        (
            await db`SELECT created_by FROM edge_task WHERE node_id=${node} AND task_type='network'`
        )[0].created_by,
        admin
    );
    assert.equal(
        (await request('GET', `/v1/edge-nodes/${node}`)).sortOrder,
        persistedCardRank,
        'Hello must not reset the saved card order'
    );
    const gatewayPath = `/v1/edge-nodes/${node}/modbus-gateway`;
    assert.equal(
        (await request('GET', `/v1/edge-nodes/${node}`)).capability.modbusGatewayConfig,
        false
    );
    assert.deepEqual(await request('GET', gatewayPath), {
        enabled: false,
        port: 502,
        interfaceName: 'br-lan',
        unitId: 1,
    });
    const oldRequestCount = gatewayRequests.length;
    await request(
        'PUT',
        gatewayPath,
        { enabled: true, port: 502, interfaceName: 'lan', unitId: 17 },
        17004
    );
    assert.equal(
        gatewayRequests.length,
        oldRequestCount,
        'legacy firmware must not receive new configuration writes'
    );
    assert.equal(
        (await request('GET', gatewayPath + '/points')).total,
        9,
        'legacy mapping reads remain available'
    );
    await disconnect();
    await connect(4, true);
    reportNetwork(true);
    await until(
        async () => lanNetwork(await request('GET', detailPath))?.dhcpServer === true,
        'Reported DHCP server enable not exposed'
    );
    await request('POST', networkPath, { interfaces: [], switchMode: true }, 17004);
    const dhcpEvents = await subscribe(`/v1/edge-nodes/events?nodeId=${node}`, 'detail');
    assert.equal(lanNetwork((await dhcpEvents.next()).data)?.dhcpServer, true);
    reportNetwork(false);
    for (;;) {
        if (lanNetwork((await dhcpEvents.next()).data)?.dhcpServer === false) break;
    }
    assert.equal(lanNetwork(await request('GET', detailPath))?.dhcpServer, false);
    await dhcpEvents.close();
    reportNetwork();
    await until(async () => {
        const lan = lanNetwork(await request('GET', detailPath));
        return lan !== undefined && !Object.hasOwn(lan, 'dhcpServer');
    }, 'An omitted v4 DHCP server report must clear the previous reported value');

    for (const dhcpServer of [null, 'false']) {
        await queueNetwork({ ...staticLan, dhcpServer }, 10001);
    }
    await queueNetwork({ ...dhcpClient, dhcpServer: true }, 17003);
    await queueNetwork({ ...staticLan, ip: '192.168.10.0', dhcpServer: true }, 17003);
    await queueNetwork({ operation: 'delete', name: 'lan', dhcpServer: false }, 17003);
    for (const [config, expected] of [
        [{ ...staticLan, dhcpServer: true }, 1n],
        [{ ...dhcpClient, dhcpServer: false }, 0n],
        [staticLan, undefined],
    ] as const) {
        const index = networks.length;
        await queueNetwork(config);
        await until(
            async () => networks.length > index,
            'v4 network command not sent to connected device'
        );
        assert.equal(decode(networks[index].get(2) as Buffer).get(13), expected);
        assert.equal(networks[index].has(4), false);
        assert.equal(networks[index].has(5), false);
    }
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM edge_task WHERE node_id=${node} AND task_type='network'`
        )[0].count,
        4,
        'Rejected requests must not create tasks'
    );
    const networkClaims = await db`SELECT request - 'sessionEpoch' AS metadata,
        request->>'sessionEpoch' AS owner FROM edge_task
        WHERE node_id=${node} AND task_type='network' ORDER BY created_at,id`;
    for (const claim of networkClaims) assert.deepEqual(claim.metadata, { interfaceCount: 1 });
    assert(networkClaims[0].owner && networkClaims[0].owner !== String(epoch));
    for (const claim of networkClaims.slice(1)) assert.equal(claim.owner, String(epoch));
    assert.equal(
        (await request('GET', `/v1/edge-nodes/${node}`)).sortOrder,
        persistedCardRank,
        'reconnect and interface reports must retain the saved card order'
    );
    assert.equal(
        (await request('GET', `/v1/edge-nodes/${node}`)).capability.modbusGatewayConfig,
        true
    );
    await request('GET', gatewayPath, undefined, 17026);
    for (const unitId of [0, 248, 4294967295]) {
        gatewaySettings = Buffer.concat([
            field(1, 0),
            field(2, 502),
            field(3, 'lan'),
            field(4, unitId),
        ]);
        await request('GET', gatewayPath, undefined, 17026);
    }
    gatewaySettings = Buffer.concat([field(1, 0), field(2, 502), field(3, 'lan'), field(4, 1)]);
    await request('GET', gatewayPath + '/points?page=0', undefined, 10001);
    await request('GET', gatewayPath + '/points?pageSize=9', undefined, 10001);
    const mappingPage = await request('GET', gatewayPath + '/points?page=1&pageSize=8');
    assert.equal(mappingPage.total, 9);
    assert.equal(mappingPage.list.length, 8);
    assert.equal(mappingPage.list[0].valueWords, 1);
    assert.equal(mappingPage.list[0].valueAddress, 0);
    assert.deepEqual(
        mappingPage.list.map((point: { valueAddress: number }) => point.valueAddress),
        [0, 1, 5, 0, 7, 11, 15, 19]
    );
    assert.equal(mappingPage.list[2].valueWords, 2);
    assert.equal(mappingPage.list[3].registerType, 'DISCRETE_INPUT');
    assert.equal(mappingPage.list[1].address, 10);
    assert.equal(mappingPage.list[1].value, '18446744073709551615');
    const mappingTail = await request('GET', gatewayPath + '/points?page=2&pageSize=8');
    assert.equal(mappingTail.list.length, 1);
    assert.equal(mappingTail.list[0].address, 80);

    assert.deepEqual(await request('GET', gatewayPath), {
        enabled: false,
        port: 502,
        interfaceName: 'lan',
        unitId: 1,
    });
    assert.equal(gatewayChanges, 0, 'GET must never change node configuration');
    const rejectedRequestCount = gatewayRequests.length;
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status) VALUES(${pending},${platform},${pendingIdentity},${tag + '_pending'},'pending')`;
    await request(
        'PUT',
        `/v1/edge-nodes/${pending}/modbus-gateway`,
        { enabled: true, port: 502, interfaceName: 'lan', unitId: 17 },
        17002
    );
    await request(
        'PUT',
        `/v1/edge-nodes/${crypto.randomUUID()}/modbus-gateway`,
        { enabled: true, port: 502, interfaceName: 'lan', unitId: 17 },
        17001
    );
    for (const interfaceName of ['bad interface', 'br-lan']) {
        await request(
            'PUT',
            gatewayPath,
            { enabled: true, port: 502, interfaceName, unitId: 17 },
            10001
        );
    }
    // Kind-specific constraints must still reject malformed and mixed resources.
    await assert.rejects(
        db`INSERT INTO edge_node_resource(node_id,kind,resource_key)
            VALUES(${pending},'network','wan')`,
        /check constraint/i
    );
    await assert.rejects(
        db`INSERT INTO edge_node_resource(node_id,kind,resource_key,dhcp_server)
            VALUES(${pending},'interface','eth9',false)`,
        /check constraint/i
    );
    await assert.rejects(
        db`INSERT INTO edge_node_resource(node_id,kind,resource_key)
            VALUES(${pending},'interface',repeat('a',33))`,
        /check constraint/i
    );
    await assert.rejects(
        db`INSERT INTO edge_node_resource(node_id,kind,resource_key,ipv4)
            VALUES(${pending},'serial','/dev/ttyS1','10.0.0.1')`,
        /check constraint/i
    );
    await db`INSERT INTO edge_node_resource(node_id,kind,resource_key,address_mode,device)
        VALUES(${pending},'network','wan','dhcp','eth9')`;
    for (const interfaceName of ['eth0', 'wan', 'unknown']) {
        await request(
            'PUT',
            gatewayPath,
            { enabled: true, port: 502, interfaceName, unitId: 17 },
            17003
        );
    }
    for (const unitId of [null, 0, 248, -1, 1.5, '17', true, 4294967297]) {
        await request(
            'PUT',
            gatewayPath,
            { enabled: true, port: 502, interfaceName: 'lan', unitId },
            10001
        );
    }
    assert.equal(
        gatewayRequests.length,
        rejectedRequestCount,
        'invalid requests must not reach the device'
    );
    const oldApiBody = { enabled: true, port: 1502, interfaceName: 'lan' };
    assert.deepEqual(await request('PUT', gatewayPath, oldApiBody), { ...oldApiBody, unitId: 1 });
    assert.equal(
        decode(gatewayRequests.at(-1)!.get(2) as Buffer).get(4),
        1n,
        'missing HTTP Unit ID must be sent explicitly as 1'
    );
    assert.deepEqual(await request('PUT', gatewayPath, { ...oldApiBody, unitId: 247 }), {
        ...oldApiBody,
        unitId: 247,
    });
    assert.equal(decode(gatewayRequests.at(-1)!.get(2) as Buffer).get(4), 247n);
    const gateway = { ...oldApiBody, unitId: 17 };
    assert.deepEqual(await request('PUT', gatewayPath, gateway), gateway);
    const appliedRequest = decode(gatewayRequests.at(-1)!.get(2) as Buffer);
    assert.equal(appliedRequest.get(4), 17n);
    assert.equal(
        (appliedRequest.get(3) as Buffer).toString(),
        'lan',
        'wire interface must remain the logical interface name'
    );
    assert.deepEqual(await request('GET', gatewayPath, undefined, 0, user), gateway);
    assert.equal(gatewayChanges, 3);
    await request('PUT', gatewayPath, { ...gateway, port: 1102 }, 17026);
    assert.deepEqual(
        await request('GET', gatewayPath),
        gateway,
        'failed apply preserves the actual configuration'
    );
    const orderBody = { expectedDigest: '11'.repeat(32), addresses: [10, 0] };
    await request('POST', gatewayPath + '/order', orderBody, 11004, '');
    await request('POST', gatewayPath + '/order', orderBody, 11007, user);
    await request('POST', gatewayPath + '/order', { ...orderBody, addresses: [0, 0] }, 17020);
    await request('POST', gatewayPath + '/order', { ...orderBody, addresses: [0, 1] }, 17020);
    assert.equal(gatewayOrderChanges, 0);
    await request('POST', gatewayPath + '/order', orderBody);
    assert.equal(gatewayOrderChanges, 1);
    const reordered = await request('GET', gatewayPath + '/points?page=1&pageSize=8');
    assert.equal(reordered.list[0].address, 10);
    assert.equal(reordered.list[1].address, 0);
    assert.equal(reordered.list[0].valueAddress, 4);
    assert.equal(reordered.list[1].valueAddress, 0);
    assert.equal(reordered.orderSupported, true);
    assert.equal(reordered.mappingDigest, '22'.repeat(32));
    await request('POST', gatewayPath + '/order', orderBody, 17026);
    assert.equal(gatewayOrderChanges, 1, 'stale snapshot must not reorder twice');
    const disabled = { ...gateway, enabled: false };
    assert.deepEqual(await request('PUT', gatewayPath, disabled), disabled);
    assert.equal(gatewayChanges, 4);
    console.log(
        'PASS Modbus gateway HTTP/WS logical interfaces, Unit ID validation/default/wire reply, legacy capability reads, permissions and node rejection'
    );
    await request('PUT', `/v1/edge-nodes/${node}/enrollment`, {
        status: 'approved',
        name: `${tag}_approved`,
    });
    assert.equal(
        (await db`SELECT approved_by FROM edge_node WHERE id=${node}`)[0].approved_by,
        admin
    );
    await request('POST', `/v1/edge-nodes/${node}/sync`, undefined);
    console.log(
        'PASS Edge typed network command reaches its device; approval and snapshot RPC retain actor'
    );
    const logSubscription = await subscribe(
        `/v1/edge-nodes/events?nodeId=${node}&logs=true&level=warn&source=fixture`,
        'logs'
    );
    await logSubscription.next();
    const logChanged = logSubscription.next();
    await request('POST', `/v1/edge-nodes/${node}/logs/capture`, undefined);
    const lines = (await logChanged).data.lines;
    assert.equal(lines.length, 1);
    assert.equal(lines[0].message, 'capture-1');
    assert.equal(lines[0].time, '2026-09-16T00:00:00Z');
    assert.equal(captures, 1);
    // Neither an unsolicited capture nor a duplicate can overwrite the current snapshot.
    assert(device && captureId);
    for (const id of [bytes(crypto.randomUUID()), captureId]) {
        device.send(envelope(69, Buffer.concat([field(1, id), field(2, 1)])));
    }
    await request('PUT', `/v1/edge-nodes/${node}/logs/level`, { level: 'warn' });
    const retained = await subscribe(`/v1/edge-nodes/events?nodeId=${node}&logs=true`, 'logs');
    assert.deepEqual((await retained.next()).data.lines, lines);
    await retained.close();
    assert.equal(levelChanges, 1);
    assert.equal(
        (await db`SELECT status->'log'->>'level' AS level FROM edge_node WHERE id=${node}`)[0]
            .level,
        'warn'
    );
    await logSubscription.close();
    const errorLogs = await subscribe(
        `/v1/edge-nodes/events?nodeId=${node}&logs=true&level=error`,
        'logs'
    );
    assert.deepEqual((await errorLogs.next()).data.lines, []);
    await errorLogs.close();
    const idleLogs = await openSnapshotSubscription(
        `/v1/edge-nodes/events?nodeId=${node}&logs=true`,
        token(admin)
    );
    streams.push(idleLogs);
    assert.deepEqual(
        new Set([
            (await idleLogs.next()).event,
            (await idleLogs.next()).event,
            (await idleLogs.next()).event,
        ]),
        new Set(['nodes', 'detail', 'logs'])
    );
    await idleLogs.expectQuiet();
    assert(idleLogs.commentCount > 0, 'idle log subscription must use comment-only keepalive');
    await idleLogs.close();
    assert.equal(captures, 1, 'SSE heartbeat must not request device logs');
    console.log(
        'PASS Edge log initial snapshot, explicit capture, protobuf response push and log-level notification'
    );
    for (const path of ['/v1/edge-nodes', '/v1/edge-nodes/groups', `/v1/edge-nodes/${node}`]) {
        const response = await fetch(apiBase + path, {
            headers: { Authorization: `Bearer ${token(admin)}` },
        });
        assert.equal(response.status, 200, path);
    }
    console.log('PASS ordinary Edge HTTP snapshots available');

    holdReplies = true;
    const pendingControls = Promise.all([
        request('POST', `${detailPath}/logs/capture`, undefined, 17019, admin, 409),
        request('PUT', `${detailPath}/logs/level`, { level: 'debug' }, 17019, admin, 409),
        request('GET', gatewayPath, undefined, 17019, admin, 409),
    ]);
    await until(async () => retiring.size === 3, 'short controls did not reach the owner');
    await disconnect();
    await pendingControls;
    holdReplies = false;
    await connect(5, true);
    // Old request IDs in valid successor envelopes are not responses to successor requests.
    const capture = retiring.get(68),
        level = retiring.get(74),
        gatewayId = retiring.get(91);
    assert(device && capture && level && gatewayId);
    device.send(envelope(69, Buffer.concat([field(1, capture), field(2, 1)])));
    device.send(envelope(75, Buffer.concat([field(1, level), field(2, 1), field(3, 'debug')])));
    device.send(envelope(92, Buffer.concat([field(1, gatewayId), field(2, 1)])));
    await request('GET', gatewayPath);
    const afterHandoff = await subscribe(`/v1/edge-nodes/events?nodeId=${node}&logs=true`, 'logs');
    assert.deepEqual((await afterHandoff.next()).data.lines, lines);
    await afterHandoff.close();
    assert.equal(
        (await db`SELECT status#>>'{log,level}' AS level FROM edge_node WHERE id=${node}`)[0].level,
        'info'
    );
    const getManaged = async () => (await request('GET', detailPath)).capability.managedNetwork;
    await until(
        async () => (await request('GET', detailPath)).capability.networkConfigVersion === 5,
        'v5 Hello not projected'
    );
    const managedBody = {
        interfaces: [],
        rollbackTimeoutSec: 45,
        uplinkPreference: 'wired_first',
        switchMode: true,
    };
    const priorityOnly = { interfaces: [], uplinkPreference: 'wired_first' };
    const switchOnly = { interfaces: [], switchMode: true };
    await request('POST', networkPath, managedBody, 17004);
    const ports = ['eth0', 'eth1'];
    const previousManaged = {
        uplinkPreference: '4g_first',
        switchPorts: ports,
        switchModeActive: false,
    };
    reportNetwork(true, managedReport(1, ports));
    await until(
        async () => (await getManaged())?.uplinkPreference === '4g_first',
        'v5 managed capability not projected'
    );
    const managedEvents = await subscribe(`/v1/edge-nodes/events?nodeId=${node}`, 'detail');
    assert.deepEqual((await managedEvents.next()).data.capability.managedNetwork, previousManaged);
    await request('POST', networkPath, managedBody, 11004, '', 401);
    await request('POST', networkPath, managedBody, 11007, user, 403);
    for (const value of [false, null, 'true']) {
        await request('POST', networkPath, { ...priorityOnly, switchMode: value }, 10001);
    }
    for (const value of ['automatic', '', null, 2]) {
        await request('POST', networkPath, { interfaces: [], uplinkPreference: value }, 10001);
    }
    await request('POST', networkPath, { interfaces: [] }, 17003);
    await request('POST', networkPath, { ...switchOnly, interfaces: [dhcpClient] }, 17003);
    await request('POST', networkPath, { ...priorityOnly, interfaces: [dhcpClient] }, 17003);
    assert.equal(
        (
            await db`SELECT count(*)::int AS count FROM edge_task WHERE node_id=${node} AND task_type='network'`
        )[0].count,
        4
    );

    const submitManaged = async (body: object) => {
        const index = networks.length;
        await request('POST', networkPath, body);
        await until(
            async () => networks.length > index,
            'v5 managed request did not reach the device'
        );
        const sent = networks[index];
        assert.equal(sent.has(2), false);
        return sent;
    };
    const networkTask = async (requestId: Buffer) => {
        const taskId = requestId
            .toString('hex')
            .replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, '$1-$2-$3-$4-$5');
        return (
            await db`SELECT status, created_by, completed_at, request - 'sessionEpoch' AS request,
                request->>'sessionEpoch' AS owner FROM edge_task WHERE id=${taskId}`
        )[0];
    };
    const networkRequest = await submitManaged(managedBody);
    assert.equal(networkRequest.get(3), 45n);
    assert.equal(networkRequest.get(4), 2n);
    assert.equal(networkRequest.get(5), 1n);
    const requestId = networkRequest.get(1) as Buffer;
    const queued = await networkTask(requestId);
    assert.equal(queued.created_by, admin);
    assert.equal(queued.owner, String(epoch));
    assert.deepEqual(queued.request, {
        interfaceCount: 0,
        uplinkPreference: 'wired_first',
        switchMode: true,
    });
    assert.equal(queued.completed_at, null, 'queue acknowledgement must not finish the task');
    assert.deepEqual(
        await getManaged(),
        previousManaged,
        'queue acknowledgement must not update reported state'
    );

    const sentBeforeReconnect = networks.length;
    await disconnect();
    await connect(5, true);
    assert.notEqual(queued.owner, String(epoch));
    sendNetworkResult(requestId);
    await until(
        async () => (await networkTask(requestId)).status === 'succeeded',
        'Reconnected device did not complete the network task'
    );
    assert.equal((await networkTask(requestId)).owner, queued.owner);
    assert.equal(networks.length, sentBeforeReconnect, 'reconnecting replayed a network change');
    assert.deepEqual(
        await getManaged(),
        previousManaged,
        'Device must send a capability report to change reported state'
    );
    const appliedManaged = {
        uplinkPreference: 'wired_first',
        switchPorts: ports,
        switchModeActive: true,
    };
    reportNetwork(false, managedReport(2, ports, true));
    for (;;) {
        const detail = (await managedEvents.next()).data;
        if (!detail.capability.managedNetwork?.switchModeActive) continue;
        assert.deepEqual(detail.capability.managedNetwork, appliedManaged);
        assert.equal(lanNetwork(detail)?.dhcpServer, false);
        break;
    }
    assert.deepEqual(await getManaged(), appliedManaged);

    reportNetwork(false, managedReport(0, ports));
    await until(async () => {
        const value = await getManaged();
        return value?.switchModeActive === false && value.uplinkPreference === undefined;
    }, 'Unspecified uplink must clear advertised preference');
    await request('POST', networkPath, priorityOnly, 17004);
    const switchRequest = await submitManaged(switchOnly);
    assert.equal(switchRequest.has(4), false);
    assert.equal(switchRequest.get(5), 1n);
    const switchId = switchRequest.get(1) as Buffer;
    assert.deepEqual((await networkTask(switchId)).request, {
        interfaceCount: 0,
        switchMode: true,
    });
    sendNetworkResult(switchId);
    await until(
        async () => (await networkTask(switchId)).status === 'succeeded',
        'Switch-only task did not complete'
    );

    reportNetwork(false, managedReport(2, []));
    await until(
        async () => (await getManaged())?.switchPorts.length === 0,
        'Empty port list must remove switch eligibility'
    );
    await request('POST', networkPath, switchOnly, 17004);
    const priorityRequest = await submitManaged({ interfaces: [], uplinkPreference: '4g_first' });
    assert.equal(priorityRequest.get(4), 1n);
    assert.equal(priorityRequest.has(5), false);
    const priorityId = priorityRequest.get(1) as Buffer;
    assert.deepEqual((await networkTask(priorityId)).request, {
        interfaceCount: 0,
        uplinkPreference: '4g_first',
    });
    sendNetworkResult(priorityId);
    await until(
        async () => (await networkTask(priorityId)).status === 'succeeded',
        'Priority-only task did not complete'
    );
    for (const [kind, invalid] of [
        ['unknown preference', managedReport(8, ports)],
        ['empty port', managedReport(1, ['', 'eth1'])],
        ['duplicate port', managedReport(1, ['eth0', 'eth0'])],
        ['invalid port', managedReport(1, ['eth0/1'])],
        ['omission', undefined],
    ] as const) {
        reportNetwork(false, managedReport(1, ports));
        await until(
            async () => (await getManaged())?.switchPorts.length === ports.length,
            'Valid managed support did not replace previous report'
        );
        reportNetwork(false, invalid);
        await until(
            async () => (await getManaged()) === undefined,
            `Managed support must be cleared after ${kind}`
        );
        await request('POST', networkPath, managedBody, 17004);
    }
    reportNetwork(false, managedReport(1, ports));
    await until(
        async () => (await getManaged())?.uplinkPreference === '4g_first',
        'Valid report not projected before the bounds checks'
    );
    for (const [kind, oversized] of [
        [
            'too many ports',
            managedReport(
                1,
                Array.from({ length: 9 }, (_, i) => `eth${i}`)
            ),
        ],
        ['overlong port', managedReport(1, ['a'.repeat(33)])],
    ] as const) {
        let close: CloseEvent | undefined;
        device!.onclose = (event) => {
            close = event;
        };
        // Race a correlated HeartbeatAck against the gateway's rejection.
        device!.send(envelope(24, field(26, 1)));
        reportNetwork(false, oversized);
        await until(
            async () => close !== undefined,
            `Gateway must reject ${kind} before projection`
        );
        assert.equal(close!.code, 1002, kind);
        assert.equal(close!.reason, 'invalid envelope', kind);
        await waitForSessionRelease();
        assert.deepEqual(
            await getManaged(),
            previousManaged,
            'Rejected frames must not replace the last valid snapshot'
        );
        await connect(5, true);
    }
    await managedEvents.close();
    console.log(
        'PASS Edge v5 network authorization, wire fields, device reconfirmation, HTTP and SSE capability replacement'
    );

    const restricted = await openSnapshotSubscription('/v1/edge-nodes/events', token(user));
    streams.push(restricted);
    assert.equal((await restricted.next()).event, 'nodes');
    await request('PUT', `/v1/roles/${role}`, { permissions: [] });
    let revoked: Awaited<ReturnType<typeof restricted.next>>;
    do {
        revoked = await restricted.next();
    } while (revoked.event === 'heartbeat');
    assert.equal(revoked.event, 'nodes');
    assert.equal(JSON.parse(revoked.data).code, 11007);
    await restricted.close();
    console.log('PASS established SSE loses access immediately after permission revocation');
    reportNetwork(true, managedReport(1, ports));
    await until(
        async () =>
            lanNetwork(await request('GET', detailPath))?.dhcpServer === true &&
            (await getManaged())?.switchPorts.length === ports.length,
        'Network state not projected before downgrade'
    );
    await disconnect();
    await connect(3, false);
    await until(
        async () => (await request('GET', detailPath)).capability.networkConfigVersion === 3,
        'Downgraded capability not projected'
    );
    assert.equal(
        Object.hasOwn(lanNetwork(await request('GET', detailPath))!, 'dhcpServer'),
        false,
        'A v3 device must not expose stale DHCP server state'
    );
    assert.equal(
        await getManaged(),
        undefined,
        'A downgraded device must not expose stale managed capability'
    );
    assert.equal(
        (
            await db`SELECT capability ? 'managedNetwork' AS managed FROM edge_node WHERE id=${node}`
        )[0].managed,
        false
    );
    reportNetwork(true, managedReport(1, ports), true);
    await until(
        async () => (await request('GET', detailPath)).capability.serialDebug === true,
        'Older device report not processed'
    );
    assert.equal(await getManaged(), undefined, 'A legacy Hello cannot negotiate a managed report');
    assert.equal(
        (
            await db`SELECT capability ? 'managedNetwork' AS managed FROM edge_node WHERE id=${node}`
        )[0].managed,
        false
    );
    console.log(
        'PASS Edge DHCP server version gating, optional request wire values, HTTP and SSE report projection'
    );
} finally {
    device?.close();
    for (const stream of streams) await stream.close();
    await db`DELETE FROM sys_resource_grant WHERE subject_type='user' AND subject_id=${user}`;
    await db`DELETE FROM sys_user_role WHERE user_id=${user}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM sys_user WHERE id=${user}`;
    await db`DELETE FROM edge_node WHERE name LIKE ${tag + '_inventory%'}`;
    await db`DELETE FROM edge_node WHERE name IN (${tag + '_sort'},${tag + '_foreign_sort'})`;
    await db`DELETE FROM edge_node WHERE id IN (${node},${pending},${reconnectPeer})`;
    for (const id of groups.reverse()) await db`DELETE FROM edge_node_group WHERE id=${id}`;
    await redis.send('DEL', [`iot:edge:logs:snapshot:${node}`]);
    await db.close();
    redis.close();
}
