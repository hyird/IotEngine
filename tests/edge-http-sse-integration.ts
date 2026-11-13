import { sharedChannel } from './redis_channel.fixture';
import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { apiBase, databaseUrl, redisUrl } from './architecture-fixture';
import { openSnapshotSubscription } from './sse-fixture';

const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];
const admin = '00000000-0000-7000-8000-000000000002';
const platform = process.env.TEST_EDGE_PLATFORM_ID ?? '00000000-0000-7000-8000-000000000001';
const node = crypto.randomUUID(), pending = crypto.randomUUID();
const reconnectPeer = crypto.randomUUID();
const user = crypto.randomUUID(), role = crypto.randomUUID();
const tag = `edge_event_${crypto.randomUUID()}`;
const groups: string[] = [];
let device: WebSocket | undefined;
function token(id: string) {
    const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString('base64url');
    const now = Math.floor(Date.now() / 1000);
    const unsigned = `${encode({ alg: 'HS256', typ: 'JWT' })}.${encode({ iss: 'iot-engine', aud: 'iot-engine-web', sub: id, user_id: id, username: id, token_type: 'access', iat: now, exp: now + 3600 })}`;
    return `${unsigned}.${createHmac('sha256', 'architecture-test-only-access-secret-000000000').update(unsigned).digest('base64url')}`;
}
async function request(method: string, path: string, data?: unknown, code = 0, actor = admin, status?: number) {
    const response = await fetch(apiBase + path, {method, headers: {'Content-Type':'application/json', ...(actor ? {Authorization:`Bearer ${token(actor)}`} : {})}, body:data === undefined ? undefined : JSON.stringify(data), signal:AbortSignal.timeout(15000)});
    const reply = await response.json() as {code:number;message:string;data:any};
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code===0);
    if (status !== undefined) assert.equal(response.status,status, `${method} ${path}: HTTP status`);
    return reply.data;
}
async function subscribe(path: string, eventName: string) {
    const stream = await openSnapshotSubscription(path, token(admin)); streams.push(stream);
    async function next() { for (;;) { const event=await stream.next(); if(event.event!==eventName) { assert.notEqual(event.event,'error',event.data); continue; } return JSON.parse(event.data); } }
    return {next, close:()=>stream.close()};
}
function imei() {
    const base = '99' + String(Math.floor(Math.random() * 1e12)).padStart(12, '0');
    let sum = 0;
    for (let i = 0; i < 14; i++) { let n = Number(base[i]) * (i % 2 ? 2 : 1); if (n > 9) n -= 9; sum += n; }
    return base + String((10 - sum % 10) % 10);
}
const identity = imei(), pendingIdentity = imei();
function integer(input: bigint | number) {
    let n = BigInt(input); const result: number[] = [];
    do { let byte = Number(n & 127n); n >>= 7n; if (n) byte |= 128; result.push(byte); } while (n);
    return Buffer.from(result);
}
function field(tag: number, value: bigint | number | string | Buffer) {
    if (typeof value === 'number' || typeof value === 'bigint') return Buffer.concat([integer(tag * 8), integer(value)]);
    const bytes = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(bytes.length), bytes]);
}
function decode(data: Buffer) {
    const result = new Map<number, bigint | Buffer>(); let position = 0;
    const read = () => { let n = 0n, shift = 0n; for (;;) { const b = data[position++]; assert(b !== undefined); n |= BigInt(b & 127) << shift; if (!(b & 128)) return n; shift += 7n; } };
    while (position < data.length) {
        const key = Number(read()), wire = key & 7;
        if (!wire) result.set(key >> 3, read());
        else if (wire === 2) { const n = Number(read()); result.set(key >> 3, data.subarray(position, position + n)); position += n; }
        else if (wire === 1 || wire === 5) { const n = wire === 1 ? 8 : 4; position += n; }
        else throw Error('Invalid device frame');
    }
    return result;
}
async function until(check: () => Promise<boolean>, reason: string) {
    const deadline = Date.now() + 15000;
    while (Date.now() < deadline) { if (await check()) return; await Bun.sleep(25); }
    throw Error(reason);
}
try {
    await request('GET','/v1/edge/groups',undefined,11004,'');
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,capability) VALUES(${node},${platform},${identity},${tag},'approved','{"logs":true}'::jsonb),(${pending},${platform},${pendingIdentity},${tag + '_pending'},'pending','{}'::jsonb)`;
    await redis.send('SET', [`iot:edge:auth:${identity}`, `${node}|approved`]);

    assert(Array.isArray(await request('GET', '/v1/edge/groups')));
    for (const suffix of ['a', 'b', 'c']) {
        const name = `${tag}_${suffix}`;
        await request('POST', '/v1/edge/groups', { name, parentId: groups.at(-1), status: 'enabled', sortOrder: groups.length });
        const group = (await db`SELECT id,created_by FROM edge_node_group WHERE name=${name}`)[0];
        groups.push(group.id);
        assert.equal(group.created_by, admin);
        assert((await request('GET', '/v1/edge/groups')).some((row: { id: string }) => row.id === group.id));
    }
    await request('PUT', `/v1/edge/groups/${groups[0]}`, { name: `${tag}_a`, parentId: groups[2], status: 'enabled' }, 17003);
    await request('PUT', `/v1/edge/groups/${groups[1]}`, { name: `${tag}_b`, parentId: groups[0], status: 'enabled' });
    await request('DELETE', `/v1/edge/groups/${groups[0]}`, undefined, 17004);
    await request('POST', '/v1/edge/groups', { name: `${tag}_a` }, 17002);
    console.log('PASS Edge group HTTP reads after writes, actor, duplicate, cycle and child constraints');

    const detailSubscription = await subscribe(`/v1/edge/events?nodeId=${node}`, 'detail');
    assert.equal((await detailSubscription.next()).data.id,node);
    const renamed = detailSubscription.next();
    await request('PUT', `/v1/edge/${node}/name`, { name: `${tag}_renamed` });
    assert.equal((await renamed).data.name, `${tag}_renamed`);
    await detailSubscription.close();
    await request('PUT', `/v1/edge/${node}/group`, { groupId: groups[2] });
    const filtered = await request('GET',`/v1/edge?page=1&pageSize=10&groupId=${groups[2]}&keyword=${tag}&status=approved`);
    assert.equal(filtered.total, 1);
    assert.equal(filtered.list[0].id, node);
    assert.equal(filtered.list[0].groupId, groups[2]);
    assert.equal(filtered.list[0].sortOrder,0, 'new nodes expose the persisted default card order');
    await request('DELETE', `/v1/edge/groups/${groups[2]}`, undefined, 17004);
    await request('PUT', `/v1/edge/${node}/group`, { groupId: '' });
    assert((await request('GET',`/v1/edge?groupId=ungrouped&keyword=${tag}`)).list.some((row: { id: string }) => row.id === node));
    await request('DELETE', `/v1/edge/${node}`, undefined, 17021);
    await request('DELETE', `/v1/edge/${pending}`, undefined);
    assert.equal((await db`SELECT id FROM edge_node WHERE id=${pending}`).length, 0);
    console.log('PASS Edge rename push, group filtering/assignment and enrollment guards');
    const inventoryNodes = Array.from({ length: 201 }, () => ({ id: crypto.randomUUID(), imei: imei() }));
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,capability)
        SELECT x.id,${platform}::uuid,x.imei,${tag + '_inventory'},'approved','{}'::jsonb
        FROM jsonb_to_recordset(${JSON.stringify(inventoryNodes)}::text::jsonb) AS x(id uuid,imei text)`;
    const inventory = await openSnapshotSubscription('/v1/edge/events',token(admin)); streams.push(inventory);
    const inventoryEvent = await inventory.next(); assert.equal(inventoryEvent.event, 'nodes');
    const inventoryReply = JSON.parse(inventoryEvent.data); assert.equal(inventoryReply.code, 0);
    const inventoryIds = new Set(inventoryReply.data.map((item: {id:string}) => item.id));
    for (const item of inventoryNodes) assert(inventoryIds.has(item.id), 'inventory must include nodes beyond the first HTTP page');
    const nextNodes = async () => { for (;;) { const event = await inventory.next(); assert.notEqual(event.event, 'error', event.data); if (event.event === 'nodes') return JSON.parse(event.data); } };
    const commentsBefore = inventory.commentCount;
    await redis.send('PUBLISH', [sharedChannel(redisUrl, 'live:topic:edge'), inventoryNodes[0].id]);
    await inventory.expectQuiet(300);
    assert.equal(inventory.commentCount, commentsBefore, 'unchanged notification must not send a heartbeat');
    const [renamedNode, removedNode] = inventoryNodes;
    await request('PUT', `/v1/edge/${renamedNode.id}/name`, { name: `${tag}_inventory_renamed` });
    const renamedDelta = await nextNodes();
    assert.equal(renamedDelta.data, undefined, 'entity change must not resend the inventory');
    assert.deepEqual(renamedDelta.delta.remove, []);
    assert.deepEqual(renamedDelta.delta.upsert.map((item: {id:string}) => item.id), [renamedNode.id]);
    assert.equal(renamedDelta.delta.upsert[0].name, `${tag}_inventory_renamed`);
    assert.deepEqual(Object.keys(renamedDelta.delta.upsert[0]).sort(), Object.keys(inventoryReply.data.find((item: {id:string}) => item.id === renamedNode.id)).sort(), 'delta rows keep the snapshot row shape');
    await db`DELETE FROM edge_node WHERE id=${removedNode.id}`;
    assert.deepEqual(await nextNodes(), { code: 0, message: 'ok', delta: { upsert: [], remove: [removedNode.id] } });
    const addedNode = { id: crypto.randomUUID(), imei: imei() };
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,capability) VALUES(${addedNode.id},${platform},${addedNode.imei},${tag + '_inventory'},'approved','{}'::jsonb)`;
    const added = await nextNodes();
    assert(added.data.some((item: {id:string}) => item.id === addedNode.id), 'a new node resends the complete inventory');
    assert(!added.data.some((item: {id:string}) => item.id === removedNode.id));
    await inventory.close();
    await db`DELETE FROM edge_node WHERE name LIKE ${tag + '_inventory%'}`;
    console.log('PASS 201 additional nodes share one complete inventory; unchanged ids stay quiet, changes and removals are entity deltas');


    for (const [method,path,data] of [
        ['GET','/v1/edge?page=0',undefined], ['GET','/v1/edge?pageSize=101',undefined],
        ['GET','/v1/edge/invalid',undefined], ['PUT',`/v1/edge/${node}/name`,{name:42}],
        ['PUT',`/v1/edge/groups/${groups[0]}`,{name:`${tag}_a`,sortOrder:-1}],
        ['POST',`/v1/edge/${node}/network`,{interfaces:[]}], ['GET',`/v1/edge/events?nodeId=${node}&logs=true&limit=49`,undefined],
        ['PUT',`/v1/edge/${node}/logs/level`,{level:'trace'}],
        ['PUT',`/v1/edge/${node}/modbus-gateway`,{enabled:true,port:0,interfaceName:'lan'}],
    ] as const) await request(method,path,data,10001);
    await request('PUT',`/v1/edge/groups/${groups[0]}`,null,10002);
    await request('GET','/v1/edge?page=9223372036854775000&pageSize=100',undefined,17003);
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${user},${user},'unused-test-password')`;
    await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${role},${role},${role},'["iot:edge:query"]'::jsonb)`;
    await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(${crypto.randomUUID()},${user},${role})`;
    await request('GET','/v1/edge',undefined,0,user);
    await request('PUT', '/v1/edge/order', {nodeIds:[node]}, 11007, user, 403);
    await request('PUT', '/v1/edge/order', {nodeIds:[node]}, 11004, '', 401);
    const orderedNodes = Array.from({length:4}, () => ({id:crypto.randomUUID(),imei:imei()}));
    const foreignNode = {id:crypto.randomUUID(),imei:imei(),platform:crypto.randomUUID()};
    for (let index=0;index<orderedNodes.length;index++) {
        await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,sort_order,group_id)
            VALUES(${orderedNodes[index].id},${platform},${orderedNodes[index].imei},${tag + '_sort'},'approved',${(index+1)*10},${groups[index%groups.length]})`;
    }
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status,sort_order)
        VALUES(${foreignNode.id},${foreignNode.platform},${foreignNode.imei},${tag + '_foreign_sort'},'approved',25)`;
    const beforeSort = await db`SELECT id,sort_order,group_id,updated_at FROM edge_node ORDER BY sort_order,created_at DESC,id`;
    for (const body of [{}, {nodeIds:[]}, {nodeIds:null}, {nodeIds:[null]}, {nodeIds:Array(1001).fill(node)}]) {
        await request('PUT', '/v1/edge/order', body, 10001);
    }
    for (const nodeIds of [[node,node], [node,node.toUpperCase()], [node,'invalid']]) {
        await request('PUT', '/v1/edge/order', {nodeIds}, 17003);
    }
    await request('PUT', '/v1/edge/order', {nodeIds:[orderedNodes[0].id,crypto.randomUUID()]}, 17001);
    assert.deepEqual(await db`SELECT id,sort_order,group_id,updated_at FROM edge_node ORDER BY sort_order,created_at DESC,id`, beforeSort, 'invalid lists must not partially write');
    const sorting = await subscribe('/v1/edge/events', 'nodes');
    const snapshot = (await sorting.next()).data as {id:string;sortOrder:number;groupId:string}[];
    const sortingView = new Map(snapshot.map(row => [row.id,row]));
    await db`UPDATE sys_role SET permissions='["iot:edge:query","iot:edge:edit"]'::jsonb WHERE id=${role}`;
    const selectedOrder = [orderedNodes[3].id,orderedNodes[0].id,foreignNode.id];
    await request('PUT', '/v1/edge/order', {nodeIds:selectedOrder}, 0, user);
    const afterSort = await db`SELECT id,sort_order,group_id,updated_at FROM edge_node ORDER BY sort_order,created_at DESC,id`;
    const expectedInventory = beforeSort.map((row: {id:string}) => row.id);
    let nextSelected = 0;
    for (let index=0;index<expectedInventory.length;index++) {
        if (selectedOrder.includes(expectedInventory[index])) expectedInventory[index] = selectedOrder[nextSelected++];
    }
    assert.deepEqual(afterSort.map((row: {id:string}) => row.id), expectedInventory, 'partial reorder must exchange only submitted nodes slots');
    const oldGroups = new Map(beforeSort.map((row: {id:string;group_id:string|null}) => [row.id,row.group_id]));
    const oldUpdatedAt = new Map(beforeSort.map((row: {id:string;updated_at:Date}) => [row.id,row.updated_at]));
    for (const row of afterSort) {
        assert.equal(row.group_id,oldGroups.get(row.id), 'reorder must never change groups');
        assert.deepEqual(row.updated_at,oldUpdatedAt.get(row.id), 'reorder must not change unrelated fields');
    }
    const persistedRanks = new Map(afterSort.map((row: {id:string;sort_order:number}) => [row.id,row.sort_order]));
    while (orderedNodes.some(row => sortingView.get(row.id)?.sortOrder !== persistedRanks.get(row.id))) {
        const event = await sorting.next();
        if (event.data) {
            sortingView.clear();
            for (const row of event.data) sortingView.set(row.id,row);
        } else {
            for (const row of event.delta.upsert) sortingView.set(row.id,row);
            for (const id of event.delta.remove) sortingView.delete(id);
        }
    }
    await sorting.close();
    const expectedSubset = expectedInventory.filter((id:string) => orderedNodes.some(row => row.id===id));
    for (let refresh=0;refresh<2;refresh++) {
        const page = await request('GET', `/v1/edge?keyword=${tag}_sort`);
        assert.deepEqual(page.list.map((row: {id:string}) => row.id),expectedSubset);
        for (const row of page.list) assert.equal(row.sortOrder,persistedRanks.get(row.id));
    }
    const refreshedSorting = await subscribe('/v1/edge/events', 'nodes');
    const refreshedNodes = (await refreshedSorting.next()).data as {id:string}[];
    assert.deepEqual(refreshedNodes.map(row => row.id),expectedInventory, 'a fresh SSE subscription must retain the full global slot order');
    assert.deepEqual(refreshedNodes.filter(row => orderedNodes.some(node => node.id===row.id)).map(row => row.id),expectedSubset);
    await refreshedSorting.close();
    await request('PUT', '/v1/edge/order', {nodeIds:selectedOrder});
    await db`UPDATE sys_role SET permissions='["iot:edge:query"]'::jsonb WHERE id=${role}`;
    await db`DELETE FROM edge_node WHERE name IN (${tag + '_sort'},${tag + '_foreign_sort'})`;
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status) VALUES(${reconnectPeer},${platform},${imei()},${tag + '_reconnect_peer'},'approved')`;
    await request('PUT', '/v1/edge/order', {nodeIds:[node,reconnectPeer]});
    await request('PUT', '/v1/edge/order', {nodeIds:[reconnectPeer,node]});
    const persistedCardRank = (await request('GET', `/v1/edge/${node}`)).sortOrder;
    assert(persistedCardRank > 0, 'reconnect fixture must exercise a non-default persisted rank');
    console.log('PASS persistent global Edge card subset ordering across platforms, refresh/SSE, edit authorization, validation and unchanged groups');
    await request('PUT', `/v1/edge/${node}/name`, { name: 'forbidden' }, 11007, user);
    await request('PUT', `/v1/edge/${node}/logs/level`, { level: 'warn' }, 11007, user);
    await request('GET', `/v1/edge/${node}/modbus-gateway`, undefined, 11004, '');
    await request('PUT', `/v1/edge/${node}/modbus-gateway`, {enabled:true,port:502,interfaceName:'lan'}, 11007, user);
    await request('GET', `/v1/edge/${node}/modbus-gateway`, undefined, 17004);
    console.log('PASS Edge typed arguments, paging overflow and distinct query/edit/config permissions');
    const scoped = await openSnapshotSubscription(`/v1/edge/events?nodeId=${node}&logs=true&vpn=true`,token(user)); streams.push(scoped);
    const scopedEvents = [];
    for (let i = 0; i < 4; i++) scopedEvents.push(await scoped.next());
    assert.deepEqual(new Set(scopedEvents.filter(event => event.event !== 'vpn').map(event => event.event)), new Set(['nodes', 'detail', 'logs']));
    const deniedVpn = scopedEvents.find(event => event.event === 'vpn');
    assert(deniedVpn); assert.equal(JSON.parse(deniedVpn.data).code, 11007);
    await scoped.close();
    console.log('PASS shared edge channels preserve authorized views when VPN is denied');


    let sequence = 1n, epoch = 0n, captures = 0, levelChanges = 0;
    let gatewayChanges = 0, gatewayOrderChanges = 0;
    let gatewayDigest = Buffer.alloc(32, 0x11);
    let gatewayAddresses = Array.from({length:9}, (_,i)=>i*10);
    const gatewayWidths = [1, 4, 2, 1, 4, 4, 4, 4, 4];
    let gatewaySettings = Buffer.concat([field(1, 0), field(2, 502), field(3, 'br-lan')]);
    const gatewayRequests: Map<number, bigint | Buffer>[] = [];
    const networks: Map<number, bigint | Buffer>[] = [];
    const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
    const envelope = (tag: number, body: Buffer) => Buffer.concat([field(1, 6), field(2, bytes(crypto.randomUUID())), field(3, bytes(node)), field(4, bytes(platform)), field(5, epoch), field(6, Date.now()), field(8, sequence++), field(tag, body)]);
    const connect = async (supportsGatewayConfig: boolean) => {
        device = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
        device.binaryType = 'arraybuffer';
        const {promise, resolve, reject} = Promise.withResolvers<void>();
        const timer = setTimeout(() => reject(Error('Device hello timeout')), 10000);
        device!.onopen = () => device!.send(envelope(20, Buffer.concat([field(1, identity), field(2, 'fixture'), field(3, 'event-test'), field(12, 1), field(23, 1), field(24, 3), field(32, 1), field(42, 1), field(43, 1), ...(supportsGatewayConfig ? [field(44, 1)] : [])])));
        device!.onerror = () => reject(Error('Device WebSocket failed'));
        device!.onmessage = event => {
            const message = decode(Buffer.from(event.data as ArrayBuffer));
            assert.deepEqual(message.get(4), bytes(platform), 'Every outbound frame must retain the connected platform identity');
            if (message.has(21)) {
                epoch = message.get(5) as bigint;
                if (supportsGatewayConfig) {
                    device!.send(envelope(26, Buffer.concat([
                        ...['br-lan', 'eth0'].map(name => field(1, Buffer.concat([field(1, name), field(4, 1)]))),
                        field(5, Buffer.concat([field(1, 'lan'), field(2, 1), field(3, 'br-lan'), field(4, 1), field(5, 1)])),
                    ])));
                }
                clearTimeout(timer); resolve();
            }
            if (message.has(80)) device!.send(envelope(81, message.get(80) as Buffer));
            if (message.has(60)) {
                const request = decode(message.get(60) as Buffer);
                networks.push(request);
                device!.send(envelope(61, Buffer.concat([field(1, request.get(1) as Buffer), field(2, 1)])));
            }
            if (message.has(68)) {
                captures++;
                const request = decode(message.get(68) as Buffer);
                const line = Buffer.concat([field(1, 1789516800000), field(2, 'warn'), field(3, 'fixture'), field(4, `capture-${captures}`), field(5, 'node-push')]);
                device!.send(envelope(69, Buffer.concat([field(1, request.get(1) as Buffer), field(2, 1), field(4, line)])));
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
                        const addresses = Array.from({length:raw.length/2},(_,i)=>raw.readUInt16BE(i*2));
                        const destinations = [...addresses].sort((a,b)=>a-b), previous = [...gatewayAddresses];
                        for (let i=0;i<addresses.length;i++) gatewayAddresses[previous.indexOf(addresses[i])] = destinations[i];
                        gatewayOrderChanges++; orderApplied = true; gatewayDigest = Buffer.alloc(32,0x22);
                    }
                }
                if (proposed && !rejected) { gatewaySettings = proposed; gatewayChanges++; }
                const pointFields: Buffer[] = [];
                const offset = Number(request.get(3) ?? 0n), limit = Number(request.get(5) ?? 0n);
                if (request.get(4) === 1n) {
                    for (let index=offset;index<Math.min(9,offset+limit);index++) {
                        let valueAddress = 0;
                        for (let other = 0; other < gatewayAddresses.length; other++) {
                            if (index !== 3 && other !== 3 && gatewayAddresses[other] < gatewayAddresses[index])
                                valueAddress += gatewayWidths[other];
                        }
                        const point = Buffer.concat([
                            field(1,bytes(node)),field(2,`point-${index}`),field(3,`counter-${index}`),
                            field(5,'fixture-device'),field(6,'Modbus'),field(7,'UINT64'),
                            field(8,1),field(9,'active'),field(10,gatewayAddresses[index]),field(11,10),
                            field(12,index===0?6:index===2?10:index===3?2:4),field(13,1),field(14,1789516800000),
                            field(15,index===0?'123':index===2?'1.5':index===3?'true':'18446744073709551615'),
                            field(16,'ABCD'),field(18,`holding:${index}`),
                            field(19,index===3?'DISCRETE_INPUT':'HOLDING_REGISTER'),
                            field(20,valueAddress),field(21,gatewayWidths[index]),
                        ]);
                        pointFields.push(field(5,point));
                    }
                    pointFields.push(field(6,9),field(7,offset));
                }
                device!.send(envelope(92, Buffer.concat([field(1, request.get(1) as Buffer), field(2, rejected ? 0 : 1), field(3, rejected ? 'bind failed' : 'ok'), field(4, gatewaySettings),field(8,orderApplied?1:0),field(9,gatewayDigest),field(10,1),...pointFields])));
            }
            if (message.has(74)) {
                levelChanges++;
                const request = decode(message.get(74) as Buffer);
                device!.send(envelope(75, Buffer.concat([field(1, request.get(1) as Buffer), field(2, 1), field(3, request.get(2) as Buffer)])));
            }
        };
        await promise;
    };
    await connect(false);
    await until(async () => Boolean(await redis.send('GET', [`iot:edge:session:${node}`])), 'Device session not registered');
    await until(async () => (await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->>'networkConfigVersion'='3' AND capability->>'modbusGatewayConfig'='false'`).length > 0, 'Legacy Hello capabilities not projected');
    assert.equal((await request('GET', `/v1/edge/${node}`)).sortOrder, persistedCardRank, 'Hello must not reset the saved card order');
    const gatewayPath = `/v1/edge/${node}/modbus-gateway`;
    assert.equal((await request('GET', `/v1/edge/${node}`)).capability.modbusGatewayConfig, false);
    assert.deepEqual(await request('GET', gatewayPath), {enabled:false,port:502,interfaceName:'br-lan',unitId:1});
    const oldRequestCount = gatewayRequests.length;
    await request('PUT', gatewayPath, {enabled:true,port:502,interfaceName:'lan',unitId:17}, 17004);
    assert.equal(gatewayRequests.length, oldRequestCount, 'legacy firmware must not receive new configuration writes');
    assert.equal((await request('GET', gatewayPath+'/points')).total, 9, 'legacy mapping reads remain available');
    const closed = Promise.withResolvers<void>();
    device!.onclose = () => closed.resolve();
    device!.close();
    await closed.promise;
    await until(async () => !await redis.send('GET', [`iot:edge:session:${node}`]), 'Legacy session not removed');
    epoch = 0n; sequence = 1n;
    await connect(true);
    await until(async () => (await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->>'modbusGatewayConfig'='true'`).length > 0, 'Config Hello capability not projected');
    await until(async () => (await db`SELECT 1 FROM edge_node_network WHERE node_id=${node} AND name='lan'`).length > 0, 'Logical interface report not projected');
    assert.equal((await request('GET', `/v1/edge/${node}`)).sortOrder, persistedCardRank, 'reconnect and interface reports must retain the saved card order');
    assert.equal((await request('GET', `/v1/edge/${node}`)).capability.modbusGatewayConfig, true);
    await request('GET', gatewayPath, undefined, 17020);
    for (const unitId of [0, 248, 4294967295]) {
        gatewaySettings = Buffer.concat([field(1, 0),field(2, 502),field(3, 'lan'),field(4, unitId)]);
        await request('GET', gatewayPath, undefined, 17020);
    }
    gatewaySettings = Buffer.concat([field(1, 0),field(2, 502),field(3, 'lan'),field(4, 1)]);
    await request('GET', gatewayPath+'/points?page=0', undefined, 10001);
    await request('GET', gatewayPath+'/points?pageSize=9', undefined, 10001);
    const mappingPage = await request('GET', gatewayPath+'/points?page=1&pageSize=8');
    assert.equal(mappingPage.total,9); assert.equal(mappingPage.list.length,8);
    assert.equal(mappingPage.list[0].valueWords,1); assert.equal(mappingPage.list[0].valueAddress,0);
    assert.deepEqual(mappingPage.list.map((point: {valueAddress: number}) => point.valueAddress),[0,1,5,0,7,11,15,19]);
    assert.equal(mappingPage.list[2].valueWords,2); assert.equal(mappingPage.list[3].registerType,'DISCRETE_INPUT');
    assert.equal(mappingPage.list[1].address,10); assert.equal(mappingPage.list[1].value,'18446744073709551615');
    const mappingTail = await request('GET', gatewayPath+'/points?page=2&pageSize=8');
    assert.equal(mappingTail.list.length,1); assert.equal(mappingTail.list[0].address,80);

    assert.deepEqual(await request('GET', gatewayPath), {enabled:false,port:502,interfaceName:'lan',unitId:1});
    assert.equal(gatewayChanges, 0, 'GET must never change node configuration');
    const rejectedRequestCount = gatewayRequests.length;
    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status) VALUES(${pending},${platform},${pendingIdentity},${tag + '_pending'},'pending')`;
    await request('PUT', `/v1/edge/${pending}/modbus-gateway`, {enabled:true,port:502,interfaceName:'lan',unitId:17}, 17002);
    await request('PUT', `/v1/edge/${crypto.randomUUID()}/modbus-gateway`, {enabled:true,port:502,interfaceName:'lan',unitId:17}, 17001);
    for (const interfaceName of ['bad interface', 'br-lan']) {
        await request('PUT', gatewayPath, {enabled:true,port:502,interfaceName,unitId:17}, 10001);
    }
    await db`INSERT INTO edge_node_network(node_id,name,address_mode,device) VALUES(${pending},'wan','dhcp','eth9')`;
    for (const interfaceName of ['eth0', 'wan', 'unknown']) {
        await request('PUT', gatewayPath, {enabled:true,port:502,interfaceName,unitId:17}, 17003);
    }
    for (const unitId of [null, 0, 248, -1, 1.5, '17', true, 4294967297]) {
        await request('PUT', gatewayPath, {enabled:true,port:502,interfaceName:'lan',unitId}, 10001);
    }
    assert.equal(gatewayRequests.length, rejectedRequestCount, 'invalid requests must not reach the device');
    const oldApiBody = {enabled:true,port:1502,interfaceName:'lan'};
    assert.deepEqual(await request('PUT', gatewayPath, oldApiBody), {...oldApiBody,unitId:1});
    assert.equal(decode(gatewayRequests.at(-1)!.get(2) as Buffer).get(4), 1n, 'missing HTTP Unit ID must be sent explicitly as 1');
    assert.deepEqual(await request('PUT', gatewayPath, {...oldApiBody,unitId:247}), {...oldApiBody,unitId:247});
    assert.equal(decode(gatewayRequests.at(-1)!.get(2) as Buffer).get(4), 247n);
    const gateway = {...oldApiBody,unitId:17};
    assert.deepEqual(await request('PUT', gatewayPath, gateway), gateway);
    const appliedRequest = decode(gatewayRequests.at(-1)!.get(2) as Buffer);
    assert.equal(appliedRequest.get(4), 17n);
    assert.equal((appliedRequest.get(3) as Buffer).toString(), 'lan', 'wire interface must remain the logical interface name');
    assert.deepEqual(await request('GET', gatewayPath, undefined, 0, user), gateway);
    assert.equal(gatewayChanges, 3);
    await request('PUT', gatewayPath, {...gateway,port:1102}, 17020);
    assert.deepEqual(await request('GET', gatewayPath), gateway, 'failed apply preserves the actual configuration');
    const orderBody = {expectedDigest:'11'.repeat(32),addresses:[10,0]};
    await request('POST', gatewayPath+'/order', orderBody, 11004, '');
    await request('POST', gatewayPath+'/order', orderBody, 11007, user);
    await request('POST', gatewayPath+'/order', {...orderBody,addresses:[0,0]}, 17020);
    await request('POST', gatewayPath+'/order', {...orderBody,addresses:[0,1]}, 17020);
    assert.equal(gatewayOrderChanges,0);
    await request('POST', gatewayPath+'/order', orderBody);
    assert.equal(gatewayOrderChanges,1);
    const reordered = await request('GET', gatewayPath+'/points?page=1&pageSize=8');
    assert.equal(reordered.list[0].address,10); assert.equal(reordered.list[1].address,0);
    assert.equal(reordered.list[0].valueAddress,4); assert.equal(reordered.list[1].valueAddress,0);
    assert.equal(reordered.orderSupported,true); assert.equal(reordered.mappingDigest,'22'.repeat(32));
    await request('POST', gatewayPath+'/order', orderBody, 17020);
    assert.equal(gatewayOrderChanges,1,'stale snapshot must not reorder twice');
    const disabled = {...gateway,enabled:false};
    assert.deepEqual(await request('PUT', gatewayPath, disabled), disabled);
    assert.equal(gatewayChanges, 4);
    console.log('PASS Modbus gateway HTTP/WS logical interfaces, Unit ID validation/default/wire reply, legacy capability reads, permissions and node rejection');
    await db`INSERT INTO edge_node_interface(node_id,name) VALUES(${node},'eth1')`;
    await request('POST', `/v1/edge/${node}/network`, { interfaces: [{ operation: 'upsert', name: 'lan', mode: 'dhcp', device: 'eth1' }], rollbackTimeoutSec: 45 });
    await until(async () => networks.length > 0, 'Network command not sent to connected device');
    assert.equal(networks[0].get(3), 45n);
    const networkInterface = decode(networks[0].get(2) as Buffer);
    assert.equal((networkInterface.get(10) as Buffer).toString(), 'lan');
    assert.equal((networkInterface.get(11) as Buffer).toString(), 'eth1');
    assert.equal((await db`SELECT created_by FROM edge_task WHERE node_id=${node} AND task_type='network'`)[0].created_by, admin);
    await request('PUT', `/v1/edge/${node}/enrollment`, { status: 'approved', name: `${tag}_approved` });
    assert.equal((await db`SELECT approved_by FROM edge_node WHERE id=${node}`)[0].approved_by, admin);
    assert.equal(await redis.send('GET', [`iot:edge:auth:${identity}`]), `${node}|approved`);
    await request('POST', `/v1/edge/${node}/sync`, undefined);
    console.log('PASS Edge typed network command reaches its device; approval and snapshot RPC retain actor');
    const logSubscription = await subscribe(`/v1/edge/events?nodeId=${node}&logs=true&level=warn&source=fixture`, 'logs'); await logSubscription.next();
    const logChanged = logSubscription.next();
    await request('POST', `/v1/edge/${node}/logs/capture`, undefined);
    const lines = (await logChanged).data.lines;
    assert.equal(lines.length, 1);
    assert.equal(lines[0].message, 'capture-1');
    assert.equal(lines[0].time, '2026-09-16T00:00:00Z');
    assert.equal(captures, 1);
    await request('PUT', `/v1/edge/${node}/logs/level`, { level: 'warn' });
    assert.equal(levelChanges, 1);
    assert.equal((await db`SELECT status->'log'->>'level' AS level FROM edge_node WHERE id=${node}`)[0].level, 'warn');
    await logSubscription.close();
    const errorLogs = await subscribe(`/v1/edge/events?nodeId=${node}&logs=true&level=error`, 'logs');
    assert.deepEqual((await errorLogs.next()).data.lines, []);
    await errorLogs.close();
    const idleLogs = await openSnapshotSubscription(`/v1/edge/events?nodeId=${node}&logs=true`,token(admin)); streams.push(idleLogs);
    assert.deepEqual(new Set([(await idleLogs.next()).event, (await idleLogs.next()).event, (await idleLogs.next()).event]), new Set(['nodes', 'detail', 'logs']));
    await idleLogs.expectQuiet();
    assert(idleLogs.commentCount > 0, 'idle log subscription must use comment-only keepalive');
    await idleLogs.close();
    assert.equal(captures, 1, 'SSE heartbeat must not request device logs');
    console.log('PASS Edge log initial snapshot, explicit capture, protobuf response push and log-level notification');
    for (const path of ['/v1/edge', '/v1/edge/groups', `/v1/edge/${node}`]) {
        const response = await fetch(apiBase + path, { headers: { Authorization: `Bearer ${token(admin)}` } });
        assert.equal(response.status, 200, path);
    }
    console.log('PASS ordinary Edge HTTP snapshots available');
    const restricted = await openSnapshotSubscription('/v1/edge/events',token(user)); streams.push(restricted);
    assert.equal((await restricted.next()).event,'nodes');
    await db`UPDATE sys_role SET permissions='[]'::jsonb WHERE id=${role}`;
    let revoked; do { revoked=await restricted.next(); } while(revoked.event==='heartbeat');
    assert.equal(revoked.event,'nodes'); assert.equal(JSON.parse(revoked.data).code,11007);
    await restricted.close();
    console.log('PASS established SSE loses access immediately after permission revocation');
} finally {
    device?.close(); for(const stream of streams) await stream.close();
    await db`DELETE FROM sys_user_role WHERE user_id=${user}`;
    await db`DELETE FROM sys_role WHERE id=${role}`;
    await db`DELETE FROM sys_user WHERE id=${user}`;
    await db`DELETE FROM edge_node WHERE name LIKE ${tag + '_inventory%'}`;
    await db`DELETE FROM edge_node WHERE name IN (${tag + '_sort'},${tag + '_foreign_sort'})`;
    await db`DELETE FROM edge_node WHERE id IN (${node},${pending},${reconnectPeer})`;
    for (const id of groups.reverse()) await db`DELETE FROM edge_node_group WHERE id=${id}`;
    await redis.send('DEL', [`iot:edge:auth:${identity}`, `iot:edge:auth:${pendingIdentity}`, `iot:edge:logs:snapshot:${node}`]);
    await db.close(); redis.close();
}
