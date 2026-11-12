import { afterEach, expect, test } from 'bun:test';
import { configureModbusGateway, getModbusGateway, getModbusGatewayPoints, reorderModbusGateway } from '../web/pages/edge_node/edge_node.api';
import { loadModbusGatewayOrder } from '../web/pages/edge_node/edge_node.service';
import { modbusGatewaySchema } from '../web/pages/edge_node/edge_node.schema';

const originalFetch = globalThis.fetch;
const id = '00000000-0000-7000-8000-000000000001';
afterEach(() => { globalThis.fetch = originalFetch; });

test('gateway reads use HTTP and saves return the node settings including explicit disable', async () => {
    const calls: { url: string; method: string; body?: string }[] = [];
    const settings = { enabled: false, port: 1502, interfaceName: 'br-lan' };
    globalThis.fetch = (async (input, init) => {
        calls.push({ url: String(input), method: init?.method ?? 'GET', body: init?.body as string });
        return Response.json({ code: 0, data: settings });
    }) as typeof fetch;
    expect(await getModbusGateway(id)).toEqual(settings);
    expect(await configureModbusGateway(id, settings)).toEqual(settings);
    expect(calls.map(({ url, method }) => [url, method])).toEqual([
        [`/v1/edge/${id}/modbus-gateway`, 'GET'],
        [`/v1/edge/${id}/modbus-gateway`, 'PUT'],
    ]);
    expect(JSON.parse(calls[1].body!)).toEqual(settings);
});

test('invalid gateway settings never reach the network', async () => {
    let calls = 0;
    globalThis.fetch = (async () => { calls++; return Response.json({}); }) as typeof fetch;
    const settings = { enabled: true, port: 502, interfaceName: 'br-lan' };
    for (const invalid of [
        { ...settings, port: 0 }, { ...settings, port: 65536 }, { ...settings, port: 502.5 },
        { ...settings, interfaceName: '' }, { ...settings, interfaceName: 'bad interface' },
        { ...settings, interfaceName: 'a'.repeat(16) },
    ]) {
        expect(modbusGatewaySchema.safeParse(invalid).success).toBe(false);
        await expect(configureModbusGateway(id, invalid)).rejects.toThrow();
    }
    expect(calls).toBe(0);
});

test('node failure is not treated as applied configuration', async () => {
    globalThis.fetch = (async () => Response.json({ code: 17020, message: 'bind failed' }, { status: 502 })) as typeof fetch;
    await expect(configureModbusGateway(id, {enabled:true,port:502,interfaceName:'br-lan'})).rejects.toThrow('bind failed');
});

test('mapping page keeps exact integer text and uses an explicit HTTP page', async () => {
 const point = {deviceId:id,elementId:'counter',name:'累计值',unit:'',deviceName:'PLC',sourceProtocol:'Modbus',sourceType:'UINT64',hasMapping:true,state:'active',address:10,words:10,valueType:4,quality:1,observedAtMs:1789516800000,value:'18446744073709551615',byteOrder:'ABCD',writable:false,sourceAddress:'holding:100'};
 let target=''; globalThis.fetch=(async(input)=>{target=String(input);return Response.json({list:[point],total:9,page:2,pageSize:8});}) as typeof fetch;
 const page=await getModbusGatewayPoints(id,2);
 expect(target).toBe(`/v1/edge/${id}/modbus-gateway/points?page=2&pageSize=8`);
 expect(page.list[0].value).toBe('18446744073709551615'); expect(page.list[0].address).toBe(10);
 await expect(getModbusGatewayPoints(id,0)).rejects.toThrow('页码无效');
});

test('confirmed drag order posts expected snapshot and rejects invalid addresses before I/O', async () => {
    const calls: {url: string; body: unknown}[] = [];
    globalThis.fetch = (async (input, init) => {
        calls.push({url: String(input), body: JSON.parse(String(init?.body))});
        return Response.json({code: 0, data: {message: 'ok'}});
    }) as typeof fetch;
    const order = {expectedDigest: 'a'.repeat(64), addresses: [20, 0, 10]};
    await reorderModbusGateway(id, order);
    expect(calls).toEqual([{url: `/v1/edge/${id}/modbus-gateway/order`, body: order}]);
    for (const addresses of [[0,0], [0,1], [-10,0], [0,65530], [0], []])
        await expect(reorderModbusGateway(id, {...order, addresses})).rejects.toThrow();
    await expect(reorderModbusGateway(id, {...order, expectedDigest: ''})).rejects.toThrow();
    expect(calls).toHaveLength(1);
    globalThis.fetch = (async () => Response.json({code:17020,message:'映射已变化'}, {status:502})) as typeof fetch;
    await expect(reorderModbusGateway(id, order)).rejects.toThrow('映射已变化');
});

test('drag preview loads complete stable pages and excludes unsupported and disabled points', async () => {
    const rows = Array.from({length: 10}, (_, i) => ({deviceId:id,elementId:`p${i}`,name:`点${i}`,unit:'',deviceName:'PLC',sourceProtocol:'Modbus',sourceType:'UINT64',hasMapping:true,state:i===2?'unsupported':i===3?'disabled':'active',address:(9-i)*10,words:10,valueType:4,quality:1,observedAtMs:1000,value:'42',byteOrder:'',writable:false,sourceAddress:''}));
    let calls = 0;
    let changed = false;
    globalThis.fetch = (async (input) => {
        calls++;
        const page = Number(new URL(String(input), 'http://localhost').searchParams.get('page'));
        return Response.json({list:rows.slice((page-1)*8,page*8),total:10,page,pageSize:8,mappingDigest:(changed && page===2?'b':'a').repeat(64),orderSupported:true});
    }) as typeof fetch;
    const result = await loadModbusGatewayOrder(id);
    expect(calls).toBe(2);
    expect(result.points.map((p) => p.address)).toEqual([0,10,20,30,40,50,80,90]);
    changed = true;
    await expect(loadModbusGatewayOrder(id)).rejects.toThrow('映射发生变化');
    const controller = new AbortController(); controller.abort();
    await expect(loadModbusGatewayOrder(id, controller.signal)).rejects.toThrow();
});

test('native mappings carry the actual register area, value address and 1/2/4 word width', async () => {
    const base = {deviceId:id,elementId:'point',name:'点',unit:'',deviceName:'PLC',sourceProtocol:'Modbus',sourceType:'',hasMapping:true,state:'active',address:0,words:10,valueType:6,quality:1,observedAtMs:1000,value:'123',byteOrder:'',writable:false,sourceAddress:'',registerType:'HOLDING_REGISTER',valueAddress:2,valueWords:1};
    const list = [
        base,
        {...base, elementId:'float', address:10, valueType:10, valueAddress:12, valueWords:2},
        {...base, elementId:'long', address:20, valueType:3, valueAddress:22, valueWords:4},
        {...base, elementId:'bool', address:30, valueType:2, registerType:'DISCRETE_INPUT', valueAddress:3, valueWords:1},
    ];
    let response = {list,total:4,page:1,pageSize:8};
    globalThis.fetch = (async () => Response.json(response)) as typeof fetch;
    const page = await getModbusGatewayPoints(id,1);
    expect(page.list.map(p=>[p.valueType,p.registerType,p.valueAddress,p.valueWords])).toEqual([
        [6,'HOLDING_REGISTER',2,1], [10,'HOLDING_REGISTER',12,2], [3,'HOLDING_REGISTER',22,4], [2,'DISCRETE_INPUT',3,1],
    ]);
    response = {...response,list:[{...base,valueWords:4}]};
    await expect(getModbusGatewayPoints(id,1)).rejects.toThrow('占用数量不一致');
    response = {...response,list:[{...base,registerType:'DISCRETE_INPUT'}]};
    await expect(getModbusGatewayPoints(id,1)).rejects.toThrow('占用数量不一致');
});
