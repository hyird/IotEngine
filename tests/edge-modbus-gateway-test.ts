import { afterEach, expect, test } from 'bun:test';
import { configureModbusGateway, getModbusGateway, getModbusGatewayPoints } from '../web/pages/edge_node/edge_node.api';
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
