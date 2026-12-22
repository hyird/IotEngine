import { afterEach, expect, test } from 'bun:test';
import {
    configureModbusGateway,
    getModbusGateway,
    getModbusGatewayPoints,
    reorderModbusGateway,
} from '../../../web/pages/edge_node/edge_node.api';
import {
    modbusGatewayPointSchema,
    modbusGatewaySchema,
} from '../../../web/pages/edge_node/edge_node.schema';
import type { Edge } from '../../../web/pages/edge_node/edge_node.types';
import {
    persistEdgeNodeOrder,
    replaceEdgeNodeOrder,
    sortEdgeNodes,
} from '../../../web/pages/edge_node/inventory/order.service';
import { isGatewayUpgradeError } from '../../../web/pages/edge_node/modbus_gateway/modbus_gateway.service';

const originalFetch = globalThis.fetch;
const id = '00000000-0000-7000-8000-000000000001';
afterEach(() => {
    globalThis.fetch = originalFetch;
});

test('gateway reads use HTTP and saves return the node settings including explicit disable', async () => {
    const calls: { url: string; method: string; body?: string }[] = [];
    const settings = { enabled: false, port: 1502, interfaceName: 'lan', unitId: 17 };
    globalThis.fetch = (async (input, init) => {
        calls.push({
            url: String(input),
            method: init?.method ?? 'GET',
            body: init?.body as string,
        });
        return Response.json({ code: 0, data: settings });
    }) as typeof fetch;
    expect(await getModbusGateway(id)).toEqual(settings);
    expect(await configureModbusGateway(id, settings)).toEqual(settings);
    expect(calls.map(({ url, method }) => [url, method])).toEqual([
        [`/v1/edge-nodes/${id}/modbus-gateway`, 'GET'],
        [`/v1/edge-nodes/${id}/modbus-gateway`, 'PUT'],
    ]);
    expect(JSON.parse(calls[1].body!)).toEqual(settings);
});

test('invalid gateway settings never reach the network', async () => {
    let calls = 0;
    globalThis.fetch = (async () => {
        calls++;
        return Response.json({});
    }) as typeof fetch;
    const settings = { enabled: true, port: 502, interfaceName: 'lan', unitId: 1 };
    for (const invalid of [
        { ...settings, port: 0 },
        { ...settings, port: 65536 },
        { ...settings, port: 502.5 },
        { ...settings, interfaceName: '' },
        { ...settings, interfaceName: 'bad interface' },
        { ...settings, interfaceName: 'a'.repeat(16) },
        { ...settings, interfaceName: 'br-lan' },
        { ...settings, interfaceName: 'eth0.1' },
        { ...settings, interfaceName: 'loopback' },
        { ...settings, unitId: 0 },
        { ...settings, unitId: 248 },
        { ...settings, unitId: 1.5 },
        { ...settings, unitId: Number.NaN },
        { ...settings, unitId: undefined },
    ]) {
        expect(modbusGatewaySchema.safeParse(invalid).success).toBe(false);
        await expect(configureModbusGateway(id, invalid)).rejects.toThrow();
    }
    expect(calls).toBe(0);
});

test('node failure is not treated as applied configuration', async () => {
    globalThis.fetch = (async () =>
        Response.json({ code: 17026, message: 'bind failed' }, { status: 502 })) as typeof fetch;
    await expect(
        configureModbusGateway(id, { enabled: true, port: 502, interfaceName: 'lan', unitId: 247 })
    ).rejects.toThrow('bind failed');
});

test('gateway accepts logical names and the inclusive unit ID boundaries', () => {
    for (const interfaceName of ['lan', 'wan', 'iot_2']) {
        for (const unitId of [1, 247]) {
            expect(
                modbusGatewaySchema.parse({ enabled: true, port: 502, interfaceName, unitId })
                    .unitId
            ).toBe(unitId);
        }
    }
});

test('legacy settings remain readable without replacing the reported interface or fixed unit ID', async () => {
    const settings = { enabled: true, port: 502, interfaceName: 'br-lan', unitId: 1 };
    globalThis.fetch = (async () => Response.json(settings)) as typeof fetch;
    expect(await getModbusGateway(id)).toEqual(settings);
});

test('an unconfigured disabled gateway remains readable without weakening save validation', async () => {
    const settings = { enabled: false, port: 502, interfaceName: '', unitId: 1 };
    let calls = 0;
    globalThis.fetch = (async () => {
        calls++;
        return Response.json({ code: 0, data: settings });
    }) as typeof fetch;
    expect(await getModbusGateway(id)).toEqual(settings);
    await expect(configureModbusGateway(id, settings)).rejects.toThrow();
    expect(calls).toBe(1);
});

test('upgrade failures remain identifiable instead of being treated as saved settings', async () => {
    globalThis.fetch = (async () =>
        Response.json({ code: 17004, message: '请升级节点固件' }, { status: 409 })) as typeof fetch;
    try {
        await configureModbusGateway(id, {
            enabled: true,
            port: 502,
            interfaceName: 'lan',
            unitId: 1,
        });
        throw new Error('expected upgrade failure');
    } catch (error) {
        expect(isGatewayUpgradeError(error)).toBe(true);
    }
    expect(isGatewayUpgradeError(new Error('请升级节点固件'))).toBe(false);
});

test('all mapping pages form one complete snapshot without losing exact integer values', async () => {
    const point = {
        deviceId: id,
        elementId: 'counter',
        name: '累计值',
        unit: '',
        deviceName: 'PLC',
        sourceProtocol: 'Modbus',
        sourceType: 'UINT64',
        hasMapping: true,
        state: 'active',
        address: 10,
        words: 10,
        valueType: 4,
        quality: 1,
        observedAtMs: 1789516800000,
        value: '18446744073709551615',
        byteOrder: 'ABCD',
        writable: false,
        sourceAddress: 'holding:100',
    };
    const list = Array.from({ length: 17 }, (_, index) => ({
        ...point,
        elementId: `counter-${index}`,
        address: index * 10,
    }));
    const pages: number[] = [];
    globalThis.fetch = (async (input) => {
        const page = Number(new URL(String(input), 'http://localhost').searchParams.get('page'));
        pages.push(page);
        return Response.json({
            list: list.slice((page - 1) * 8, page * 8),
            total: list.length,
            page,
            pageSize: 8,
            mappingDigest: 'a'.repeat(64),
            orderSupported: true,
        });
    }) as typeof fetch;
    const snapshot = await getModbusGatewayPoints(id);
    expect(snapshot.list.map((item) => [item.elementId, item.address, item.value])).toEqual(
        list.map((item) => [item.elementId, item.address, item.value])
    );
    expect(snapshot.total).toBe(17);
    expect(snapshot.mappingDigest).toBe('a'.repeat(64));
    expect(snapshot.list[16].registerType).toBe('');
    expect(snapshot.list[16].valueWords).toBe(0);
    expect(pages).toEqual([1, 2, 3]);
});

test('mapping changes and incomplete continuation pages never return a partial snapshot', async () => {
    const list = Array.from({ length: 9 }, (_, index) => ({
        ...nativePoint,
        elementId: `point-${index}`,
        address: index * 10,
    }));
    const continuation = {
        list: list.slice(8),
        total: 9,
        page: 2,
        pageSize: 8,
        mappingDigest: 'a'.repeat(64),
        orderSupported: true,
    };
    for (const [changes, reason] of [
        [{ mappingDigest: 'b'.repeat(64) }, '网关映射已变化'],
        [{ total: 10 }, '网关映射已变化'],
        [{ list: [] }, '网关映射读取不完整'],
        [{ page: 1 }, '网关映射读取不完整'],
        [{ list: [list[0]] }, '网关映射包含重复点位'],
    ] as const) {
        let calls = 0;
        globalThis.fetch = (async () =>
            Response.json(
                ++calls === 1
                    ? { ...continuation, list: list.slice(0, 8), page: 1 }
                    : { ...continuation, ...changes }
            )) as typeof fetch;
        await expect(getModbusGatewayPoints(id)).rejects.toThrow(reason);
        expect(calls).toBe(2);
    }
});

test('closing the mapping view cancels before requesting another node page', async () => {
    const controller = new AbortController();
    let calls = 0;
    globalThis.fetch = (async () => {
        calls++;
        controller.abort();
        return Response.json({
            list: Array.from({ length: 8 }, (_, index) => ({
                ...nativePoint,
                elementId: `point-${index}`,
                address: index * 10,
            })),
            total: 9,
            page: 1,
            pageSize: 8,
        });
    }) as typeof fetch;
    await expect(getModbusGatewayPoints(id, controller.signal)).rejects.toThrow();
    expect(calls).toBe(1);
});

test('confirmed drag order posts expected snapshot and rejects invalid addresses before I/O', async () => {
    const calls: { url: string; body: unknown }[] = [];
    globalThis.fetch = (async (input, init) => {
        calls.push({ url: String(input), body: JSON.parse(String(init?.body)) });
        return Response.json({ code: 0, data: { message: 'ok' } });
    }) as typeof fetch;
    const order = { expectedDigest: 'a'.repeat(64), addresses: [20, 0, 10] };
    await reorderModbusGateway(id, order);
    expect(calls).toEqual([{ url: `/v1/edge-nodes/${id}/modbus-gateway/order`, body: order }]);
    for (const addresses of [[0, 0], [0, 1], [-10, 0], [0, 65530], [0], []])
        await expect(reorderModbusGateway(id, { ...order, addresses })).rejects.toThrow();
    await expect(reorderModbusGateway(id, { ...order, expectedDigest: '' })).rejects.toThrow();
    expect(calls).toHaveLength(1);
    globalThis.fetch = (async () =>
        Response.json({ code: 17026, message: '映射已变化' }, { status: 502 })) as typeof fetch;
    await expect(reorderModbusGateway(id, order)).rejects.toThrow('映射已变化');
});

const nativePoint = {
    deviceId: id,
    elementId: 'point',
    name: '点',
    unit: '',
    deviceName: 'PLC',
    sourceProtocol: 'Modbus',
    sourceType: '',
    hasMapping: true,
    state: 'active',
    address: 0,
    words: 10,
    valueType: 6,
    quality: 1,
    observedAtMs: 1000,
    value: '123',
    byteOrder: '',
    writable: false,
    sourceAddress: '',
    registerType: 'HOLDING_REGISTER',
    valueAddress: 0,
    valueWords: 1,
};

test('native mappings use contiguous addresses from zero independently of sorting identities', async () => {
    const list = [
        nativePoint,
        {
            ...nativePoint,
            elementId: 'float',
            address: 10,
            valueType: 10,
            valueAddress: 1,
            valueWords: 2,
        },
        {
            ...nativePoint,
            elementId: 'long',
            address: 20,
            valueType: 3,
            valueAddress: 3,
            valueWords: 4,
            value: '-9223372036854775808',
        },
        {
            ...nativePoint,
            elementId: 'counter',
            address: 30,
            valueType: 4,
            valueAddress: 7,
            valueWords: 4,
            value: '18446744073709551615',
        },
        {
            ...nativePoint,
            elementId: 'bool',
            address: 40,
            valueType: 2,
            registerType: 'DISCRETE_INPUT',
            valueAddress: 0,
            valueWords: 1,
        },
        {
            ...nativePoint,
            elementId: 'next-bool',
            address: 50,
            valueType: 2,
            registerType: 'DISCRETE_INPUT',
            valueAddress: 1,
            valueWords: 1,
        },
    ];
    globalThis.fetch = (async () =>
        Response.json({ list, total: list.length, page: 1, pageSize: 8 })) as typeof fetch;
    const page = await getModbusGatewayPoints(id);
    expect(page.list.map((p) => [p.address, p.registerType, p.valueAddress, p.valueWords])).toEqual(
        [
            [0, 'HOLDING_REGISTER', 0, 1],
            [10, 'HOLDING_REGISTER', 1, 2],
            [20, 'HOLDING_REGISTER', 3, 4],
            [30, 'HOLDING_REGISTER', 7, 4],
            [40, 'DISCRETE_INPUT', 0, 1],
            [50, 'DISCRETE_INPUT', 1, 1],
        ]
    );
    expect(page.list[2].value).toBe('-9223372036854775808');
    expect(page.list[3].value).toBe('18446744073709551615');
});

test('native legacy firmware retains its actual sparse value addresses', async () => {
    const list = [
        { ...nativePoint, valueAddress: 2 },
        {
            ...nativePoint,
            elementId: 'float',
            address: 10,
            valueType: 10,
            valueAddress: 12,
            valueWords: 2,
        },
        {
            ...nativePoint,
            elementId: 'long',
            address: 20,
            valueType: 3,
            valueAddress: 22,
            valueWords: 4,
        },
        {
            ...nativePoint,
            elementId: 'bool',
            address: 30,
            valueType: 2,
            registerType: 'DISCRETE_INPUT',
            valueAddress: 3,
        },
    ];
    globalThis.fetch = (async () =>
        Response.json({ list, total: list.length, page: 1, pageSize: 8 })) as typeof fetch;
    const page = await getModbusGatewayPoints(id);
    expect(page.list.map((p) => p.valueAddress)).toEqual([2, 12, 22, 3]);
    expect(page.list.map((p) => p.address)).toEqual([0, 10, 20, 30]);
});

test('native mapping types accept their exact widths and the full 16-bit address range', () => {
    for (const [valueType, valueWords] of [
        [3, 4],
        [4, 4],
        [5, 4],
        [6, 1],
        [7, 1],
        [8, 2],
        [9, 2],
        [10, 2],
    ]) {
        const point = {
            ...nativePoint,
            address: 65520,
            valueType,
            valueWords,
            valueAddress: 65536 - valueWords,
        };
        expect(modbusGatewayPointSchema.parse(point)).toMatchObject(point);
        expect(
            modbusGatewayPointSchema.safeParse({ ...point, valueAddress: point.valueAddress + 1 })
                .success
        ).toBe(false);
    }
    const lastBit = {
        ...nativePoint,
        address: 65520,
        valueType: 2,
        registerType: 'DISCRETE_INPUT',
        valueAddress: 65535,
    };
    expect(modbusGatewayPointSchema.parse(lastBit)).toMatchObject(lastBit);
    expect(modbusGatewayPointSchema.safeParse({ ...lastBit, valueAddress: 65536 }).success).toBe(
        false
    );
    expect(
        modbusGatewayPointSchema.parse({
            ...nativePoint,
            hasMapping: false,
            state: 'disabled',
            address: 20,
            registerType: '',
            valueWords: 0,
        }).hasMapping
    ).toBe(false);
});

test('invalid native types, areas, widths and ranges are rejected by schema and HTTP reads', async () => {
    let response = { list: [nativePoint], total: 1, page: 1, pageSize: 8 };
    globalThis.fetch = (async () => Response.json(response)) as typeof fetch;
    for (const point of [
        { ...nativePoint, valueWords: 4 },
        { ...nativePoint, valueWords: 0 },
        { ...nativePoint, valueWords: 3 },
        { ...nativePoint, valueType: 0, valueWords: 0 },
        { ...nativePoint, valueType: 1 },
        { ...nativePoint, valueType: 2 },
        { ...nativePoint, registerType: 'DISCRETE_INPUT' },
        { ...nativePoint, registerType: 'INPUT_REGISTER' },
        { ...nativePoint, valueType: 2, registerType: 'DISCRETE_INPUT', valueWords: 2 },
        { ...nativePoint, valueAddress: -1 },
        { ...nativePoint, valueAddress: 65536 },
        { ...nativePoint, valueAddress: 0.5 },
        { ...nativePoint, valueType: 10, valueAddress: 65535, valueWords: 2 },
        { ...nativePoint, valueType: 4, valueAddress: 65533, valueWords: 4 },
        { ...nativePoint, address: 1 },
        { ...nativePoint, address: 65530 },
        { ...nativePoint, words: 1 },
    ]) {
        expect(modbusGatewayPointSchema.safeParse(point).success).toBe(false);
        response = { ...response, list: [point] };
        await expect(getModbusGatewayPoints(id)).rejects.toThrow();
    }
});

test('node card order replaces a complete section without moving other groups', () => {
    const current = ['a', 'other', 'b', 'c', 'untouched'];
    expect(replaceEdgeNodeOrder(current, ['c', 'a', 'b'])).toEqual([
        'c',
        'other',
        'a',
        'b',
        'untouched',
    ]);
    expect(current).toEqual(['a', 'other', 'b', 'c', 'untouched']);
    expect(() => replaceEdgeNodeOrder(current, ['a', 'a'])).toThrow();
    expect(() => replaceEdgeNodeOrder(current, ['missing', 'a'])).toThrow();
});

test('node card persistence sends every section ID beyond the virtual viewport', async () => {
    const ids = Array.from(
        { length: 240 },
        (_, index) => `00000000-0000-7000-8000-${String(index).padStart(12, '0')}`
    );
    const reordered = [...ids.slice(1), ids[0]];
    const unrelated = 'other-group';
    let saved: unknown;
    globalThis.fetch = (async (input, init) => {
        expect(String(input)).toBe('/v1/edge-nodes/order');
        expect(init?.method).toBe('PUT');
        saved = JSON.parse(init?.body as string);
        return Response.json({ code: 0 });
    }) as typeof fetch;
    const previews: string[][] = [];
    const next = await persistEdgeNodeOrder([...ids, unrelated], reordered, (value) =>
        previews.push(value)
    );
    expect(saved).toEqual({ nodeIds: reordered });
    expect(next).toEqual([...reordered, unrelated]);
    expect(previews).toEqual([next]);
});

test('node card failed persistence rolls the preview back and preserves the server reason', async () => {
    const previews: string[][] = [];
    globalThis.fetch = (async () =>
        Response.json({ code: 17006, message: '节点归属已变化' }, { status: 409 })) as typeof fetch;
    const second = '00000000-0000-7000-8000-000000000002';
    await expect(
        persistEdgeNodeOrder([id, second], [second, id], (value) => previews.push(value))
    ).rejects.toThrow('节点归属已变化');
    expect(previews).toEqual([
        [second, id],
        [id, second],
    ]);
});

test('server order and successful local order retain SSE additions and latest card data', () => {
    const node = (id: string, sortOrder: number, online: boolean) =>
        ({
            id,
            sortOrder,
            createdAt: '2026-11-12T00:00:00Z',
            status: { online },
        }) as Edge.Node;
    const a = node('a', 2, true);
    const b = node('b', 1, false);
    const added = node('new', 3, true);
    expect(sortEdgeNodes([a, added, b]).map((item) => item.id)).toEqual(['b', 'a', 'new']);
    const ordered = sortEdgeNodes([a, added, b], ['a', 'b']);
    expect(ordered.map((item) => item.id)).toEqual(['a', 'b', 'new']);
    expect(ordered[0]).toBe(a);
    expect(ordered[0].status.online).toBe(true);
});
