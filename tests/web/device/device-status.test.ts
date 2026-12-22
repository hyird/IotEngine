import { describe, expect, test } from 'bun:test';
import { reorderDevicesSchema } from '../../../web/pages/device/device.schema';
import type { Device } from '../../../web/pages/device/device.types';
import {
    getDeviceCardElements,
    getExternalIoDerivedStart,
} from '../../../web/pages/device/grid/device_card_items';
import {
    isDeviceOnline,
    mergeDeviceRealtimeSnapshot,
    sortDevices,
} from '../../../web/pages/device/grid/device_projection';

const device = (values: Partial<Device.Overview>): Device.Overview =>
    ({
        id: 'device-1',
        name: '测试设备',
        device_code: 'TEST-1',
        link_id: 'link-1',
        protocol_config_id: 'protocol-1',
        status: 'enabled',
        ...values,
    }) as Device.Overview;

describe('device online state', () => {
    test('follows the server-computed runtime state', () => {
        expect(isDeviceOnline(device({ runtimeState: 'online' }))).toBeTrue();
        expect(
            isDeviceOnline(device({ runtimeState: 'offline', runtimeReason: 'data_stale' }))
        ).toBeFalse();
    });

    test('ignores client clocks and stale report times when the server says online', () => {
        expect(
            isDeviceOnline(
                device({
                    runtimeState: 'online',
                    reportTime: '2000-01-01T00:00:00.000Z',
                    online_timeout: 1,
                })
            )
        ).toBeTrue();
    });

    test('treats a device without runtime state as offline', () => {
        expect(isDeviceOnline(device({}))).toBeFalse();
    });

    test('does not treat a connected TCP link as online without data', () => {
        expect(
            isDeviceOnline(
                device({ connected: true, connectionState: 'connected', runtimeState: 'offline' })
            )
        ).toBeFalse();
    });

    test('does not treat an edge connection as online after the server marks data stale', () => {
        expect(
            isDeviceOnline(
                device({
                    connected: true,
                    edge_node_id: 'edge-1',
                    edge_transport: 'tcp',
                    edgeStatus: { state: 'connected' },
                    runtimeState: 'offline',
                    runtimeReason: 'data_stale',
                })
            )
        ).toBeFalse();
    });
});

test('MQTT cards exclude control-only values even when they have cached telemetry', () => {
    const value = device({
        cardPointIds: ['report-a', 'report-b', 'derived'],
        elements: [
            { id: 'report-a', name: '测量', value: 12 },
            { id: 'control', name: '控制参数', value: 99 },
            { id: 'report-b', name: '状态', value: 1 },
            { id: 'derived', name: '派生值', value: 24 },
            { id: 'hidden', name: '隐藏原始值', value: 120, visible: false },
        ],
    });
    expect(getDeviceCardElements(value).map((item) => item.id)).toEqual([
        'report-a',
        'report-b',
        'derived',
    ]);
    expect(getDeviceCardElements({ ...value, cardPointIds: [] })).toEqual([]);
    expect(getDeviceCardElements({ ...value, cardPointIds: undefined })).toHaveLength(4);
});

test('cached realtime values do not replace configured card metadata or point membership', () => {
    const value = device({
        cardPointIds: ['raw', 'shown', 'hidden', 'derived'],
        elements: [
            {
                id: 'raw',
                name: '新名称',
                value: 1,
                unit: 'm',
                group: '新分组',
                decimals: 2,
                scale: 0.01,
            },
            { id: 'shown', name: '已显示', value: 2 },
            { id: 'hidden', name: '已隐藏', value: 3, visible: false },
            { id: 'derived', name: '新派生值', value: null, unit: 'm', group: '派生值' },
        ],
    });
    const merged = mergeDeviceRealtimeSnapshot(value, {
        id: value.id,
        elements: [
            { id: 'hidden', name: '旧隐藏名', value: 30, visible: true },
            {
                id: 'raw',
                name: '旧名称',
                value: 10,
                unit: 'cm',
                group: '旧分组',
                decimals: 0,
                scale: 1,
            },
            { id: 'removed', name: '已删除', value: 99 },
            { id: 'shown', name: '旧显示名', value: 20, visible: false },
        ],
    });
    expect(getDeviceCardElements(merged)).toEqual([
        { ...value.elements?.[0], value: 10 },
        { ...value.elements?.[1], value: 20 },
        value.elements?.[3],
    ]);
    expect(merged.elements?.map((element) => element.id)).toEqual([
        'raw',
        'shown',
        'hidden',
        'derived',
    ]);
    expect(merged.elements?.[3]).toBe(value.elements?.[3]);
    expect(value.elements?.[0].value).toBe(1);
    expect(mergeDeviceRealtimeSnapshot(value, undefined)).toBe(value);
});

test('an explicitly empty configured point list is not repopulated from stale realtime values', () => {
    const value = device({ elements: [] });
    const merged = mergeDeviceRealtimeSnapshot(value, {
        id: value.id,
        elements: [{ id: 'removed', name: '已删除', value: 1 }],
    });
    expect(merged.elements).toBe(value.elements);
    expect(getDeviceCardElements(merged)).toEqual([]);
});

test('only matching UUIDs receive live values including null and quality changes', () => {
    const value = device({
        elements: [
            { id: 'raw', name: '配置名称', value: 1, quality: 'good' },
            { name: '无 UUID 的配置点', value: 2 },
        ],
    });
    const merged = mergeDeviceRealtimeSnapshot(value, {
        id: value.id,
        runtimeState: 'online',
        reportTime: '2026-11-13T01:02:03Z',
        elements: [
            { name: '无 UUID 的实时点', value: 99 },
            { id: 'raw', name: '旧配置名', value: null, quality: 'missing' },
        ],
    });
    expect(merged.elements).toEqual([
        { id: 'raw', name: '配置名称', value: null, quality: 'missing' },
        value.elements?.[1],
    ]);
    expect(merged.runtimeState).toBe('online');
    expect(merged.reportTime).toBe('2026-11-13T01:02:03Z');
});

test('external IO cards locate derived values after all configured native points', () => {
    const value = device({
        protocol_type: 'ExternalIO',
        element_count: 3,
        elements: [
            { id: 'raw-a', name: 'DI0', value: 0 },
            { id: 'raw-hidden', name: 'DI1', value: 0, visible: false },
            { id: 'raw-b', name: 'DO0', value: 0 },
            { id: 'derived-a', name: '派生一', value: 1 },
            { id: 'derived-b', name: '派生二', value: 2 },
        ],
    });
    const visible = getDeviceCardElements(value);
    expect(visible.map((element) => element.id)).toEqual([
        'raw-a',
        'raw-b',
        'derived-a',
        'derived-b',
    ]);
    expect(getExternalIoDerivedStart(value, visible)).toBe(2);
    expect(getExternalIoDerivedStart({ ...value, protocol_type: 'Modbus' }, visible)).toBe(-1);
    expect(getExternalIoDerivedStart({ ...value, element_count: undefined }, visible)).toBe(-1);
    expect(getExternalIoDerivedStart({ ...value, element_count: 9 }, visible)).toBe(-1);
});

test('device cards sort by preferred drag order then persisted sort_order while keeping stable tie order', () => {
    const first = device({ id: '00000000-0000-7000-8000-000000000001', sort_order: 2 });
    const second = device({ id: '00000000-0000-7000-8000-000000000002', sort_order: 0 });
    const third = device({ id: '00000000-0000-7000-8000-000000000003', sort_order: 1 });
    expect(sortDevices([first, second, third]).map((item) => item.id)).toEqual([
        second.id,
        third.id,
        first.id,
    ]);
    expect(
        sortDevices([first, second, third], [first.id, second.id]).map((item) => item.id)
    ).toEqual([first.id, second.id, third.id]);
    expect(
        reorderDevicesSchema.safeParse({ device_ids: [first.id, second.id, third.id] }).success
    ).toBe(true);
    expect(reorderDevicesSchema.safeParse({ device_ids: [first.id, first.id] }).success).toBe(
        false
    );
});

test('status-only realtime updates preserve configured points and optional metadata remains compatible', () => {
    const elements: Device.Element[] = [{ id: 'raw', name: '配置名称', value: 1 }];
    const value = device({ elements });
    expect(mergeDeviceRealtimeSnapshot(value, { id: value.id }).elements).toBe(elements);
    expect(mergeDeviceRealtimeSnapshot(value, { id: value.id, elements: [] }).elements).toBe(
        elements
    );
    expect(mergeDeviceRealtimeSnapshot(device({}), { id: value.id, elements }).elements).toBe(
        elements
    );
});
