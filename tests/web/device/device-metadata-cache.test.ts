import { expect, test } from 'bun:test';
import { QueryClient } from '@tanstack/react-query';
import { snapshotCacheObserver } from '../../../web/hooks/use_snapshot_query';
import { LiveSubscriptions } from '../../../web/lib/live_subscriptions';
import { SseTransport } from '../../../web/lib/sse_transport';
import type { Device } from '../../../web/pages/device/device.types';
import { getDeviceCardElements } from '../../../web/pages/device/grid/device_card_items';
import { mergeDeviceRealtimeSnapshot } from '../../../web/pages/device/grid/device_projection';

type Page<T> = { list: T[]; total: number };

test('device metadata deltas survive cached and subsequent realtime events on one SSE', async () => {
    const device: Device.Overview = {
        id: 'device-1',
        name: '测试设备',
        device_code: 'TEST-1',
        link_id: 'link-1',
        protocol_config_id: 'protocol-1',
        status: 'enabled',
        cardPointIds: ['raw', 'hidden'],
        elements: [
            { id: 'raw', name: '旧名称', value: 1, unit: 'cm', group: '旧分组' },
            { id: 'hidden', name: '待隐藏', value: 2 },
        ],
    };
    const untouched = { ...device, id: 'device-2', name: '未变设备' };
    const initialRealtime: Device.RealtimeSnapshot = {
        id: device.id,
        runtimeState: 'online',
        elements: [
            { id: 'raw', name: '旧名称', value: 10, unit: 'cm', group: '旧分组' },
            { id: 'hidden', name: '待隐藏', value: 20, visible: true },
        ],
    };
    const configured: Device.Overview = {
        ...device,
        cardPointIds: ['raw', 'hidden', 'derived'],
        elements: [
            { id: 'raw', name: '新名称', value: 1, unit: 'm', group: '新分组', decimals: 2 },
            { id: 'hidden', name: '已隐藏', value: 2, visible: false },
            { id: 'derived', name: '新派生点', value: null, unit: 'm', group: '派生值' },
        ],
    };
    let writer!: ReadableStreamDefaultController<Uint8Array>;
    const { promise: cancelled, resolve: cancelWire } = Promise.withResolvers<void>();
    const response = new Response(
        new ReadableStream<Uint8Array>({
            start(controller) {
                writer = controller;
            },
            cancel() {
                cancelWire();
            },
        }),
        { headers: { 'Content-Type': 'text/event-stream' } }
    );
    let requests = 0;
    const subscriptions = new LiveSubscriptions({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        transport: new SseTransport({
            fetch: (async () => {
                requests++;
                return response;
            }) as typeof fetch,
        }),
    });
    const client = new QueryClient({
        defaultOptions: { queries: { retry: false, staleTime: Infinity } },
    });
    const metadataKey = ['devices', 'list', undefined, undefined];
    const realtimeKey = ['devices', 'realtime', undefined, undefined];
    const devices = subscriptions.create<Page<Device.Overview>>('/v1/devices/events', 'devices');
    const realtime = subscriptions.create<Page<Device.RealtimeSnapshot>>(
        '/v1/devices/events',
        'realtime'
    );
    const errors: Error[] = [];
    let metadataReceived: (() => void) | undefined;
    let realtimeReceived: (() => void) | undefined;
    const releaseDevices = devices.subscribe(
        snapshotCacheObserver<Page<Device.Overview>>(client, metadataKey, {
            received: () => metadataReceived?.(),
            error: (error) => errors.push(error),
        })
    );
    const releaseRealtime = realtime.subscribe(
        snapshotCacheObserver<Page<Device.RealtimeSnapshot>>(client, realtimeKey, {
            received: () => realtimeReceived?.(),
            error: (error) => errors.push(error),
        })
    );
    const encoder = new TextEncoder();
    const send = (event: string, payload: unknown) =>
        writer.enqueue(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`));
    const metadataCache = () =>
        client.getQueryData<Page<Device.Overview>>(metadataKey) as Page<Device.Overview>;
    const realtimeCache = () =>
        client.getQueryData<Page<Device.RealtimeSnapshot>>(
            realtimeKey
        ) as Page<Device.RealtimeSnapshot>;
    const card = () =>
        getDeviceCardElements(
            mergeDeviceRealtimeSnapshot(metadataCache().list[0], realtimeCache().list[0])
        );
    try {
        const initial = Promise.all([devices.first(), realtime.first()]);
        send('devices', { code: 0, data: { list: [device, untouched], total: 2 } });
        send('realtime', { code: 0, data: { list: [initialRealtime], total: 1 } });
        await initial;
        expect(requests).toBe(1);
        const untouchedCached = metadataCache().list[1];
        const cachedRealtime = realtimeCache();

        const { promise: metadataChanged, resolve: receiveMetadata } =
            Promise.withResolvers<void>();
        metadataReceived = receiveMetadata;
        send('devices', { code: 0, delta: { upsert: [configured], remove: [] } });
        await metadataChanged;
        expect(metadataCache().list[1]).toBe(untouchedCached);
        expect(realtimeCache()).toBe(cachedRealtime);
        expect(card()).toEqual([
            { ...configured.elements?.[0], value: 10 },
            configured.elements?.[2],
        ]);

        const cachedMetadata = metadataCache();
        const { promise: realtimeChanged, resolve: receiveRealtime } =
            Promise.withResolvers<void>();
        realtimeReceived = receiveRealtime;
        send('realtime', {
            code: 0,
            delta: {
                upsert: [
                    {
                        ...initialRealtime,
                        elements: [
                            { ...initialRealtime.elements?.[0], value: 11 },
                            { ...initialRealtime.elements?.[1], value: 21 },
                            {
                                id: 'derived',
                                name: '过期派生名',
                                value: 22,
                                visible: false,
                                unit: 'cm',
                            },
                            { id: 'removed', name: '已删除点', value: 99 },
                        ],
                    },
                ],
                remove: [],
            },
        });
        await realtimeChanged;
        expect(metadataCache()).toBe(cachedMetadata);
        expect(card()).toEqual([
            { ...configured.elements?.[0], value: 11 },
            { ...configured.elements?.[2], value: 22 },
        ]);
        expect(requests).toBe(1);
        expect(client.getQueryState(metadataKey)?.isInvalidated).toBe(false);
        expect(client.getQueryState(realtimeKey)?.isInvalidated).toBe(false);
        expect(errors).toEqual([]);
    } finally {
        releaseDevices();
        releaseRealtime();
        client.clear();
    }
    await cancelled;
});
