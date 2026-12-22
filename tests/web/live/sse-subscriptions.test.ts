import { expect, spyOn, test } from 'bun:test';
import { createServer, type ServerResponse } from 'node:http';
import { queryUrl } from '../../../web/lib/http';
import { type LiveSession, LiveSubscriptions } from '../../../web/lib/live_subscriptions';
import { consumeServerSentEvents } from '../../../web/lib/sse';
import { SseTransport } from '../../../web/lib/sse_transport';
import {
    getDeviceCommandStatuses,
    getDeviceGroupsWithCount,
    getDeviceList,
    getDebugPackets as getDevicePackets,
    getDeviceRealtimeSnapshot,
} from '../../../web/pages/device/device.api';
import {
    getEdgeInventory,
    getEdgeVpnState,
    getLogs,
    observeEdgeDetail,
} from '../../../web/pages/edge_node/edge_node.api';
import { getDebugPackets, getList as getLinks } from '../../../web/pages/link/link.api';
import { useAuthStore } from '../../../web/store/auth_store';

const tick = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
function sseRegistry(options: {
    session: () => LiveSession;
    refresh: () => Promise<boolean>;
    fetch: typeof fetch;
    retryDelay?: (attempt: number, signal: AbortSignal) => Promise<void>;
}) {
    const { fetch, retryDelay, ...session } = options;
    return new LiveSubscriptions({
        ...session,
        transport: new SseTransport({ fetch, retryDelay }),
    });
}
function connection() {
    let writer!: ReadableStreamDefaultController<Uint8Array>;
    let cancelled = false;
    const stream = new ReadableStream<Uint8Array>({
        start(controller) {
            writer = controller;
        },
        cancel() {
            cancelled = true;
        },
    });
    return {
        response: new Response(stream, { headers: { 'Content-Type': 'text/event-stream' } }),
        send(event: string, data: unknown) {
            writer.enqueue(
                new TextEncoder().encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`)
            );
        },
        keepalive() {
            writer.enqueue(new TextEncoder().encode(': keep'));
            writer.enqueue(new TextEncoder().encode('alive\n\n'));
        },
        close() {
            writer.close();
        },
        error() {
            writer.error(new TypeError('upstream connection lost'));
        },
        cancelled: () => cancelled,
    };
}

test('one healthy SSE connection shares snapshots and cancels only after the last observer leaves', async () => {
    const wire = connection();
    let calls = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url, init) => {
            calls++;
            expect(String(url)).toBe('/v1/devices/events?group=A%26B');
            expect(new Headers(init?.headers).get('Accept')).toBe('text/event-stream');
            expect(new Headers(init?.headers).get('Authorization')).toBe('Bearer token');
            return wire.response;
        }) as typeof fetch,
    });
    const values: unknown[][] = [[], []];
    const errors: Error[] = [];
    const stream = subscriptions.create(
        queryUrl('/v1/devices/events', { group: 'A&B' }),
        'snapshot'
    );
    const first = stream.subscribe({
        next: (value) => values[0].push(value),
        error: (error) => errors.push(error),
    });
    const second = stream.subscribe({
        next: (value) => values[1].push(value),
        error: (error) => errors.push(error),
    });
    await tick();
    wire.send('snapshot', { code: 0, data: { voltage: 12 } });
    wire.keepalive();
    wire.send('snapshot', { code: 0, data: { voltage: 13 } });
    await tick();
    expect(calls).toBe(1);
    expect(values[0]).toEqual([{ voltage: 12 }, { voltage: 13 }]);
    expect(values[1]).toEqual(values[0]);
    first();
    expect(wire.cancelled()).toBe(false);
    second();
    await tick();
    expect(wire.cancelled()).toBe(true);
    expect(errors).toEqual([]);
});

test('disconnect retries are bounded, and release cancels an open stream', async () => {
    let calls = 0,
        delays = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async () => {
            calls++;
            throw new TypeError('network failure');
        }) as typeof fetch,
        retryDelay: async () => {
            delays++;
        },
    });
    const errors: Error[] = [],
        interruptions: Array<Error | null> = [];
    const release = subscriptions.create('/v1/links/events', 'snapshot').subscribe({
        next: () => {},
        error: (error) => errors.push(error),
        connectionError: (error) => interruptions.push(error),
    });
    await tick();
    expect(calls).toBe(9);
    expect(delays).toBe(8);
    expect(errors).toHaveLength(1);
    expect(interruptions[0]).toBeNull();
    expect(interruptions.filter((error) => error !== null)).toHaveLength(8);
    release();
});

test('a transient channel failure waits for a recovery snapshot before merging more deltas', async () => {
    const wires = [connection(), connection()];
    const resume = Promise.withResolvers<void>();
    const attempts: number[] = [];
    const urls: string[] = [];
    const errors: Error[] = [];
    const states: (Error | null)[] = [];
    const values: unknown[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url) => {
            const wire = wires[urls.length];
            urls.push(String(url));
            return wire.response;
        }) as typeof fetch,
        retryDelay: (attempt) => {
            attempts.push(attempt);
            return resume.promise;
        },
    });
    const links = subscriptions.create({ path: '/v1/links/events', scope: { page: 2 } }, 'links');
    const release = links.subscribe({
        next: (value) => values.push(value),
        error: (error) => errors.push(error),
        connectionError: (error) => states.push(error),
    });
    const original = [{ id: 'a', online: false }, { id: 'old' }];
    const recovered = [{ id: 'a', online: false }, { id: 'new' }];
    try {
        await tick();
        wires[0].send('links', { code: 0, data: original });
        wires[0].send('links', { code: 10009, message: 'unavailable' });
        await tick();
        expect(wires[0].cancelled()).toBe(true);
        expect(attempts).toEqual([1]);
        expect(states.at(-1)).toMatchObject({ status: 503, message: 'unavailable' });
        const pending = links.first(AbortSignal.timeout(1000));
        resume.resolve();
        await tick();
        expect(urls).toEqual(['/v1/links/events?page=2', '/v1/links/events?page=2']);
        wires[1].send('user', { code: 0, data: { id: 'user' } });
        await tick();
        expect(states.at(-1)).toMatchObject({ status: 503 });
        wires[1].send('links', { code: 0, data: recovered });
        wires[1].send('links', {
            code: 0,
            delta: { upsert: [{ id: 'a', online: true }], remove: [] },
        });
        expect(await pending).toEqual(recovered);
        await tick();
        expect(values).toEqual([original, recovered, [{ id: 'a', online: true }, { id: 'new' }]]);
        expect(states.at(-1)).toBeNull();
        expect(errors).toEqual([]);
    } finally {
        resume.resolve();
        release();
    }
});

test('persistent named service errors exhaust the retry budget even with healthy sibling frames', async () => {
    const attempts: number[] = [];
    const errors: Error[] = [];
    let refreshes = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => {
            refreshes++;
            return false;
        },
        fetch: (async () => {
            const wire = connection();
            wire.send('user', { code: 0, data: { id: 'user' } });
            wire.send('links', { code: 10004, message: 'query failed' });
            return wire.response;
        }) as typeof fetch,
        retryDelay: async (attempt) => {
            attempts.push(attempt);
        },
    });
    const release = subscriptions.create('/v1/links/events', 'links').subscribe({
        next: () => {},
        error: (error) => errors.push(error),
    });
    try {
        await tick();
        expect(attempts).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
        expect(errors).toHaveLength(1);
        expect(errors[0]).toMatchObject({ status: 500, message: 'query failed' });
        expect(refreshes).toBe(0);
    } finally {
        release();
    }
});

test('account replacement aborts old subscriptions and discards a late response', async () => {
    let session = { token: 'old', userId: 'old-user' };
    const wire = connection();
    let finish!: (response: Response) => void;
    const subscriptions = sseRegistry({
        session: () => session,
        refresh: async () => false,
        fetch: (() =>
            new Promise<Response>((resolve) => {
                finish = resolve;
            })) as typeof fetch,
    });
    const values: unknown[] = [],
        errors: Error[] = [];
    subscriptions
        .create('/v1/links/events', 'snapshot')
        .subscribe({ next: (value) => values.push(value), error: (error) => errors.push(error) });
    await tick();
    session = { token: 'new', userId: 'new-user' };
    subscriptions.sessionChanged();
    finish(wire.response);
    await tick();
    expect(wire.cancelled()).toBe(true);
    expect(values).toEqual([]);
    expect(errors).toHaveLength(1);
});

test('expired stream refreshes its token and reconnects with a fresh snapshot', async () => {
    let session = { token: 'old', userId: 'user' };
    let calls = 0,
        refreshes = 0;
    const wire = connection();
    const subscriptions = sseRegistry({
        session: () => session,
        refresh: async () => {
            refreshes++;
            session = { ...session, token: 'fresh' };
            return true;
        },
        fetch: (async (_url, init) => {
            calls++;
            if (calls === 1)
                return new Response(JSON.stringify({ code: 11005, message: 'expired' }), {
                    status: 401,
                });
            expect(new Headers(init?.headers).get('Authorization')).toBe('Bearer fresh');
            return wire.response;
        }) as typeof fetch,
    });
    const values: unknown[] = [],
        errors: Error[] = [];
    const release = subscriptions
        .create('/v1/links/events', 'snapshot')
        .subscribe({ next: (value) => values.push(value), error: (error) => errors.push(error) });
    await tick();
    wire.send('snapshot', { code: 0, data: { id: 'user' } });
    await tick();
    expect([calls, refreshes]).toEqual([2, 1]);
    expect(values).toEqual([{ id: 'user' }]);
    expect(errors).toEqual([]);
    release();
});

test('a named token-expired frame refreshes once instead of entering transient backoff', async () => {
    const wires = [connection(), connection()];
    const headers: string[] = [];
    const attempts: number[] = [];
    let session = { token: 'initial', userId: 'user' };
    let refreshes = 0;
    const errors: Error[] = [];
    const subscriptions = sseRegistry({
        session: () => session,
        refresh: async () => {
            refreshes++;
            session = { ...session, token: 'refreshed' };
            return true;
        },
        fetch: (async (_url, init) => {
            const wire = wires[headers.length];
            headers.push(new Headers(init?.headers).get('Authorization') ?? '');
            return wire.response;
        }) as typeof fetch,
        retryDelay: async (attempt) => {
            attempts.push(attempt);
        },
    });
    const release = subscriptions.create('/v1/links/events', 'links').subscribe({
        next: () => {},
        error: (error) => errors.push(error),
    });
    try {
        await tick();
        wires[0].send('links', { code: 11005, message: 'expired' });
        await tick();
        expect(wires[0].cancelled()).toBe(true);
        expect(headers).toEqual(['Bearer initial', 'Bearer refreshed']);
        wires[1].send('user', { code: 0, data: { id: 'user' } });
        wires[1].send('links', { code: 11005, message: 'still expired' });
        await tick();
        expect(errors.map((error) => error.message)).toEqual(['still expired']);
        expect(attempts).toEqual([]);
        expect(refreshes).toBe(1);
    } finally {
        release();
    }
});

test('a token still rejected after one refresh fails closed instead of refreshing again', async () => {
    let session = { token: 'old', userId: 'user' };
    let calls = 0,
        refreshes = 0;
    const subscriptions = sseRegistry({
        session: () => session,
        refresh: async () => {
            refreshes++;
            session = { ...session, token: `fresh-${refreshes}` };
            return true;
        },
        fetch: (async () => {
            calls++;
            return new Response(JSON.stringify({ code: 11005, message: 'expired' }), {
                status: 401,
            });
        }) as typeof fetch,
    });
    const errors: Error[] = [];
    const release = subscriptions
        .create('/v1/links/events', 'snapshot')
        .subscribe({ next: () => {}, error: (error) => errors.push(error) });
    await tick();
    await tick();
    expect([calls, refreshes]).toEqual([2, 1]);
    expect(errors.map((error) => error.message)).toEqual(['expired']);
    release();
});

test('business denial ends the subscription without a retry loop', async () => {
    const wire = connection();
    let calls = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async () => {
            calls++;
            return wire.response;
        }) as typeof fetch,
    });
    const errors: Error[] = [];
    const release = subscriptions
        .create('/v1/links/events', 'snapshot')
        .subscribe({ next: () => {}, error: (error) => errors.push(error) });
    await tick();
    wire.send('error', { code: 11007, message: 'denied' });
    await tick();
    expect(errors[0]?.message).toBe('denied');
    expect(calls).toBe(1);
    expect(wire.cancelled()).toBe(true);
    release();
});

test('device channels share one connection, replay their own snapshots and isolate permission errors', async () => {
    const wire = connection();
    let calls = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url) => {
            expect(String(url)).toBe('/v1/devices/events');
            calls++;
            return wire.response;
        }) as typeof fetch,
    });
    const values: Record<string, unknown[]> = { devices: [], groups: [], realtime: [] };
    const errors: Record<string, Error[]> = { devices: [], groups: [], realtime: [] };
    const streams = ['devices', 'groups', 'realtime'].map((name) =>
        subscriptions.create('/v1/devices/events', name)
    );
    const releases = streams.map((stream, index) => {
        const name = ['devices', 'groups', 'realtime'][index];
        return stream.subscribe({
            next: (value) => values[name].push(value),
            error: (error) => errors[name].push(error),
        });
    });
    await tick();
    wire.send('devices', { code: 0, data: ['device'] });
    wire.send('groups', { code: 0, data: ['group'] });
    wire.send('realtime', { code: 0, data: { temperature: 10 } });
    wire.send('realtime', { code: 0, data: { temperature: 11 } });
    await tick();
    expect(calls).toBe(1);
    expect(values.devices).toEqual([['device']]);
    expect(values.groups).toEqual([['group']]);
    expect(values.realtime).toEqual([{ temperature: 10 }, { temperature: 11 }]);
    expect(await streams[0].first()).toEqual(['device']);
    expect(await streams[2].first()).toEqual({ temperature: 11 });
    wire.send('groups', { code: 11007, message: 'group access revoked' });
    wire.send('realtime', { code: 0, data: { temperature: 12 } });
    await tick();
    expect(errors.groups[0]?.message).toBe('group access revoked');
    expect(errors.devices).toEqual([]);
    expect(errors.realtime).toEqual([]);
    await expect(streams[1].first()).rejects.toThrow('group access revoked');
    expect(values.realtime.at(-1)).toEqual({ temperature: 12 });
    wire.send('groups', { code: 0, data: ['restored-group'] });
    await tick();
    expect(await streams[1].first()).toEqual(['restored-group']);
    releases[0]();
    releases[1]();
    expect(wire.cancelled()).toBe(false);
    releases[2]();
    await tick();
    expect(wire.cancelled()).toBe(true);
    expect(calls).toBe(1);
});

test('entity deltas merge into the page value, keep untouched rows and leave the shared user channel alone', async () => {
    const wire = connection();
    let calls = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async () => {
            calls++;
            return wire.response;
        }) as typeof fetch,
    });
    type Row = { id: string; online: boolean };
    type Page = { list: Row[]; total: number; page: number };
    const users: unknown[] = [],
        pages: Page[] = [],
        deltas: unknown[] = [],
        merged: Page[] = [],
        errors: Error[] = [];
    const releaseUser = subscriptions
        .createShared('user')
        .subscribe({ next: (value) => users.push(value), error: (error) => errors.push(error) });
    const devices = subscriptions.create<Page>('/v1/devices/events', 'devices');
    const releasePlain = devices.subscribe({
        next: (value) => pages.push(value),
        error: (error) => errors.push(error),
    });
    const releaseDelta = devices.subscribe({
        next: (value) => merged.push(value),
        delta: (delta, value) => {
            deltas.push(delta);
            merged.push(value);
        },
        error: (error) => errors.push(error),
    });
    await tick();
    wire.send('user', { code: 0, data: { id: 'user' } });
    wire.send('devices', {
        code: 0,
        data: {
            list: [
                { id: 'a', online: false },
                { id: 'b', online: false },
                { id: 'c', online: false },
            ],
            total: 30,
            page: 1,
        },
    });
    wire.send('devices', {
        code: 0,
        message: 'ok',
        delta: {
            upsert: [
                { id: 'b', online: true },
                { id: 'unknown', online: true },
            ],
            remove: [],
        },
    });
    wire.send('devices', {
        code: 0,
        message: 'ok',
        delta: { upsert: [], remove: ['c', 'missing'] },
    });
    wire.send('devices', {
        code: 0,
        message: 'ok',
        delta: { upsert: [{ id: 'unknown', online: false }], remove: ['missing'] },
    });
    await tick();
    expect(calls).toBe(1);
    expect(pages).toHaveLength(3);
    const [initial, updated, removed] = pages;
    expect(updated.list.map((row) => row.online)).toEqual([false, true, false]);
    expect(updated.list[0]).toBe(initial.list[0]);
    expect(updated.list[2]).toBe(initial.list[2]);
    expect(updated.total).toBe(30);
    expect(removed).toEqual({
        list: [
            { id: 'a', online: false },
            { id: 'b', online: true },
        ],
        total: 29,
        page: 1,
    });
    expect(removed.list[1]).toBe(updated.list[1]);
    expect(deltas).toEqual([
        {
            upsert: [
                { id: 'b', online: true },
                { id: 'unknown', online: true },
            ],
            remove: [],
        },
        { upsert: [], remove: ['c', 'missing'] },
    ]);
    expect(merged).toEqual(pages);
    expect(await devices.first()).toBe(removed);
    expect(users).toEqual([{ id: 'user' }]);
    wire.send('devices', {
        code: 0,
        data: { list: [{ id: 'd', online: true }], total: 1, page: 1 },
    });
    await tick();
    expect(pages.at(-1)).toEqual({ list: [{ id: 'd', online: true }], total: 1, page: 1 });
    expect(merged.at(-1)).toBe(pages.at(-1));
    expect(errors).toEqual([]);
    releasePlain();
    releaseDelta();
    releaseUser();
    await tick();
    expect(wire.cancelled()).toBe(true);
});

test('device snapshot survives the gap between a one-shot query and the live observer', async () => {
    const wire = connection();
    let calls = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async () => {
            ++calls;
            return wire.response;
        }) as typeof fetch,
    });
    const target = { path: '/v1/devices/events' };
    const errors: Error[] = [];
    const keepPage = subscriptions.create(target, 'groups').subscribe({
        next: () => {},
        error: (error) => errors.push(error),
    });
    const realtime = subscriptions.create(target, 'realtime');
    const first = realtime.first(undefined, { fresh: true });
    await tick();
    const initial = {
        list: [
            { id: 'a', value: 1 },
            { id: 'b', value: 2 },
        ],
        total: 2,
    };
    wire.send('realtime', { code: 0, data: initial });
    expect(await first).toEqual(initial);
    await tick();
    wire.send('realtime', { code: 0, delta: { upsert: [{ id: 'b', value: 3 }], remove: [] } });
    await tick();
    const values: unknown[] = [];
    const release = realtime.subscribe({
        next: (value) => values.push(value),
        error: (error) => errors.push(error),
    });
    wire.send('realtime', { code: 0, delta: { upsert: [], remove: ['a'] } });
    await tick();
    expect(errors).toEqual([]);
    expect(values).toEqual([
        {
            list: [
                { id: 'a', value: 1 },
                { id: 'b', value: 3 },
            ],
            total: 2,
        },
        { list: [{ id: 'b', value: 3 }], total: 1 },
    ]);
    expect(calls).toBe(1);
    release();
    keepPage();
    await tick();
    expect(wire.cancelled()).toBe(true);
});

test('a delta without a base snapshot rejects only its channel, while a malformed delta ends the source', async () => {
    const wires = [connection(), connection()];
    let calls = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async () => wires[calls++].response) as typeof fetch,
    });
    const errors: Record<string, Error[]> = { devices: [], realtime: [] };
    const values: Record<string, unknown[]> = { devices: [], realtime: [] };
    const releases = ['devices', 'realtime'].map((name) =>
        subscriptions.create('/v1/devices/events', name).subscribe({
            next: (value) => values[name].push(value),
            error: (error) => errors[name].push(error),
        })
    );
    await tick();
    wires[0].send('realtime', { code: 0, data: { list: [{ id: 'a' }], total: 1 } });
    wires[0].send('devices', {
        code: 0,
        message: 'ok',
        delta: { upsert: [{ id: 'a' }], remove: [] },
    });
    await tick();
    expect(errors.devices.map((error) => error.message)).toEqual(['实时增量缺少基准快照']);
    expect(errors.realtime).toEqual([]);
    wires[0].send('devices', { code: 0, data: { list: [{ id: 'a' }], total: 1 } });
    wires[0].send('realtime', {
        code: 0,
        message: 'ok',
        delta: { upsert: [{ id: 'a' }], remove: [7] },
    });
    await tick();
    expect(values.devices).toEqual([{ list: [{ id: 'a' }], total: 1 }]);
    expect(errors.realtime.map((error) => error.message)).toEqual(['实时增量格式无效']);
    expect(errors.devices.map((error) => error.message)).toEqual([
        '实时增量缺少基准快照',
        '实时增量格式无效',
    ]);
    expect(calls).toBe(1);
    releases.forEach((release) => {
        release();
    });
});

test('link list and selected debug packets share one wire and isolate packet updates', async () => {
    const previousStorage = Object.getOwnPropertyDescriptor(globalThis, 'sessionStorage');
    Object.defineProperty(globalThis, 'sessionStorage', {
        configurable: true,
        value: {
            getItem: () => null,
            setItem: () => {},
            removeItem: () => {},
        },
    });
    const session = useAuthStore.getState();
    const wire = connection();
    const requests: string[] = [];
    const fetch = spyOn(globalThis, 'fetch').mockImplementation(async (url) => {
        requests.push(String(url));
        return wire.response;
    });
    const releases: Array<() => void> = [];
    try {
        useAuthStore.getState().setAuth('link-token', 'refresh', {
            id: 'user',
            username: 'tester',
            status: 'enabled',
            roles: [],
            permissions: [],
        });
        const id = '00000000-0000-7000-8000-000000000123';
        const query = { page: 1, pageSize: 10, keyword: 'A&B' };
        const links: unknown[] = [],
            packets: unknown[] = [],
            errors: Error[] = [];
        releases.push(
            getLinks(query).subscribe({
                next: (value) => links.push(value),
                error: (error) => errors.push(error),
            })
        );
        releases.push(
            getDebugPackets(id).subscribe({
                next: (value) => packets.push(value),
                error: (error) => errors.push(error),
            })
        );
        await tick();
        expect(requests).toHaveLength(1);
        expect(requests[0]).toContain('/v1/links/events?');
        expect(requests[0]).toContain(`debugLinkId=${id}`);
        expect(requests[0]).toContain('keyword=A%26B');
        wire.send('links', { code: 0, data: { list: [{ id }], total: 1 } });
        wire.send('packets', { code: 0, data: [] });
        wire.send('packets', { code: 0, data: [{ id: 'acquisition' }] });
        await tick();
        expect(links).toHaveLength(1);
        expect(packets).toEqual([[], [{ id: 'acquisition' }]]);
        releases.pop()?.();
        expect(wire.cancelled()).toBe(false);
        releases.pop()?.();
        await tick();
        expect(wire.cancelled()).toBe(true);
        expect(errors).toEqual([]);
    } finally {
        releases.forEach((release) => {
            release();
        });
        await tick();
        fetch.mockRestore();
        useAuthStore.setState(session);
        if (previousStorage) Object.defineProperty(globalThis, 'sessionStorage', previousStorage);
        else Reflect.deleteProperty(globalThis, 'sessionStorage');
    }
});

test('device page API channels share one wire including debug packets and 256 command results', async () => {
    const previousStorage = Object.getOwnPropertyDescriptor(globalThis, 'sessionStorage');
    Object.defineProperty(globalThis, 'sessionStorage', {
        configurable: true,
        value: {
            getItem: () => null,
            setItem: () => {},
            removeItem: () => {},
        },
    });
    const session = useAuthStore.getState();
    const wire = connection();
    const requests: string[] = [];
    const fetch = spyOn(globalThis, 'fetch').mockImplementation(async (url) => {
        requests.push(String(url));
        return wire.response;
    });
    const releases: Array<() => void> = [];
    try {
        useAuthStore.getState().setAuth('device-token', 'refresh', {
            id: 'user',
            username: 'tester',
            status: 'enabled',
            roles: [],
            permissions: [],
        });
        const id = '00000000-0000-7000-8000-000000000123';
        const commandIds = Array.from({ length: 256 }, () => crypto.randomUUID());
        const commands: unknown[] = [];
        const links: unknown[] = [],
            packets: unknown[] = [],
            errors: Error[] = [];
        releases.push(
            getDeviceList().subscribe({
                next: (value) => links.push(value),
                error: (error) => errors.push(error),
            })
        );
        releases.push(
            getDevicePackets(id).subscribe({
                next: (value) => packets.push(value),
                error: (error) => errors.push(error),
            })
        );
        releases.push(
            getDeviceRealtimeSnapshot().subscribe({
                next: () => {},
                error: (error) => errors.push(error),
            })
        );
        releases.push(
            getDeviceGroupsWithCount().subscribe({
                next: () => {},
                error: (error) => errors.push(error),
            })
        );
        releases.push(
            getDeviceCommandStatuses(commandIds).subscribe({
                next: (value) => commands.push(value),
                error: (error) => errors.push(error),
            })
        );
        await tick();
        expect(requests).toHaveLength(1);
        expect(requests[0]).toContain('/v1/devices/events?');
        expect(requests[0]).toContain(`debugDeviceId=${id}`);
        expect(
            new URL(requests[0], 'http://localhost').searchParams.get('commandIds')?.split(',')
        ).toHaveLength(256);
        wire.send('devices', { code: 0, data: { list: [{ id }], total: 1 } });
        wire.send('commands', { code: 0, data: { complete: false, statuses: [] } });
        wire.send('commands', { code: 0, data: { complete: true, statuses: [] } });
        wire.send('packets', { code: 0, data: [] });
        wire.send('packets', { code: 0, data: [{ id: 'acquisition' }] });
        await tick();
        expect(commands).toHaveLength(2);
        expect(links).toHaveLength(1);
        expect(packets).toEqual([[], [{ id: 'acquisition' }]]);
        releases.pop()?.();
        expect(wire.cancelled()).toBe(false);
        releases.forEach((release) => {
            release();
        });
        await tick();
        expect(wire.cancelled()).toBe(true);
        expect(errors).toEqual([]);
    } finally {
        releases.forEach((release) => {
            release();
        });
        await tick();
        fetch.mockRestore();
        useAuthStore.setState(session);
        if (previousStorage) Object.defineProperty(globalThis, 'sessionStorage', previousStorage);
        else Reflect.deleteProperty(globalThis, 'sessionStorage');
    }
});

test('shared user information observes the page connection without a fallback after leaving', async () => {
    const requests: string[] = [];
    const wires: ReturnType<typeof connection>[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url, init) => {
            if (wires.length) expect(wires.at(-1)?.cancelled()).toBe(true);
            const path = String(url);
            expect(new Headers(init?.headers).get('X-SSE-User')).toBe('1');
            requests.push(path);
            const wire = connection();
            wires.push(wire);
            return wire.response;
        }) as typeof fetch,
    });
    const users: unknown[] = [],
        pages: unknown[] = [],
        errors: Error[] = [];
    const userStream = subscriptions.createShared('user');
    const user = userStream.subscribe({
        next: (value) => users.push(value),
        error: (error) => errors.push(error),
    });
    const page = subscriptions
        .create('/v1/devices/events', 'devices')
        .subscribe({ next: (value) => pages.push(value), error: (error) => errors.push(error) });
    await tick();
    expect(requests).toEqual(['/v1/devices/events']);
    wires[0].send('devices', { code: 0, data: ['device'] });
    wires[0].send('user', { code: 0, data: { id: 'user', nickname: 'first' } });
    await tick();
    expect(users).toEqual([{ id: 'user', nickname: 'first' }]);
    expect(pages).toEqual([['device']]);
    expect(await userStream.first()).toEqual(users[0]);
    await tick();
    expect(requests).toHaveLength(1);
    page();
    await tick();
    await tick();
    expect(requests).toEqual(['/v1/devices/events']);
    expect(wires[0].cancelled()).toBe(true);
    user();
    await tick();
    expect(requests).toHaveLength(1);
    expect(errors).toEqual([]);
});

test('a replacement waits until the cancelled response reader has finished releasing', async () => {
    let finishCancellation!: () => void;
    const cancelled = new Promise<void>((resolve) => {
        finishCancellation = resolve;
    });
    const calls: string[] = [];
    const firstResponse = new Response(
        new ReadableStream<Uint8Array>({
            cancel: () => cancelled,
        }),
        { headers: { 'Content-Type': 'text/event-stream' } }
    );
    const replacement = connection();
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url) => {
            calls.push(String(url));
            return calls.length === 1 ? firstResponse : replacement.response;
        }) as typeof fetch,
    });
    const observer = { next: () => {}, error: () => {} };
    const leave = subscriptions.create('/v1/links/events', 'snapshot').subscribe(observer);
    await tick();
    leave();
    const release = subscriptions
        .create(queryUrl('/v1/links/events', { debugLinkId: 'link' }), 'snapshot')
        .subscribe(observer);
    await tick();
    expect(calls).toEqual(['/v1/links/events']);
    finishCancellation();
    await tick();
    expect(calls).toEqual(['/v1/links/events', '/v1/links/events?debugLinkId=link']);
    release();
    await tick();
    expect(replacement.cancelled()).toBe(true);
});

test('page transitions cancel the previous wire without opening an intermediate user connection', async () => {
    const requests: string[] = [],
        wires: ReturnType<typeof connection>[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url) => {
            requests.push(String(url));
            const wire = connection();
            wires.push(wire);
            return wire.response;
        }) as typeof fetch,
    });
    const user = subscriptions.createShared('user').subscribe({ next: () => {}, error: () => {} });
    await tick();
    expect(requests).toEqual([]);
    const first = subscriptions
        .create('/v1/alerts/events', 'records')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    expect(wires[0].cancelled()).toBe(false);
    first();
    const second = subscriptions
        .create('/v1/links/events', 'links')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    expect(requests).toEqual(['/v1/alerts/events', '/v1/links/events']);
    expect(wires[0].cancelled()).toBe(true);
    user();
    await tick();
    expect(wires[1].cancelled()).toBe(false);
    second();
    await tick();
    expect(wires[1].cancelled()).toBe(true);
    expect(requests).toHaveLength(2);
});

test('a denied page does not turn its permission error into a user-profile failure', async () => {
    const requests: string[] = [],
        wires: ReturnType<typeof connection>[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url) => {
            requests.push(String(url));
            const wire = connection();
            wires.push(wire);
            return wire.response;
        }) as typeof fetch,
    });
    const userErrors: Error[] = [],
        pageErrors: Error[] = [],
        users: unknown[] = [];
    const user = subscriptions.createShared('user').subscribe({
        next: (value) => users.push(value),
        error: (error) => userErrors.push(error),
    });
    const page = subscriptions
        .create('/v1/edge-nodes/events', 'snapshot')
        .subscribe({ next: () => {}, error: (error) => pageErrors.push(error) });
    await tick();
    wires[0].send('snapshot', { code: 11007, message: 'page denied' });
    await tick();
    await tick();
    expect(requests).toEqual(['/v1/edge-nodes/events']);
    expect(wires[0].cancelled()).toBe(true);
    expect(pageErrors[0]?.message).toBe('page denied');
    expect(userErrors).toEqual([]);
    expect(users).toEqual([]);
    user();
    page();
    await tick();
});

test('shared user snapshots clear on token refresh and never leak across account replacement', async () => {
    let session = { token: 'old', userId: 'first' };
    const wires: ReturnType<typeof connection>[] = [],
        tokens: string[] = [];
    const subscriptions = sseRegistry({
        session: () => session,
        refresh: async () => false,
        fetch: (async (_url, init) => {
            tokens.push(new Headers(init?.headers).get('Authorization') ?? '');
            const wire = connection();
            wires.push(wire);
            return wire.response;
        }) as typeof fetch,
    });
    const users: unknown[] = [],
        errors: Error[] = [];
    const shared = subscriptions.createShared('user');
    const firstUser = shared.subscribe({
        next: (value) => users.push(value),
        error: (error) => errors.push(error),
    });
    const firstPage = subscriptions
        .create('/v1/devices/events', 'devices')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    wires[0].send('user', { code: 0, data: { id: 'first', nickname: 'before' } });
    await tick();
    session = { ...session, token: 'fresh' };
    subscriptions.sessionChanged();
    await tick();
    expect(wires[0].cancelled()).toBe(true);
    wires[1].send('user', { code: 0, data: { id: 'first', nickname: 'after' } });
    await tick();
    expect(users).toEqual([
        { id: 'first', nickname: 'before' },
        { id: 'first', nickname: 'after' },
    ]);
    expect(tokens).toEqual(['Bearer old', 'Bearer fresh']);
    session = { token: 'second-token', userId: 'second' };
    subscriptions.sessionChanged();
    await tick();
    expect(wires[1].cancelled()).toBe(true);
    expect(errors).toHaveLength(1);
    const replacement: unknown[] = [];
    const secondUser = shared.subscribe({
        next: (value) => replacement.push(value),
        error: () => {},
    });
    const secondPage = subscriptions
        .create('/v1/devices/events', 'devices')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    expect(replacement).toEqual([]);
    wires[2].send('user', { code: 0, data: { id: 'second' } });
    await tick();
    expect(replacement).toEqual([{ id: 'second' }]);
    expect(users).toHaveLength(2);
    firstUser();
    firstPage();
    secondUser();
    secondPage();
    await tick();
    expect(wires[2].cancelled()).toBe(true);
});

test('API-prefixed paths can share the user channel without changing their URLs', async () => {
    const wire = connection();
    const urls: string[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url) => {
            urls.push(String(url));
            return wire.response;
        }) as typeof fetch,
    });
    const errors: Error[] = [],
        values: unknown[] = [];
    const user = subscriptions
        .createShared('user')
        .subscribe({ next: () => {}, error: (error) => errors.push(error) });
    const page = subscriptions
        .create('/v1/example/events', 'snapshot')
        .subscribe({ next: (value) => values.push(value), error: (error) => errors.push(error) });
    await tick();
    expect(urls).toEqual(['/v1/example/events']);
    wire.send('snapshot', { code: 0, data: [] });
    wire.send('user', { code: 0, data: { id: 'user' } });
    await tick();
    expect(values).toEqual([[]]);
    expect(errors).toEqual([]);
    user();
    page();
    await tick();
    expect(wire.cancelled()).toBe(true);
});

test('manual retry after exhaustion restores the existing live observer beyond the first snapshot', async () => {
    let online = false,
        calls = 0;
    const wire = connection();
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        retryDelay: async () => {},
        fetch: (async () => {
            calls++;
            if (!online) throw new TypeError('offline');
            return wire.response;
        }) as typeof fetch,
    });
    const values: unknown[] = [],
        errors: Error[] = [];
    const stream = subscriptions.create('/v1/devices/events', 'devices');
    const release = stream.subscribe({
        next: (value) => values.push(value),
        error: (error) => errors.push(error),
    });
    try {
        await tick();
        expect(calls).toBe(9);
        expect(errors).toHaveLength(1);
        online = true;
        const restored = stream.first(undefined, { fresh: true });
        await tick();
        wire.send('devices', { code: 0, data: ['restored'] });
        expect(await restored).toEqual(['restored']);
        await tick();
        expect(wire.cancelled()).toBe(false);
        wire.send('devices', { code: 0, data: ['later update'] });
        await tick();
        expect(values).toEqual([['restored'], ['later update']]);
        expect(calls).toBe(10);
    } finally {
        release();
        await tick();
    }
    expect(wire.cancelled()).toBe(true);
});

test('a late query reader reuses a healthy channel snapshot without reconnecting', async () => {
    const wires: ReturnType<typeof connection>[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async () => {
            const wire = connection();
            wires.push(wire);
            return wire.response;
        }) as typeof fetch,
    });
    const list = subscriptions.create('/v1/devices/events', 'devices');
    const metrics = subscriptions.create('/v1/devices/events', 'realtime');
    const release = list.subscribe({ next: () => {}, error: () => {} });
    try {
        await tick();
        wires[0].send('devices', { code: 0, data: [] });
        wires[0].send('realtime', { code: 0, data: ['current'] });
        await tick();
        const result = metrics.first(AbortSignal.timeout(100), { fresh: true });
        await tick();
        expect(wires).toHaveLength(1);
        expect(await result).toEqual(['current']);
        expect(wires[0].cancelled()).toBe(false);
    } finally {
        release();
        await tick();
    }
});

test('edge page shares inventory, detail, logs and VPN with isolated named events', async () => {
    const previousStorage = Object.getOwnPropertyDescriptor(globalThis, 'sessionStorage');
    Object.defineProperty(globalThis, 'sessionStorage', {
        configurable: true,
        value: {
            getItem: () => null,
            setItem: () => {},
            removeItem: () => {},
        },
    });
    const session = useAuthStore.getState(),
        wire = connection();
    const sessionResponse = new Response(wire.response.body, {
        headers: { 'Content-Type': 'text/event-stream', 'X-SSE-Session': 'edge-sess' },
    });
    const requests: string[] = [],
        putBodies: unknown[] = [],
        errors: Error[] = [],
        nodes: unknown[] = [],
        logs: unknown[] = [];
    const fetch = spyOn(globalThis, 'fetch').mockImplementation(async (url, init) => {
        if ((init?.method ?? 'GET') === 'PUT') {
            putBodies.push(typeof init?.body === 'string' ? JSON.parse(init.body) : undefined);
            return new Response(JSON.stringify({ code: 0, message: 'ok' }), { status: 200 });
        }
        requests.push(String(url));
        return sessionResponse;
    });
    const releases: Array<() => void> = [];
    try {
        useAuthStore.getState().setAuth('edge-token', 'refresh', {
            id: 'user',
            username: 'tester',
            status: 'enabled',
            roles: [],
            permissions: [],
        });
        const nodeId = crypto.randomUUID();
        const error = (value: Error) => errors.push(value);
        releases.push(getEdgeInventory().subscribe({ next: (value) => nodes.push(value), error }));
        releases.push(observeEdgeDetail(nodeId).subscribe({ next: () => {}, error }));
        releases.push(
            getLogs(nodeId, { limit: 48 }).subscribe({ next: (value) => logs.push(value), error })
        );
        releases.push(getEdgeVpnState(nodeId).subscribe({ next: () => {}, error }));
        await tick();
        expect(requests).toHaveLength(1);
        expect(requests[0]).toContain('/v1/edge-nodes/events?');
        expect(requests[0]).toContain(`nodeId=${nodeId}`);
        wire.send('nodes', {
            code: 0,
            data: Array.from({ length: 201 }, (_, id) => ({ id: String(id), name: 'node' })),
        });
        wire.send('detail', { code: 0, data: { id: nodeId } });
        wire.send('vpn', { code: 0, data: { peers: [], routes: [] } });
        wire.send('logs', { code: 0, data: { lines: ['first'] } });
        wire.send('logs', { code: 0, data: { lines: ['later'] } });
        wire.send('nodes', {
            code: 0,
            message: 'ok',
            delta: { upsert: [{ id: '7', name: 'renamed' }], remove: ['200'] },
        });
        await tick();
        expect(nodes).toHaveLength(2);
        expect(logs).toHaveLength(2);
        const [initial, merged] = nodes as Array<Array<{ id: string; name: string }>>;
        expect(merged).toHaveLength(200);
        expect(merged[7]).toEqual({ id: '7', name: 'renamed' });
        expect(merged[6]).toBe(initial[6]);
        expect(await getEdgeInventory().first()).toBe(merged);
        releases.pop()?.();
        await tick();
        expect(wire.cancelled()).toBe(false);
        expect(putBodies).toEqual([{ limit: 48, logs: true, nodeId, vpn: null }]);
        expect(errors).toEqual([]);
    } finally {
        releases.forEach((release) => {
            release();
        });
        await tick();
        expect(wire.cancelled()).toBe(true);
        fetch.mockRestore();
        useAuthStore.setState(session);
        if (previousStorage) Object.defineProperty(globalThis, 'sessionStorage', previousStorage);
        else Reflect.deleteProperty(globalThis, 'sessionStorage');
    }
});

test('video status reads use HTTP while device changes keep one SSE', async () => {
    const { getHealth, getRecording, getDevices } = await import(
        '../../../web/pages/gb28181/gb28181.api'
    );
    const previousStorage = Object.getOwnPropertyDescriptor(globalThis, 'sessionStorage');
    Object.defineProperty(globalThis, 'sessionStorage', {
        configurable: true,
        value: {
            getItem: () => null,
            setItem: () => {},
            removeItem: () => {},
        },
    });
    const session = useAuthStore.getState(),
        wire = connection();
    const requests: Array<{ url: string; accept: string | null; method: string }> = [];
    const fetch = spyOn(globalThis, 'fetch').mockImplementation(async (url, init) => {
        const accept = new Headers(init?.headers).get('Accept');
        requests.push({ url: String(url), accept, method: init?.method ?? 'GET' });
        return accept === 'text/event-stream'
            ? wire.response
            : new Response(JSON.stringify({ code: 0, data: { recording: true, enabled: true } }), {
                  headers: { 'Content-Type': 'application/json' },
              });
    });
    let release: (() => void) | undefined;
    try {
        useAuthStore.getState().setAuth('video-token', 'refresh', {
            id: 'user',
            username: 'tester',
            status: 'enabled',
            roles: [],
            permissions: [],
        });
        const changes: unknown[] = [];
        release = getDevices().subscribe({
            next: (value) => changes.push(value),
            error: (error) => {
                throw error;
            },
        });
        expect((await getHealth()).enabled).toBe(true);
        expect((await getRecording({ streamId: 'camera/1' })).recording).toBe(true);
        await tick();
        expect(
            requests.filter((item) => item.accept === 'text/event-stream').map((item) => item.url)
        ).toEqual(['/v1/gb28181/devices/events']);
        expect(
            requests.filter((item) => item.accept !== 'text/event-stream').map((item) => item.url)
        ).toEqual(['/v1/gb28181/health', '/v1/gb28181/streams/camera%2F1/recording']);
        expect(requests.every((item) => item.method === 'GET')).toBe(true);
        wire.send('snapshot', { code: 0, data: { items: [{ id: 'camera', online: true }] } });
        await tick();
        expect(changes).toHaveLength(1);
        expect(requests).toHaveLength(3);
    } finally {
        release?.();
        await tick();
        expect(wire.cancelled()).toBe(true);
        fetch.mockRestore();
        useAuthStore.setState(session);
        if (previousStorage) Object.defineProperty(globalThis, 'sessionStorage', previousStorage);
        else Reflect.deleteProperty(globalThis, 'sessionStorage');
    }
});

test('a silent SSE has no idle timer and stays open until explicitly aborted', async () => {
    const wire = connection(),
        controller = new AbortController();
    const timer = spyOn(globalThis, 'setTimeout');
    let ended = false;
    const consumed = consumeServerSentEvents(
        wire.response.body!,
        () => {},
        controller.signal
    ).finally(() => {
        ended = true;
    });
    try {
        await Promise.resolve();
        await Promise.resolve();
        expect(timer).not.toHaveBeenCalled();
        expect(ended).toBe(false);
        expect(wire.cancelled()).toBe(false);
    } finally {
        timer.mockRestore();
        controller.abort();
        await consumed;
    }
    expect(wire.cancelled()).toBe(true);
});

for (const termination of ['close', 'error'] as const) {
    test(`upstream ${termination} reconnects once and delivers each recovery snapshot once`, async () => {
        const wires = [connection(), connection()];
        let calls = 0;
        const attempts: number[] = [];
        const subscriptions = sseRegistry({
            session: () => ({ token: 'token', userId: 'user' }),
            refresh: async () => false,
            fetch: (async () => wires[calls++].response) as typeof fetch,
            retryDelay: async (attempt) => {
                attempts.push(attempt);
            },
        });
        const values: unknown[][] = [[], []],
            errors: Error[] = [];
        const states: Array<Array<Error | null>> = [[], []];
        const stream = subscriptions.create('/v1/devices/events', 'snapshot');
        const releases = values.map((received, index) =>
            stream.subscribe({
                next: (value) => received.push(value),
                error: (error) => errors.push(error),
                connectionError: (error) => states[index].push(error),
            })
        );
        try {
            await tick();
            wires[0].send('snapshot', { code: 0, data: ['initial'] });
            await tick();
            wires[0][termination]();
            await tick();
            expect(calls).toBe(2);
            expect(attempts).toEqual([1]);
            expect(values[0]).toEqual([['initial']]);
            expect(states[0][0]).toBeNull();
            expect(states[0].at(-1)).toBeInstanceOf(Error);
            expect(states[1]).toEqual(states[0]);
            expect(errors).toEqual([]);
            wires[1].send('snapshot', { code: 0, data: ['recovered'] });
            wires[1].send('snapshot', { code: 0, data: ['later'] });
            await tick();
            expect(values[0]).toEqual([['initial'], ['recovered'], ['later']]);
            expect(values[1]).toEqual(values[0]);
            expect(errors).toEqual([]);
            expect(states[0]).toHaveLength(3);
            expect(states[0].at(-1)).toBeNull();
            expect(states[1]).toEqual(states[0]);
            expect(calls).toBe(2);
        } finally {
            releases.forEach((release) => {
                release();
            });
            await tick();
        }
        expect(wires[1].cancelled()).toBe(true);
    });
}

for (const recovery of ['automatic', 'manual-page', 'manual-shared'] as const) {
    test(`real HTTP disconnect preserves authorized commands and recovers through ${recovery}`, async () => {
        const commandId = crypto.randomUUID();
        const accepted = {
            complete: false,
            statuses: [{ command_id: commandId, status: 'accepted' }],
        };
        const requests: string[] = [];
        let response: ServerResponse | undefined,
            active = 0,
            maximumActive = 0,
            generation = 0;
        const server = createServer((request, outgoing) => {
            requests.push(request.url ?? '');
            expect(request.headers.authorization).toBe('Bearer token');
            expect(request.headers['x-sse-user']).toBe('1');
            active++;
            maximumActive = Math.max(maximumActive, active);
            outgoing.once('close', () => {
                active--;
            });
            response = outgoing;
            outgoing.writeHead(200, {
                'Content-Type': 'text/event-stream',
                'Cache-Control': 'no-cache',
            });
            outgoing.write(
                `event: devices\ndata: ${JSON.stringify({ code: 0, data: [{ id: 'device', generation }] })}\n\n`
            );
            outgoing.write(
                `event: commands\ndata: ${JSON.stringify({ code: 0, data: accepted })}\n\n`
            );
            outgoing.write(
                `event: user\ndata: ${JSON.stringify({ code: 0, data: { id: 'user', generation } })}\n\n`
            );
        });
        await new Promise<void>((resolve, reject) => {
            server.once('error', reject);
            server.listen(0, '127.0.0.1', resolve);
        });
        const address = server.address();
        if (!address || typeof address === 'string') throw new Error('SSE fixture has no address');
        const origin = `http://127.0.0.1:${address.port}`;
        let resume!: () => void, retrySignal: AbortSignal | undefined;
        const paused = new Promise<void>((resolve) => {
            resume = resolve;
        });
        const retryAborted: boolean[] = [];
        const subscriptions = sseRegistry({
            session: () => ({ token: 'token', userId: 'user' }),
            refresh: async () => {
                throw new Error('network interruption must not refresh authentication');
            },
            fetch: ((url, init) => fetch(new URL(String(url), origin), init)) as typeof fetch,
            retryDelay: async (_attempt, signal) => {
                retrySignal = signal;
                await new Promise<void>((resolve, reject) => {
                    const abort = () => {
                        retryAborted.push(true);
                        reject(signal.reason);
                    };
                    signal.addEventListener('abort', abort, { once: true });
                    void paused.then(() => {
                        signal.removeEventListener('abort', abort);
                        resolve();
                    });
                    if (signal.aborted) abort();
                });
            },
        });
        const url = queryUrl('/v1/devices/events', { commandIds: commandId });
        const devices = subscriptions.create<Array<{ id: string; generation: number }>>(
            url,
            'devices'
        );
        const commands = subscriptions.create<typeof accepted>(url, 'commands');
        const shared = subscriptions.createShared<{ id: string; generation: number }>('user');
        const values: unknown[] = [],
            commandValues: unknown[] = [],
            userValues: unknown[] = [];
        const errors: Error[] = [],
            states: Array<Error | null> = [],
            commandStates: Array<Error | null> = [],
            userStates: Array<Error | null> = [];
        let disconnected!: () => void;
        const interrupted = new Promise<void>((resolve) => {
            disconnected = resolve;
        });
        const releases: Array<() => void> = [];
        const controller = new AbortController();
        // A business error would lose the already accepted command ids; transport state must not.
        let trackedCommandIds = [commandId];
        const businessError = (error: Error) => {
            errors.push(error);
            trackedCommandIds = [];
        };
        releases.push(
            shared.subscribe({
                next: (value) => userValues.push(value),
                error: businessError,
                connectionError: (error) => userStates.push(error),
            })
        );
        releases.push(
            devices.subscribe({
                next: (value) => values.push(value),
                error: businessError,
                connectionError: (error) => {
                    states.push(error);
                    if (error) disconnected();
                },
            })
        );
        releases.push(
            commands.subscribe({
                next: (value) => commandValues.push(value),
                error: businessError,
                connectionError: (error) => commandStates.push(error),
            })
        );
        const completed = commands.filter((value) => value.complete).first(controller.signal);
        void completed.catch(() => {});
        try {
            expect(await devices.first(controller.signal)).toEqual([
                { id: 'device', generation: 0 },
            ]);
            expect(await shared.first(controller.signal)).toEqual({ id: 'user', generation: 0 });
            response?.destroy();
            await interrupted;
            expect(retrySignal?.aborted).toBe(false);
            expect(errors).toEqual([]);
            expect(trackedCommandIds).toEqual([commandId]);
            expect(values).toHaveLength(1);
            expect(commandValues).toEqual([accepted]);
            expect(await commands.first(controller.signal)).toEqual(accepted);
            const lateStates: Array<Error | null> = [],
                lateUsers: Array<Error | null> = [];
            releases.push(
                devices.subscribe({
                    next: () => {},
                    error: businessError,
                    connectionError: (error) => lateStates.push(error),
                })
            );
            releases.push(
                shared.subscribe({
                    next: () => {},
                    error: businessError,
                    connectionError: (error) => lateUsers.push(error),
                })
            );
            expect(lateStates[0]).toBe(states.at(-1));
            expect(commandStates.at(-1)).toBe(states.at(-1));
            expect(userStates.at(-1)).toBe(states.at(-1));
            expect(lateUsers[0]).toBe(states.at(-1));
            generation = 1;
            let fresh: Promise<unknown> | undefined;
            if (recovery === 'automatic') resume();
            else {
                let resolved = false;
                fresh = (recovery === 'manual-page' ? devices : shared)
                    .first(controller.signal, { fresh: true })
                    .then((value) => {
                        resolved = true;
                        return value;
                    });
                expect(resolved).toBe(false);
                expect(retrySignal?.aborted).toBe(true);
                expect(retryAborted).toEqual([true]);
            }
            if (fresh) {
                expect(await fresh).toEqual(
                    recovery === 'manual-page'
                        ? [{ id: 'device', generation: 1 }]
                        : { id: 'user', generation: 1 }
                );
            } else {
                expect(
                    await devices
                        .filter((rows) => rows[0]?.generation === 1)
                        .first(controller.signal)
                ).toEqual([{ id: 'device', generation: 1 }]);
            }
            expect(
                await shared.filter((user) => user.generation === 1).first(controller.signal)
            ).toEqual({ id: 'user', generation: 1 });
            expect(states.at(-1)).toBeNull();
            expect(commandStates.at(-1)).toBeNull();
            expect(userStates.at(-1)).toBeNull();
            expect(lateStates.at(-1)).toBeNull();
            expect(lateUsers.at(-1)).toBeNull();
            expect(values).toEqual([
                [{ id: 'device', generation: 0 }],
                [{ id: 'device', generation: 1 }],
            ]);
            expect(userValues).toEqual([
                { id: 'user', generation: 0 },
                { id: 'user', generation: 1 },
            ]);
            expect(trackedCommandIds).toEqual([commandId]);
            expect(requests).toEqual([url, url]);
            expect(maximumActive).toBe(1);
            const terminal = {
                complete: true,
                statuses: [{ command_id: commandId, status: 'succeeded' }],
            };
            response?.write(
                `event: commands\ndata: ${JSON.stringify({ code: 0, data: terminal })}\n\n`
            );
            expect(await completed).toEqual(terminal);
            expect(errors).toEqual([]);
        } finally {
            controller.abort();
            releases.forEach((release) => {
                release();
            });
            resume();
            server.closeAllConnections();
            await new Promise<void>((resolve) => server.close(() => resolve()));
        }
    }, 10000);
}

test('dynamic X-SSE-Session scope updates send one coalesced PUT with nulls without reconnecting', async () => {
    const wire = connection();
    const sessionWire = {
        response: new Response(wire.response.body, {
            headers: {
                'Content-Type': 'text/event-stream',
                'X-SSE-Session': 'sess-1',
            },
        }),
    };
    const calls: Array<{ url: string; method: string; body?: unknown }> = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url, init) => {
            const method = init?.method ?? 'GET';
            const body = typeof init?.body === 'string' ? JSON.parse(init.body) : undefined;
            calls.push({ url: String(url), method, body });
            if (method === 'PUT')
                return new Response(JSON.stringify({ code: 0, message: 'ok' }), { status: 200 });
            return sessionWire.response;
        }) as typeof fetch,
    });
    const nodeId = '00000000-0000-7000-8000-000000000001';
    const nextNodeId = '00000000-0000-7000-8000-000000000002';
    const nodes: unknown[] = [];
    const details: unknown[] = [];
    const releaseNodes = subscriptions
        .create({ path: '/v1/edge-nodes/events' }, 'nodes')
        .subscribe({ next: (v) => nodes.push(v), error: () => {} });
    await tick();
    expect(calls).toEqual([{ url: '/v1/edge-nodes/events', method: 'GET', body: undefined }]);
    wire.send('nodes', { code: 0, data: [{ id: nodeId }] });
    await tick();

    const releaseDetail1 = subscriptions
        .create({ path: '/v1/edge-nodes/events', scope: { nodeId } }, 'detail')
        .subscribe({ next: (v) => details.push(v), error: () => {} });
    const releaseLogs = subscriptions
        .create({ path: '/v1/edge-nodes/events', scope: { nodeId, logs: true, limit: 48 } }, 'logs')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    expect(calls).toHaveLength(2);
    expect(calls[1]).toEqual({
        url: '/v1/edge-nodes/events/sess-1',
        method: 'PUT',
        body: { limit: 48, logs: true, nodeId },
    });
    wire.send('detail', { code: 0, data: { id: nodeId, name: 'A' } });
    await tick();
    expect(nodes).toHaveLength(1);
    expect(details).toEqual([{ id: nodeId, name: 'A' }]);

    // Switching detail from nodeId -> nextNodeId clears stale cached snapshot and omits removed keys as null.
    releaseLogs();
    releaseDetail1();
    const detailsB: unknown[] = [];
    const releaseDetail2 = subscriptions
        .create({ path: '/v1/edge-nodes/events', scope: { nodeId: nextNodeId } }, 'detail')
        .subscribe({ next: (v) => detailsB.push(v), error: () => {} });
    await tick();
    expect(detailsB).toEqual([]);
    expect(calls).toHaveLength(3);
    expect(calls[2]).toEqual({
        url: '/v1/edge-nodes/events/sess-1',
        method: 'PUT',
        body: { limit: null, logs: null, nodeId: nextNodeId },
    });
    expect(wire.cancelled()).toBe(false);
    releaseDetail2();
    releaseNodes();
    await tick();
    expect(wire.cancelled()).toBe(true);
});

test('closing debug while its PUT is in flight clears the server scope on the same SSE', async () => {
    const path = '/v1/links/events';
    const debugLinkId = '00000000-0000-7000-8000-000000000123';
    const adding = Promise.withResolvers<ServerResponse>();
    const requests: string[] = [];
    const updates: unknown[] = [];
    let stream!: ServerResponse;
    const server = createServer((request, response) => {
        requests.push(`${request.method} ${request.url}`);
        if (request.method === 'GET') {
            stream = response;
            stream.writeHead(200, {
                'Content-Type': 'text/event-stream',
                'X-SSE-Session': 'links',
            });
            stream.write('event: links\ndata: {"code":0,"data":1}\n\n');
            return;
        }
        let body = '';
        request.setEncoding('utf8');
        request.on('data', (chunk) => {
            body += chunk;
        });
        request.on('end', () => {
            updates.push(JSON.parse(body));
            if (updates.length === 1) {
                adding.resolve(response);
                return;
            }
            response.end('{"code":0}');
            stream.write('event: links\ndata: {"code":0,"data":3}\n\n');
        });
    });
    const listening = Promise.withResolvers<void>();
    server.once('error', listening.reject);
    server.listen(0, '127.0.0.1', listening.resolve);
    await listening.promise;
    const address = server.address();
    if (!address || typeof address === 'string') throw new Error('SSE fixture has no address');
    const origin = `http://127.0.0.1:${address.port}`;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: ((url, init) => fetch(new URL(String(url), origin), init)) as typeof fetch,
    });
    const links = subscriptions.create<number>({ path, scope: { page: 1 } }, 'links');
    const packets = subscriptions.create({ path, scope: { debugLinkId } }, 'packets');
    const errors: Error[] = [];
    const received: unknown[] = [];
    const observer = {
        next: (value: unknown) => received.push(value),
        error: (error: Error) => errors.push(error),
    };
    const releaseLinks = links.subscribe({ next: () => {}, error: observer.error });
    let releaseDebug: (() => void) | undefined;
    const signal = AbortSignal.timeout(3000);
    try {
        expect(await links.first(signal)).toBe(1);
        releaseDebug = packets.subscribe(observer);
        signal.addEventListener('abort', () => adding.reject(signal.reason), { once: true });
        const pending = await adding.promise;
        releaseDebug();
        // The server can still send packets before the original PUT acknowledges.
        stream.write('event: packets\ndata: {"code":0,"data":["late"]}\n\n');
        stream.write('event: links\ndata: {"code":0,"data":2}\n\n');
        await links.filter((value) => value === 2).first(signal);
        expect(updates).toEqual([{ page: 1, debugLinkId }]);
        pending.end('{"code":0}');
        await links.filter((value) => value === 3).first(signal);
        expect(updates).toEqual([
            { page: 1, debugLinkId },
            { page: 1, debugLinkId: null },
        ]);
        expect(requests).toEqual([`GET ${path}?page=1`, `PUT ${path}/links`, `PUT ${path}/links`]);
        releaseDebug = packets.subscribe(observer);
        expect(received).toEqual([]);
        expect(errors).toEqual([]);
    } finally {
        releaseDebug?.();
        releaseLinks();
        const closed = Promise.withResolvers<void>();
        server.closeAllConnections();
        server.close((error) => (error ? closed.reject(error) : closed.resolve()));
        await closed.promise;
    }
});

for (const reopen of ['same', 'different'] as const) {
    test(`reopening a ${reopen} scope before its PUT settles only delivers its own current snapshot`, async () => {
        const path = '/v1/edge-nodes/events';
        const wire = connection();
        wire.response.headers.set('X-SSE-Session', 'edge');
        const adding = Promise.withResolvers<Response>();
        const updates: unknown[] = [];
        const values: unknown[] = [];
        const errors: Error[] = [];
        let gets = 0;
        const subscriptions = sseRegistry({
            session: () => ({ token: 'token', userId: 'user' }),
            refresh: async () => false,
            fetch: (async (_url, init) => {
                if (init?.method === 'PUT') {
                    updates.push(JSON.parse(String(init.body)));
                    if (updates.length === 1) return adding.promise;
                    return Response.json({ code: 0 });
                }
                gets++;
                return wire.response;
            }) as typeof fetch,
        });
        const observer = {
            next: (value: unknown) => values.push(value),
            error: (error: Error) => errors.push(error),
        };
        const releaseNodes = subscriptions.create({ path }, 'nodes').subscribe({
            next: () => {},
            error: observer.error,
        });
        const first = subscriptions.create({ path, scope: { nodeId: 'A' } }, 'detail');
        let release: (() => void) | undefined;
        try {
            await tick();
            release = first.subscribe(observer);
            await tick();
            expect(updates).toEqual([{ nodeId: 'A' }]);
            release();
            await tick();
            wire.send('detail', { code: 0, data: { id: 'A', name: 'initial' } });
            wire.send('detail', { code: 0, data: { id: 'A', name: 'latest' } });
            await tick();
            expect(values).toEqual([]);
            const second =
                reopen === 'same'
                    ? first
                    : subscriptions.create({ path, scope: { nodeId: 'B' } }, 'detail');
            release = second.subscribe(observer);
            await tick();
            if (reopen === 'different') {
                // An event from A in transit must not be attributed to B while B is queued.
                wire.send('detail', { code: 0, data: { id: 'A', name: 'late' } });
                await tick();
                expect(values).toEqual([]);
            }
            adding.resolve(Response.json({ code: 0 }));
            await tick();
            if (reopen === 'same') {
                // No later event: the server already sent its only snapshot for this selection.
                expect(values).toEqual([{ id: 'A', name: 'latest' }]);
                expect(updates).toEqual([{ nodeId: 'A' }]);
            } else {
                expect(updates).toEqual([{ nodeId: 'A' }, { nodeId: 'B' }]);
                wire.send('detail', { code: 0, data: { id: 'B', name: 'fresh' } });
                await tick();
                expect(values).toEqual([{ id: 'B', name: 'fresh' }]);
            }
            expect(gets).toBe(1);
            expect(wire.cancelled()).toBe(false);
            expect(errors).toEqual([]);
        } finally {
            adding.resolve(Response.json({ code: 0 }));
            release?.();
            releaseNodes();
        }
    });
}

test('a new dynamic channel with an unchanged merged query recovers a missing baseline', async () => {
    const path = '/v1/edge-nodes/events';
    const wires = [connection(), connection()];
    const requests: string[] = [];
    const errors: Error[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url, init) => {
            const wire = wires[requests.length];
            requests.push(`${init?.method ?? 'GET'} ${url}`);
            wire.response.headers.set('X-SSE-Session', 'edge');
            return wire.response;
        }) as typeof fetch,
    });
    const logs = subscriptions.create({ path, scope: { nodeId: 'A', logs: true } }, 'logs');
    const detail = subscriptions.create({ path, scope: { nodeId: 'A' } }, 'detail');
    const release = logs.subscribe({ next: () => {}, error: (error) => errors.push(error) });
    try {
        await tick();
        wires[0].send('logs', { code: 0, data: [] });
        await tick();
        const pending = detail.first(AbortSignal.timeout(1000));
        await tick();
        expect(wires[0].cancelled()).toBe(true);
        expect(requests).toEqual([
            `GET ${path}?logs=true&nodeId=A`,
            `GET ${path}?logs=true&nodeId=A`,
        ]);
        wires[1].send('detail', { code: 0, data: { id: 'A' } });
        expect(await pending).toEqual({ id: 'A' });
        expect(errors).toEqual([]);
    } finally {
        release();
    }
});

test('a failed scope PUT backs off and opens the latest selection once', async () => {
    const path = '/v1/edge-nodes/events';
    const wires = [connection(), connection()];
    wires[0].response.headers.set('X-SSE-Session', 'edge');
    const requests: string[] = [];
    const attempts: number[] = [];
    const resume = Promise.withResolvers<void>();
    const values: unknown[] = [];
    const errors: Error[] = [];
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url, init) => {
            requests.push(`${init?.method ?? 'GET'} ${url}`);
            if (init?.method === 'PUT') return Response.json({ code: 10009 }, { status: 503 });
            return wires[requests.length === 1 ? 0 : 1].response;
        }) as typeof fetch,
        retryDelay: (attempt) => {
            attempts.push(attempt);
            return resume.promise;
        },
    });
    const observer = {
        next: (value: unknown) => values.push(value),
        error: (error: Error) => errors.push(error),
    };
    const releaseNodes = subscriptions.create({ path }, 'nodes').subscribe(observer);
    let release: (() => void) | undefined;
    try {
        await tick();
        release = subscriptions
            .create({ path, scope: { nodeId: 'A' } }, 'detail')
            .subscribe(observer);
        await tick();
        expect(attempts).toEqual([1]);
        expect(requests).toEqual([`GET ${path}`, `PUT ${path}/edge`]);
        expect(wires[0].cancelled()).toBe(true);
        release();
        release = subscriptions
            .create({ path, scope: { nodeId: 'B' } }, 'detail')
            .subscribe(observer);
        await tick();
        resume.resolve();
        await tick();
        expect(requests).toEqual([`GET ${path}`, `PUT ${path}/edge`, `GET ${path}?nodeId=B`]);
        wires[1].send('detail', { code: 0, data: { id: 'B' } });
        await tick();
        expect(values).toEqual([{ id: 'B' }]);
        expect(errors).toEqual([]);
    } finally {
        resume.resolve();
        release?.();
        releaseNodes();
    }
});

for (const status of [200, 401, 404, 503]) {
    test(`a late ${status} scope response cannot block or change the replacement SSE`, async () => {
        const path = '/v1/links/events';
        const debugLinkId = '00000000-0000-7000-8000-000000000123';
        const wires = [connection(), connection()];
        const pending = Promise.withResolvers<Response>();
        const gets: string[] = [];
        const puts: unknown[] = [];
        let refreshes = 0;
        const subscriptions = sseRegistry({
            session: () => ({ token: 'token', userId: 'user' }),
            refresh: async () => {
                refreshes++;
                return false;
            },
            fetch: (async (url, init) => {
                if (init?.method === 'PUT') {
                    puts.push([String(url), JSON.parse(String(init.body))]);
                    // Deliver even after cancellation to exercise a response already in transit.
                    if (puts.length === 1) return pending.promise;
                    return Response.json({ code: 0 });
                }
                const wire = wires[gets.length];
                gets.push(String(url));
                wire.response.headers.set('X-SSE-Session', `session-${gets.length}`);
                return wire.response;
            }) as typeof fetch,
            retryDelay: async () => {},
        });
        const errors: Error[] = [];
        const observer = { next: () => {}, error: (error: Error) => errors.push(error) };
        const packets = subscriptions.create({ path, scope: { debugLinkId } }, 'packets');
        const releaseLinks = subscriptions.create({ path }, 'links').subscribe(observer);
        let releaseDebug: (() => void) | undefined;
        try {
            await tick();
            releaseDebug = packets.subscribe(observer);
            await tick();
            expect(puts).toEqual([[`${path}/session-1`, { debugLinkId }]]);
            wires[0].error();
            await tick();
            expect(gets).toEqual([path, `${path}?debugLinkId=${debugLinkId}`]);
            releaseDebug();
            await tick();
            expect(puts[1]).toEqual([`${path}/session-2`, { debugLinkId: null }]);
            pending.resolve(Response.json({ code: 0 }, { status }));
            await tick();
            releaseDebug = packets.subscribe(observer);
            await tick();
            expect(puts).toEqual([
                [`${path}/session-1`, { debugLinkId }],
                [`${path}/session-2`, { debugLinkId: null }],
                [`${path}/session-2`, { debugLinkId }],
            ]);
            expect(gets).toHaveLength(2);
            expect(wires[1].cancelled()).toBe(false);
            expect(refreshes).toBe(0);
            expect(errors).toEqual([]);
        } finally {
            releaseDebug?.();
            releaseLinks();
        }
    });
}

test('missing X-SSE-Session or 404 PUT falls back to reconnecting with merged GET URL', async () => {
    const wires = [connection(), connection()];
    const calls: Array<{ url: string; method: string }> = [];
    let getCount = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url, init) => {
            const method = init?.method ?? 'GET';
            calls.push({ url: String(url), method });
            if (method === 'PUT')
                return new Response(JSON.stringify({ code: 10002, message: 'gone' }), {
                    status: 404,
                });
            const current = getCount++;
            return new Response(wires[current].response.body, {
                headers: {
                    'Content-Type': 'text/event-stream',
                    'X-SSE-Session': `sess-${current}`,
                },
            });
        }) as typeof fetch,
    });
    const nodeId = '00000000-0000-7000-8000-000000000003';
    const releaseNodes = subscriptions
        .create({ path: '/v1/edge-nodes/events' }, 'nodes')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    const releaseDetail = subscriptions
        .create({ path: '/v1/edge-nodes/events', scope: { nodeId } }, 'detail')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    expect(calls).toEqual([
        { url: '/v1/edge-nodes/events', method: 'GET' },
        { url: '/v1/edge-nodes/events/sess-0', method: 'PUT' },
        { url: `/v1/edge-nodes/events?nodeId=${nodeId}`, method: 'GET' },
    ]);
    releaseDetail();
    releaseNodes();
    await tick();
});

test('missing X-SSE-Session header falls back cleanly to merged GET reconnect', async () => {
    const wires = [connection(), connection()];
    const calls: Array<{ url: string; method: string }> = [];
    let getCount = 0;
    const subscriptions = sseRegistry({
        session: () => ({ token: 'token', userId: 'user' }),
        refresh: async () => false,
        fetch: (async (url, init) => {
            const method = init?.method ?? 'GET';
            calls.push({ url: String(url), method });
            return wires[getCount++].response;
        }) as typeof fetch,
    });
    const nodeId = '00000000-0000-7000-8000-000000000004';
    const releaseNodes = subscriptions
        .create({ path: '/v1/edge-nodes/events' }, 'nodes')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    const releaseDetail = subscriptions
        .create({ path: '/v1/edge-nodes/events', scope: { nodeId } }, 'detail')
        .subscribe({ next: () => {}, error: () => {} });
    await tick();
    expect(calls).toEqual([
        { url: '/v1/edge-nodes/events', method: 'GET' },
        { url: `/v1/edge-nodes/events?nodeId=${nodeId}`, method: 'GET' },
    ]);
    expect(wires[0].cancelled()).toBe(true);
    releaseDetail();
    releaseNodes();
    await tick();
});
