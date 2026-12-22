import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer, type Server, type Socket } from 'node:net';

const probe = Bun.argv[2];
assert.ok(probe, 'modbus_service_probe path is required');

const deviceA = '10000000-0000-4000-8000-000000000001';
const encode = new TextEncoder();
const streamPayload = (event: string, payload: unknown) =>
    encode.encode(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`);

let realtimeStream: ReadableStreamDefaultController<Uint8Array> | null = null;
let initialSnapshotGate: Promise<void> | undefined;
let platformUnavailable = false;
let expireNextDevices = false;
let revokeSession = false;
let largeCatalog = false;
let loginCalls = 0;
let refreshCalls = 0;
let logoutCalls = 0;
let currentAccess = 'acc-1';
let currentRefresh = 'ref-1';

const platform = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    idleTimeout: 0,
    async fetch(request) {
        const url = new URL(request.url);
        if (platformUnavailable) {
            return Response.json(
                { code: 50000, message: 'temporarily unavailable' },
                { status: 503 }
            );
        }
        if (url.pathname === '/v1/auth/login') {
            loginCalls++;
            const body = (await request.json()) as { username: string; password: string };
            if (body.username !== 'admin' || body.password !== 'secret-pass') {
                return Response.json(
                    { code: 11001, message: 'invalid credentials' },
                    { status: 401 }
                );
            }
            revokeSession = false;
            currentAccess = `acc-login-${loginCalls}`;
            currentRefresh = `ref-login-${loginCalls}`;
            return Response.json({
                code: 0,
                data: { token: currentAccess, refresh_token: currentRefresh },
            });
        }
        if (url.pathname === '/v1/auth/refresh') {
            refreshCalls++;
            if (revokeSession) {
                return Response.json({ code: 11006, message: 'session revoked' }, { status: 401 });
            }
            const body = (await request.json()) as { refresh_token: string };
            if (body.refresh_token !== currentRefresh) {
                return Response.json(
                    { code: 11006, message: 'stale refresh token' },
                    { status: 401 }
                );
            }
            currentAccess = `acc-ref-${refreshCalls}`;
            currentRefresh = `ref-ref-${refreshCalls}`;
            return Response.json({
                code: 0,
                data: { token: currentAccess, refresh_token: currentRefresh },
            });
        }

        const auth = request.headers.get('authorization');
        if (revokeSession || auth !== `Bearer ${currentAccess}`) {
            return Response.json({ code: 11005, message: 'token expired' }, { status: 401 });
        }

        if (url.pathname === '/v1/auth/logout') {
            logoutCalls++;
            revokeSession = true;
            return Response.json({ code: 0, message: 'ok', data: null });
        }

        if (url.pathname === '/v1/modbus-server/devices') {
            if (expireNextDevices) {
                expireNextDevices = false;
                return Response.json({ code: 11005, message: 'token expired' }, { status: 401 });
            }
            if (largeCatalog) {
                // Build a >1.6 MiB device catalog to verify MaxHttpMessageBytes (8 MiB) end-to-end.
                const pad = 'X'.repeat(512);
                const list = Array.from({ length: 2800 }, (_, i) => ({
                    id: `10000000-0000-4000-8000-${String(i + 1).padStart(12, '0')}`,
                    name: `LargeDevice-${i}-${pad}`,
                    device_code: `LD-${i}`,
                }));
                return Response.json({ code: 0, data: list });
            }
            return Response.json({
                code: 0,
                data: [{ id: deviceA, name: 'Pump A', device_code: 'PUMP-A' }],
            });
        }
        if (url.pathname === `/v1/modbus-server/devices/${deviceA}/points`) {
            return Response.json({
                code: 0,
                data: [
                    {
                        id: 'setpoint',
                        name: 'Setpoint',
                        unit: 'V',
                        dataType: 'UINT16',
                        readable: true,
                        operations: [{ id: '', name: 'Write' }],
                    },
                ],
            });
        }
        if (url.pathname === '/v1/modbus-server/events') {
            return new Response(
                new ReadableStream<Uint8Array>({
                    async start(controller) {
                        realtimeStream = controller;
                        if (initialSnapshotGate) {
                            await initialSnapshotGate;
                        }
                        controller.enqueue(
                            streamPayload('realtime', {
                                code: 0,
                                data: {
                                    list: [
                                        {
                                            id: deviceA,
                                            connected: true,
                                            runtimeState: 'online',
                                            can_command: true,
                                            elements: [
                                                {
                                                    id: 'setpoint',
                                                    value: '77',
                                                    visible: true,
                                                    quality: 'good',
                                                },
                                            ],
                                        },
                                    ],
                                },
                            })
                        );
                    },
                }),
                { headers: { 'content-type': 'text/event-stream' } }
            );
        }
        return Response.json({ code: 404, message: 'not found' }, { status: 404 });
    },
});

async function reservePort() {
    const srv = createServer();
    srv.listen(0, '127.0.0.1');
    await once(srv, 'listening');
    const addr = srv.address();
    assert.ok(addr && typeof addr !== 'string');
    const port = addr.port;
    await new Promise<void>((resolve, reject) =>
        srv.close((err) => (err ? reject(err) : resolve()))
    );
    return port;
}

async function exchangeTcp(port: number, pdu: number[], unit = 1): Promise<number[]> {
    const client: Socket = connect({ host: '127.0.0.1', port });
    await once(client, 'connect');
    try {
        const frame = Buffer.from([0, 1, 0, 0, 0, pdu.length + 1, unit, ...pdu]);
        const { promise, resolve, reject } = Promise.withResolvers<number[]>();
        let buf = Buffer.alloc(0);
        const timer = setTimeout(() => reject(new Error('TCP exchange timeout')), 5000);
        client.on('data', (chunk: Buffer) => {
            buf = Buffer.concat([buf, chunk]);
            if (buf.length >= 6) {
                const len = buf.readUInt16BE(4);
                if (buf.length >= 6 + len) {
                    clearTimeout(timer);
                    resolve(Array.from(buf.subarray(7, 6 + len)));
                }
            }
        });
        client.once('error', (err) => {
            clearTimeout(timer);
            reject(err);
        });
        client.write(frame);
        return await promise;
    } finally {
        client.destroy();
    }
}

async function until(check: () => Promise<boolean> | boolean, timeoutMs = 8000) {
    const deadline = performance.now() + timeoutMs;
    while (!(await check())) {
        if (performance.now() > deadline) {
            throw new Error('condition timed out');
        }
        await Bun.sleep(40);
    }
}

const tcpPort = await reservePort();
const busyPort = await reservePort();
const proc = Bun.spawn([probe], { stdin: 'pipe', stdout: 'pipe', stderr: 'inherit' });
const reader = proc.stdout.getReader();
const decoder = new TextDecoder();
let lineBuffer = '';

async function readJsonLine(): Promise<Record<string, unknown>> {
    while (true) {
        const idx = lineBuffer.indexOf('\n');
        if (idx >= 0) {
            const line = lineBuffer.slice(0, idx).trim();
            lineBuffer = lineBuffer.slice(idx + 1);
            if (line) {
                return JSON.parse(line) as Record<string, unknown>;
            }
        }
        const chunk = await Promise.race([
            reader.read(),
            Bun.sleep(10000).then(() => {
                throw new Error('probe stdout read timeout');
            }),
        ]);
        if (chunk.done) {
            throw new Error('probe exited unexpectedly');
        }
        lineBuffer += decoder.decode(chunk.value, { stream: true });
    }
}

async function rpc(payload: unknown) {
    proc.stdin.write(`${JSON.stringify(payload)}\n`);
    proc.stdin.flush();
    return readJsonLine();
}

const validSettings = {
    writeTimeout: 5,
    slaves: [
        {
            name: 'Service Slave',
            address: '127.0.0.1',
            port: tcpPort,
            unit: 1,
            points: [
                {
                    deviceId: deviceA,
                    elementId: 'setpoint',
                    area: 'holding',
                    address: 0,
                    type: 'UINT16',
                    writable: true,
                },
            ],
        },
    ],
};

let blocker: Server | undefined;
try {
    proc.stdin.write(
        `${JSON.stringify({ platformPort: platform.port, initialRetryDelayMs: 80, maxRetryDelayMs: 120 })}\n`
    );
    proc.stdin.flush();
    const init = await readJsonLine();
    assert.equal(init.ready, true);

    // 1. Fresh status & unauthenticated catalog/start rejection
    const s0 = (await rpc({ action: 'execute', request: { command: 'status' } })) as {
        ok: boolean;
        response: any;
    };
    assert.equal(s0.ok, true);
    assert.equal(s0.response.state.loggedIn, false);
    assert.equal(s0.response.state.running, false);

    const noAuthDevices = await rpc({ action: 'execute', request: { command: 'devices' } });
    assert.equal(noAuthDevices.ok, false);

    // Persist a selected device before mapping points, then delete the last slave.
    const boundDevice = '10000000-0000-4000-8000-00000000000a';
    const draftSlave = { ...validSettings.slaves[0], points: [] };
    const withBinding = (deviceId: string) => ({
        ...validSettings,
        slaves: [{ ...draftSlave, deviceId }],
    });
    const emptySettings = { ...validSettings, slaves: [] };
    assert.deepEqual(s0.response.settings.slaves, []);
    for (const { submitted, expected, startError } of [
        {
            submitted: withBinding(boundDevice.toUpperCase()),
            expected: withBinding(boundDevice),
            startError: /点位映射/,
        },
        { submitted: emptySettings, expected: emptySettings, startError: /Modbus 从站/ },
    ]) {
        assert.equal(
            (await rpc({ action: 'execute', request: { command: 'save', settings: submitted } }))
                .ok,
            true
        );
        const { storage } = await rpc({ action: 'inspect' });
        assert.ok(storage && typeof storage === 'object' && 'config' in storage);
        assert.deepEqual(storage.config, { enabled: false, settings: expected });

        assert.equal((await rpc({ action: 'restart' })).ok, true);
        const start = await rpc({ action: 'execute', request: { command: 'start' } });
        assert.equal(start.ok, false);
        assert.match(String(start.error), startError);
        const { response } = await rpc({ action: 'execute', request: { command: 'status' } });
        assert.ok(response && typeof response === 'object' && 'settings' in response);
        assert.deepEqual(response.settings, expected);
    }
    const unboundSave = await rpc({
        action: 'execute',
        request: { command: 'save', settings: { ...validSettings, slaves: [draftSlave] } },
    });
    assert.equal(unboundSave.ok, false);

    // 2. Bad credentials login fails cleanly without saving refresh token
    const badLogin = await rpc({
        action: 'execute',
        request: { command: 'login', username: 'admin', password: 'wrong' },
    });
    assert.equal(badLogin.ok, false);
    const stAfterBad = (await rpc({ action: 'inspect' })) as any;
    assert.equal(stAfterBad.storage.refresh, '');

    // 3. Valid login returns devices & persists refresh token
    const okLogin = (await rpc({
        action: 'execute',
        request: { command: 'login', username: 'admin', password: 'secret-pass' },
    })) as any;
    assert.equal(okLogin.ok, true);
    assert.equal(okLogin.response.state.loggedIn, true);
    assert.equal(okLogin.response.devices.length, 1);
    assert.equal(okLogin.response.devices[0].id, deviceA);

    // 4. Points with invalid UUID rejected before HTTP; valid UUID returns catalog
    const badPoints = await rpc({
        action: 'execute',
        request: { command: 'points', deviceId: 'not-a-uuid' },
    });
    assert.equal(badPoints.ok, false);
    const okPoints = (await rpc({
        action: 'execute',
        request: { command: 'points', deviceId: deviceA },
    })) as any;
    assert.equal(okPoints.ok, true);
    assert.equal(okPoints.response.points[0].id, 'setpoint');

    // 5. Catalog 401 auto-refresh with transient saveRefresh failure preserves rotated token in memory!
    await rpc({ action: 'failNextSaveRefresh', value: true });
    expireNextDevices = true;
    const refBefore = refreshCalls;
    const refreshedDevices = (await rpc({
        action: 'execute',
        request: { command: 'devices' },
    })) as any;
    assert.equal(
        refreshedDevices.ok,
        true,
        'catalog must survive transient saveRefresh failure after token rotation'
    );
    assert.equal(refreshCalls, refBefore + 1);
    // Subsequent catalog call must succeed using rotated access token in memory!
    const afterRotated = (await rpc({ action: 'execute', request: { command: 'devices' } })) as any;
    assert.equal(afterRotated.ok, true);

    // 6. Large (>1.6 MiB) catalog payload succeeds end-to-end
    largeCatalog = true;
    const bigDevices = (await rpc({ action: 'execute', request: { command: 'devices' } })) as any;
    largeCatalog = false;
    assert.equal(
        bigDevices.ok,
        true,
        'large >1.6 MiB device catalog must parse via MaxHttpMessageBytes'
    );
    assert.equal(bigDevices.response.devices.length, 2800);

    // 7. Port-already-in-use failure on start leaves service cleanly stopped
    blocker = createServer();
    blocker.listen(busyPort, '127.0.0.1');
    await once(blocker, 'listening');
    const busySettings = structuredClone(validSettings);
    busySettings.slaves[0].port = busyPort;
    assert.equal(
        (await rpc({ action: 'execute', request: { command: 'save', settings: busySettings } })).ok,
        true
    );
    const startBusy = await rpc({ action: 'execute', request: { command: 'start' } });
    assert.equal(startBusy.ok, false, 'start on occupied port must fail');
    const afterBusy = (await rpc({ action: 'execute', request: { command: 'status' } })) as any;
    assert.equal(afterBusy.response.state.running, false);
    await new Promise<void>((resolve) => blocker!.close(() => resolve()));
    blocker = undefined;

    // 8. Save valid config, start gateway, verify live Modbus TCP read & running guards
    assert.equal(
        (await rpc({ action: 'execute', request: { command: 'save', settings: validSettings } }))
            .ok,
        true
    );
    const snapshot = Promise.withResolvers<void>();
    initialSnapshotGate = snapshot.promise;
    assert.equal((await rpc({ action: 'watchStatus' })).ok, true);
    const initialStatus = (await rpc({ action: 'nextStatus' })).state as any;
    assert.equal(initialStatus.running, false);
    const started = (await rpc({ action: 'execute', request: { command: 'start' } })) as any;
    assert.equal(started.ok, true);
    const connectingStatus = (await rpc({ action: 'nextStatus' })).state as any;
    assert.equal(connectingStatus.version, started.response.state.version);
    assert.equal(connectingStatus.running, true);
    assert.equal(connectingStatus.ready, false);
    initialSnapshotGate = undefined;
    snapshot.resolve();
    const syncedStatus = (await rpc({ action: 'nextStatus' })).state as any;
    assert.equal(syncedStatus.ready, true);
    assert.equal(syncedStatus.platform, '平台数据已同步');
    assert.ok(syncedStatus.version > connectingStatus.version);
    const namedStatus = syncedStatus.deviceStates[deviceA].name
        ? syncedStatus
        : ((await rpc({ action: 'nextStatus' })).state as typeof syncedStatus);
    assert.deepEqual(namedStatus.deviceStates[deviceA], { name: 'Pump A', online: true });
    const sendDeviceDelta = (runtimeState: 'online' | 'offline', value: string) =>
        realtimeStream?.enqueue(
            streamPayload('realtime', {
                code: 0,
                delta: {
                    upsert: [
                        {
                            id: deviceA,
                            runtimeState,
                            can_command: true,
                            elements: [{ id: 'setpoint', value, visible: true, quality: 'good' }],
                        },
                    ],
                    remove: [],
                },
            })
        );
    sendDeviceDelta('online', '78');
    await until(async () => (await exchangeTcp(tcpPort, [3, 0, 0, 0, 1])).at(-1) === 78);
    assert.equal((await rpc({ action: 'nextStatus', timeoutMs: 250 })).state, null);
    sendDeviceDelta('offline', '78');
    const offlineStatus = (await rpc({ action: 'nextStatus' })).state as typeof syncedStatus;
    assert.deepEqual(offlineStatus.deviceStates[deviceA], { name: 'Pump A', online: false });
    assert.deepEqual(await exchangeTcp(tcpPort, [3, 0, 0, 0, 1]), [0x83, 0x0b]);
    sendDeviceDelta('online', '77');
    const onlineStatus = (await rpc({ action: 'nextStatus' })).state as typeof syncedStatus;
    assert.deepEqual(onlineStatus.deviceStates[deviceA], { name: 'Pump A', online: true });
    assert.deepEqual(await exchangeTcp(tcpPort, [3, 0, 0, 0, 1]), [3, 2, 0, 77]);
    assert.equal((await rpc({ action: 'closeStatusWatch' })).ok, true);
    // Running guards must reject save, devices, points, and normal login while session is healthy
    assert.equal(
        (await rpc({ action: 'execute', request: { command: 'save', settings: validSettings } }))
            .ok,
        false
    );
    assert.equal((await rpc({ action: 'execute', request: { command: 'devices' } })).ok, false);
    assert.equal(
        (await rpc({ action: 'execute', request: { command: 'points', deviceId: deviceA } })).ok,
        false
    );
    assert.equal(
        (
            await rpc({
                action: 'execute',
                request: { command: 'login', username: 'admin', password: 'secret-pass' },
            })
        ).ok,
        false
    );

    // 9. Critical fix test: sessionExpired while running -> direct login automatically tears down defunct runtime & succeeds!
    revokeSession = true;
    realtimeStream?.enqueue(streamPayload('error', { code: 11006, message: 'revoked' }));
    await until(async () => {
        const st = (await rpc({ action: 'execute', request: { command: 'status' } })) as any;
        return st.response.state.sessionExpired === true && st.response.state.loggedIn === false;
    });
    const relogin = (await rpc({
        action: 'execute',
        request: { command: 'login', username: 'admin', password: 'secret-pass' },
    })) as any;
    assert.equal(
        relogin.ok,
        true,
        'direct login after sessionExpired must auto-stop defunct runtime without deadlock'
    );
    assert.equal(relogin.response.state.loggedIn, true);
    assert.equal(relogin.response.state.running, false);
    assert.equal(relogin.response.devices.length, 1);

    // 10. Start again, expire session, verify explicit stop clears refresh & persists enabled=false
    assert.equal((await rpc({ action: 'execute', request: { command: 'start' } })).ok, true);
    await until(async () => {
        const st = (await rpc({ action: 'execute', request: { command: 'status' } })) as any;
        return st.response.state.ready === true;
    });
    revokeSession = true;
    realtimeStream?.enqueue(streamPayload('error', { code: 11006, message: 'revoked-2' }));
    await until(async () => {
        const st = (await rpc({ action: 'execute', request: { command: 'status' } })) as any;
        return st.response.state.sessionExpired === true;
    });
    const stoppedAfterExpire = (await rpc({
        action: 'execute',
        request: { command: 'stop' },
    })) as any;
    assert.equal(stoppedAfterExpire.ok, true);
    assert.equal(stoppedAfterExpire.response.state.running, false);
    assert.equal(stoppedAfterExpire.response.state.loggedIn, false);
    const stInspect = (await rpc({ action: 'inspect' })) as any;
    assert.equal(stInspect.storage.refresh, '');
    assert.equal(stInspect.storage.config.enabled, false);

    // 11. Login -> start -> logout while running must stop runtime, clear refresh, and return settings
    assert.equal(
        (
            await rpc({
                action: 'execute',
                request: { command: 'login', username: 'admin', password: 'secret-pass' },
            })
        ).ok,
        true
    );
    assert.equal((await rpc({ action: 'execute', request: { command: 'start' } })).ok, true);
    const logoutBefore = logoutCalls;
    const loggedOut = (await rpc({ action: 'execute', request: { command: 'logout' } })) as any;
    assert.equal(loggedOut.ok, true);
    assert.equal(logoutCalls, logoutBefore + 1);
    assert.equal(loggedOut.response.state.running, false);
    assert.equal(loggedOut.response.state.loggedIn, false);
    assert.deepEqual(loggedOut.response.settings, validSettings);

    // 12. Continuous startup retry beyond 4 failures + proactive session renewal on uninterrupted SSE + cancelStartupRetry()!
    assert.equal(
        (
            await rpc({
                action: 'execute',
                request: { command: 'login', username: 'admin', password: 'secret-pass' },
            })
        ).ok,
        true
    );
    assert.equal((await rpc({ action: 'execute', request: { command: 'start' } })).ok, true);
    // Stop old service instance (storage still has enabled=true + valid refresh), occupy tcpPort for >6 retry intervals (~750ms), then release!
    assert.equal((await rpc({ action: 'stopServiceOnly' })).ok, true);
    blocker = createServer();
    blocker.listen(tcpPort, '127.0.0.1');
    await once(blocker, 'listening');
    assert.equal(
        (
            await rpc({
                action: 'startService',
                initialRetryDelayMs: 80,
                maxRetryDelayMs: 100,
                sessionRenewalMs: 350,
            })
        ).ok,
        true
    );
    const failedBoot = (await rpc({ action: 'execute', request: { command: 'status' } })) as any;
    assert.equal(
        failedBoot.response.state.running,
        false,
        'initial boot with occupied port must stay stopped'
    );
    assert.ok(
        failedBoot.response.state.error.length > 0,
        'startupError must be populated on initial boot failure'
    );
    // Hold port across >6 retry attempts to prove scheduleStartupRetry() continues indefinitely with bounded backoff!
    await Bun.sleep(750);
    await new Promise<void>((resolve) => blocker!.close(() => resolve()));
    blocker = undefined;
    await until(async () => {
        const st = (await rpc({ action: 'execute', request: { command: 'status' } })) as any;
        return (
            st.response.state.running === true &&
            st.response.state.ready === true &&
            st.response.state.error === ''
        );
    }, 5000);
    assert.deepEqual(
        await exchangeTcp(tcpPort, [3, 0, 0, 0, 1]),
        [3, 2, 0, 77],
        'continuous retry-recovered service must serve Modbus TCP'
    );

    // Verify proactive session renewal rotates & persists refresh token even while read-only SSE stays completely uninterrupted!
    const refreshBeforeKeepalive = refreshCalls;
    const storedBeforeKeepalive = ((await rpc({ action: 'inspect' })) as any).storage.refresh;
    await until(async () => {
        const cur = ((await rpc({ action: 'inspect' })) as any).storage.refresh;
        return (
            refreshCalls > refreshBeforeKeepalive && cur !== storedBeforeKeepalive && cur.length > 0
        );
    }, 5000);
    // SSE must still be healthy and readable after proactive session renewal!
    assert.deepEqual(
        await exchangeTcp(tcpPort, [3, 0, 0, 0, 1]),
        [3, 2, 0, 77],
        'Modbus TCP must stay uninterrupted across proactive renewal'
    );

    // Verify cancelStartupRetry() interrupts a long retry sleep immediately without hanging!
    assert.equal((await rpc({ action: 'stopServiceOnly' })).ok, true);
    blocker = createServer();
    blocker.listen(tcpPort, '127.0.0.1');
    await once(blocker, 'listening');
    assert.equal(
        (
            await rpc({
                action: 'startService',
                initialRetryDelayMs: 30000,
                maxRetryDelayMs: 30000,
                sessionRenewalMs: 43200000,
            })
        ).ok,
        true
    );
    const t0 = performance.now();
    assert.equal((await rpc({ action: 'execute', request: { command: 'stop' } })).ok, true);
    assert.ok(
        performance.now() - t0 < 2000,
        'cancelStartupRetry must interrupt 30s retry wait immediately'
    );
    await new Promise<void>((resolve) => blocker!.close(() => resolve()));
    blocker = undefined;

    // 13. Catalog with invalid refresh token clears refresh & marks loggedOut
    revokeSession = true;
    const expiredCatalog = await rpc({ action: 'execute', request: { command: 'devices' } });
    assert.equal(expiredCatalog.ok, false);
    const stAfterInvalidRefresh = (await rpc({ action: 'inspect' })) as any;
    assert.equal(
        stAfterInvalidRefresh.storage.refresh,
        '',
        'invalid refresh in catalog() must clear stored refresh token'
    );

    assert.equal((await rpc({ action: 'stop' })).ok, true);
    console.log(
        'PASS GatewayService integration: login, devices, points, 401 refresh + saveRefresh resilience, >1.6 MiB catalog, port conflict, running guards, sessionExpired direct relogin, logout while running, auto-start on restart, invalid refresh cleanup'
    );
} finally {
    if (blocker) {
        await new Promise<void>((resolve) => blocker!.close(() => resolve()));
    }
    try {
        proc.stdin.end();
    } catch {}
    platform.stop(true);
    const code = await proc.exited;
    assert.equal(code, 0, `modbus_service_probe exited with ${code}`);
}
