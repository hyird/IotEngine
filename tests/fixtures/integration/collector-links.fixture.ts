import assert from 'node:assert/strict';
import { apiBase } from './architecture-fixture';

export async function assertTwoWorkers() {
    const response = await fetch(`${apiBase}/internal/metrics`, {
        signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200);
    assert.match(await response.text(), /^iot_engine_workers(?:\{[^}]*\})?\s+2(?:\.0+)?$/m);
}

// Multiple independently owned targets exercise the whole link, without
// reproducing the service's target-to-worker hash in the fixture.
export function collectorPeers() {
    const peers = Array.from({ length: 16 }, (_, index) => {
        let connections = 0;
        const server = Bun.listen({
            hostname: '127.0.0.1',
            port: 0,
            socket: {
                open() {
                    ++connections;
                },
                data() {
                    assert.fail('a link without devices must not poll');
                },
                close() {
                    --connections;
                },
            },
        });
        return {
            server,
            count: () => connections,
            target: {
                id: crypto.randomUUID(),
                name: `peer-${index}`,
                ip: '127.0.0.1',
                port: server.port,
                status: 'enabled',
            },
        };
    });
    return {
        endpoint: {
            transport: 'tcp',
            mode: 'TCP Client',
            ip: '',
            port: 0,
            targets: peers.map((peer) => peer.target),
        },
        connected: () => peers.every((peer) => peer.count() === 1),
        disconnected: () => peers.every((peer) => peer.count() === 0),
        stop() {
            for (const peer of peers) peer.server.stop(true);
        },
    };
}
