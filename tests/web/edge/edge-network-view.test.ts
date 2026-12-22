import { describe, expect, test } from 'bun:test';
import { networkSchema } from '../../../web/pages/edge_node/edge_node.schema';
import type { Edge } from '../../../web/pages/edge_node/edge_node.types';
import {
    normalizeReportedNetwork,
    physicalNetworkInterfaces,
} from '../../../web/pages/edge_node/network/interfaces';

const interfaces: Edge.NetworkInterface[] = [
    {
        name: 'br-lan',
        displayName: '',
        mac: '34:46:63:d3:d8:55',
        up: true,
        bridge: true,
        ipv4: '192.168.1.1',
        prefixLength: 24,
        gateway: '',
        bridgePorts: ['eth0.1', 'eth0.2', 'phy0-ap0'],
    },
    {
        name: 'eth0.1',
        displayName: 'eth0.1',
        mac: '34:46:63:d3:d8:55',
        up: true,
        bridge: false,
        ipv4: '',
        prefixLength: 0,
        gateway: '',
        bridgePorts: [],
    },
    {
        name: 'eth0.2',
        displayName: 'eth0.2',
        mac: '',
        up: false,
        bridge: false,
        ipv4: '',
        prefixLength: 0,
        gateway: '',
        bridgePorts: [],
    },
    {
        name: 'phy0-ap0',
        displayName: 'phy0-ap0',
        mac: '',
        up: true,
        bridge: false,
        ipv4: '',
        prefixLength: 0,
        gateway: '',
        bridgePorts: [],
    },
    {
        name: 'wg',
        displayName: 'wg',
        mac: '00:00:00:00:00:00',
        up: true,
        bridge: false,
        ipv4: '100.96.0.2',
        prefixLength: 32,
        gateway: '',
        bridgePorts: [],
    },
];

describe('edge network view', () => {
    test('allows inactive wired VLANs without offering bridges, VPN or implicit access points', () => {
        expect(physicalNetworkInterfaces(interfaces).map((item) => item.name)).toEqual([
            'eth0.1',
            'eth0.2',
        ]);
    });

    test('resolves configured and runtime bridge members without treating an AP as a wired port', () => {
        const network: Edge.Network = {
            name: 'lan',
            mode: 'static',
            device: 'br-lan',
            up: true,
            bridge: false,
            bridgePorts: [],
            ipv4: '192.168.1.1',
            prefixLength: 24,
            gateway: '',
        };

        expect(normalizeReportedNetwork(network, interfaces)).toEqual({
            bridge: true,
            bridgePorts: ['eth0.1', 'eth0.2'],
            device: '',
        });
        expect(
            normalizeReportedNetwork(
                { ...network, bridge: true, bridgePorts: ['eth0.1', 'eth0.2', 'phy0-ap0'] },
                interfaces
            ).bridgePorts
        ).toEqual(['eth0.1', 'eth0.2']);
    });
});

describe('edge network configuration', () => {
    const lan = {
        operation: 'upsert',
        name: 'lan',
        mode: 'static',
        device: 'eth0.1',
        ip: '192.168.1.1',
        prefixLength: 24,
    };
    const wan = { operation: 'upsert', name: 'wan', mode: 'dhcp', device: 'eth0.2' };
    const managedRequest = { interfaces: [], rollbackTimeoutSec: 60 };

    test('submits either uplink preference without interface edits', () => {
        for (const uplinkPreference of ['4g_first', 'wired_first']) {
            const request = { ...managedRequest, uplinkPreference };
            expect(networkSchema.parse(request)).toStrictEqual(request);
        }
    });

    test('does not send the retired switch preset in a browser request', () => {
        const request = { ...managedRequest, uplinkPreference: 'wired_first' };
        expect(networkSchema.parse({ ...request, switchMode: true })).toStrictEqual(request);
        expect(networkSchema.safeParse({ ...managedRequest, switchMode: true }).success).toBe(
            false
        );
    });

    test('rejects empty, invalid, and mixed manual and managed requests', () => {
        for (const request of [
            managedRequest,
            { ...managedRequest, interfaces: undefined, uplinkPreference: '4g_first' },
            { ...managedRequest, uplinkPreference: 'automatic' },
            { ...managedRequest, interfaces: [wan], uplinkPreference: '4g_first' },
        ]) {
            expect(networkSchema.safeParse(request).success).toBe(false);
        }
    });

    test('keeps DHCPv4 settings optional and retains explicit on and off values', () => {
        const guest = { ...lan, name: 'guest', device: 'eth0.3', ip: '192.168.2.1' };
        const interfaces = [{ ...lan, dhcpServer: true }, { ...wan, dhcpServer: false }, guest];
        const parsed = networkSchema.parse({ interfaces, rollbackTimeoutSec: 60 });
        expect(parsed.interfaces).toStrictEqual(interfaces);
    });

    test('rejects enabling a DHCPv4 server on a DHCP client interface', () => {
        const result = networkSchema.safeParse({
            interfaces: [{ ...wan, dhcpServer: true }],
            rollbackTimeoutSec: 60,
        });
        expect(result.success).toBe(false);
        if (!result.success) {
            expect(result.error.issues[0]?.path).toEqual(['interfaces', 0, 'dhcpServer']);
        }
    });
});
