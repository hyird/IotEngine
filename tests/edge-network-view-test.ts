import { describe, expect, test } from 'bun:test';
import {
    normalizeReportedNetwork,
    physicalNetworkInterfaces,
} from '../web/pages/edge_node/edge_node.service';
import type { Edge } from '../web/pages/edge_node/edge_node.types';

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
