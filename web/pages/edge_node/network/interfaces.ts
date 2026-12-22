import type { Edge } from '../edge_node.types';

export const dhcpServerColumn = {
    title: 'DHCPv4 服务器',
    dataIndex: 'dhcpServer' as const,
    render: (value: boolean | undefined) =>
        value === undefined ? '未上报' : value ? '已开启' : '已关闭',
};

const platformVirtualInterfaces = new Set(['lo', 'wg']);
const implicitApInterface = /^phy[0-9]+-ap[0-9]+$/;

export function physicalNetworkInterfaces(interfaces: Edge.NetworkInterface[]) {
    const subinterfaceParents = new Set<string>();
    for (const item of interfaces) {
        let parent = item.name;
        while (parent.includes('.')) {
            parent = parent.slice(0, parent.lastIndexOf('.'));
            if (parent) subinterfaceParents.add(parent);
        }
    }
    return interfaces.filter(
        (item) =>
            !item.bridge &&
            !subinterfaceParents.has(item.name) &&
            !implicitApInterface.test(item.name) &&
            !platformVirtualInterfaces.has(item.name)
    );
}
export function normalizeReportedNetwork(
    network: Edge.Network,
    interfaces: Edge.NetworkInterface[]
) {
    const reportedBridge = interfaces.find(
        (candidate) => candidate.name === network.device && candidate.bridge
    );
    const bridge = network.bridge || Boolean(reportedBridge);
    const ports = bridge
        ? network.bridgePorts.length > 0
            ? network.bridgePorts
            : (reportedBridge?.bridgePorts ?? [])
        : [];
    return {
        bridge,
        bridgePorts: ports.some((port) => implicitApInterface.test(port))
            ? ports.filter((port) => !implicitApInterface.test(port))
            : ports,
        device: bridge ? '' : network.device,
    };
}
