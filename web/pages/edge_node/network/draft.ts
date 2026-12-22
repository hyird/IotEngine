import { networkSchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import { normalizeReportedNetwork, physicalNetworkInterfaces } from './interfaces';

export type NetworkDraftItem = Edge.NetworkConfig & {
    sourceName?: string;
    original: boolean;
    dirty: boolean;
    up?: boolean;
};
export function networkDraftFromReported(
    item: Edge.Network,
    interfaces: Edge.NetworkInterface[]
): NetworkDraftItem {
    const binding = normalizeReportedNetwork(item, interfaces);
    return {
        operation: 'upsert',
        name: item.name,
        sourceName: item.name,
        mode: item.mode === 'static' ? 'static' : 'dhcp',
        device: binding.device,
        bridge: binding.bridge,
        bridgePorts: binding.bridgePorts,
        ip: item.mode === 'static' ? item.ipv4 : '',
        prefixLength: item.mode === 'static' ? item.prefixLength : 0,
        gateway: item.mode === 'static' ? item.gateway : '',
        dhcpServer: item.dhcpServer,
        original: true,
        dirty: false,
        up: item.up,
    };
}

export function networkDraftFor(node?: Edge.Node) {
    return (node?.networks ?? []).map((item) =>
        networkDraftFromReported(item, node?.interfaces ?? [])
    );
}

export function networkPorts(item: Edge.NetworkConfig) {
    return item.bridge ? (item.bridgePorts ?? []) : item.device ? [item.device] : [];
}

export function networkEditorOptions(
    node: Edge.Node | undefined,
    draft: NetworkDraftItem[],
    editing?: NetworkDraftItem
) {
    const assigned = new Set<string>();
    for (const item of draft) {
        if (item.operation === 'delete' || item === editing) continue;
        for (const port of networkPorts(item)) assigned.add(port);
    }
    const options = physicalNetworkInterfaces(node?.interfaces ?? []).map((item) => ({
        value: item.name,
        label: item.displayName ? `${item.displayName} (${item.name})` : item.name,
        disabled: assigned.has(item.name),
    }));
    return { assigned, options };
}

export function buildNetworkRequest(
    node: Edge.Node,
    networkDraft: NetworkDraftItem[],
    networkRollbackTimeoutSec: number,
    pendingUplinkPreference?: Edge.NetworkUplinkPreference
) {
    const supportsDhcpServer = node.capability.networkConfigVersion >= 4;
    if (!pendingUplinkPreference) {
        const activeNames = new Set<string>();
        const activeDevices = new Set<string>();
        const pendingDeleteNames = new Set<string>(
            networkDraft
                .filter((item) => item.operation === 'delete')
                .map((item) => item.sourceName ?? item.name)
        );
        for (const item of networkDraft) {
            if (item.operation !== 'upsert') continue;
            if (activeNames.has(item.name) || pendingDeleteNames.has(item.name)) {
                return { error: `逻辑接口名称「${item.name}」与现有或待删除接口冲突` } as const;
            }
            activeNames.add(item.name);
            for (const port of networkPorts(item)) {
                if (activeDevices.has(port))
                    return { error: `物理网卡「${port}」被多个接口重复占用` } as const;
                activeDevices.add(port);
            }
        }
    }
    const parsed = networkSchema.safeParse({
        interfaces: networkDraft
            .filter((item) => item.dirty)
            .map(({ original, dirty, up, sourceName, dhcpServer, ...item }) => {
                if (item.operation === 'delete') {
                    return { ...item, name: sourceName ?? item.name };
                }
                const dhcpServerChanged =
                    supportsDhcpServer &&
                    dhcpServer !== undefined &&
                    dhcpServer !==
                        node.networks?.find((candidate) => candidate.name === sourceName)
                            ?.dhcpServer;
                const config = dhcpServerChanged ? { ...item, dhcpServer } : item;
                return sourceName && sourceName !== item.name
                    ? { ...config, previousName: sourceName }
                    : config;
            }),
        rollbackTimeoutSec: networkRollbackTimeoutSec,
        ...(pendingUplinkPreference ? { uplinkPreference: pendingUplinkPreference } : {}),
    });
    if (!parsed.success)
        return { error: parsed.error.issues[0]?.message ?? '网络配置校验失败' } as const;
    return { data: parsed.data } as const;
}
