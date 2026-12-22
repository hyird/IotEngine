import { useMemo } from 'react';
import type { Device, DeviceGroup } from '../device.types';
import { isDeviceOnline } from '../grid/device_projection';

export interface DeviceStats {
    total: number;
    online: number;
    offline: number;
    enabled: number;
}

const createStats = (): DeviceStats => ({ total: 0, online: 0, offline: 0, enabled: 0 });

function countDevice(stats: DeviceStats, device: Device.Overview) {
    stats.total++;
    if (isDeviceOnline(device)) stats.online++;
    else stats.offline++;
    if (device.status === 'enabled') stats.enabled++;
}

function summarizeProtocols(devices: Device.Overview[]) {
    const stats = createStats();
    const byProtocol: Record<string, DeviceStats> = Object.create(null);
    for (const device of devices) {
        countDevice(stats, device);
        const protocol = device.protocol_type || device.protocol_name || '未知';
        byProtocol[protocol] ??= createStats();
        countDevice(byProtocol[protocol], device);
    }
    return { stats, protocolStatsEntries: Object.entries(byProtocol) };
}

function selectGroups(groups: DeviceGroup.TreeItem[], id: string | null) {
    const scope = new Set<string>();
    function find(nodes: DeviceGroup.TreeItem[]): DeviceGroup.TreeItem | undefined {
        for (const node of nodes) {
            if (node.id === id) return node;
            const child = node.children && find(node.children);
            if (child) return child;
        }
    }
    function include(group: DeviceGroup.TreeItem) {
        scope.add(group.id);
        group.children?.forEach(include);
    }
    const selectedGroup = id && id !== 'ungrouped' ? find(groups) : undefined;
    if (selectedGroup) include(selectedGroup);
    const groupRoots = id === null ? groups : selectedGroup ? [selectedGroup] : [];
    return { selectedGroup, groupRoots, scope };
}

function groupVisibleDevices(
    roots: DeviceGroup.TreeItem[],
    devices: Device.Overview[],
    keyword: string
) {
    const filteredDevices = keyword
        ? devices.filter((device) =>
              [device.name, device.device_code, device.protocol_name].some((value) =>
                  value?.toLowerCase().includes(keyword)
              )
          )
        : devices;
    const visibleDeviceMap = new Map<string, Device.Overview[]>();
    const groupStats = new Map<string, DeviceStats>();
    const ungroupedDevices: Device.Overview[] = [];
    const ungroupedStats = createStats();
    const allStats = createStats();
    for (const device of filteredDevices) {
        if (!roots.length) countDevice(allStats, device);
        if (!device.group_id) {
            ungroupedDevices.push(device);
            countDevice(ungroupedStats, device);
            continue;
        }
        const items = visibleDeviceMap.get(device.group_id);
        if (items) items.push(device);
        else visibleDeviceMap.set(device.group_id, [device]);
    }
    function aggregate(group: DeviceGroup.TreeItem): DeviceStats {
        const stats = createStats();
        const direct = visibleDeviceMap.get(group.id);
        if (direct) {
            for (const device of direct) countDevice(stats, device);
        }
        for (const child of group.children ?? []) {
            const nested = aggregate(child);
            stats.total += nested.total;
            stats.online += nested.online;
            stats.offline += nested.offline;
            stats.enabled += nested.enabled;
        }
        groupStats.set(group.id, stats);
        return stats;
    }
    roots.forEach(aggregate);
    return {
        filteredDevices,
        visibleDeviceMap,
        groupStats,
        ungroupedDevices,
        ungroupedStats,
        allStats,
    };
}

/** Header totals follow group selection; only card sections follow the search keyword. */
export function useDeviceGroups(
    groups: DeviceGroup.TreeItem[],
    devices: Device.Overview[],
    selectedId: string | null,
    keyword: string
) {
    const { selectedGroup, groupRoots, scope } = useMemo(
        () => selectGroups(groups, selectedId),
        [groups, selectedId]
    );
    const ungroupedCount = useMemo(() => {
        let count = 0;
        for (const device of devices) if (!device.group_id) count++;
        return count;
    }, [devices]);
    const scoped = useMemo(() => {
        if (selectedId === null) return devices;
        if (selectedId === 'ungrouped') return devices.filter((device) => !device.group_id);
        return devices.filter((device) => !!device.group_id && scope.has(device.group_id));
    }, [devices, selectedId, scope]);
    const summary = useMemo(() => summarizeProtocols(scoped), [scoped]);
    const visible = useMemo(
        () => groupVisibleDevices(groupRoots, scoped, keyword),
        [groupRoots, scoped, keyword]
    );
    return { selectedGroup, groupRoots, ungroupedCount, ...summary, ...visible };
}
