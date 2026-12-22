import type { Device } from '../device.types';

/** devices 决定点位及展示配置，realtime 只按 UUID 更新值，不能回写旧配置。 */
export const mergeDeviceRealtimeSnapshot = (
    device: Device.Overview,
    snapshot: Device.RealtimeSnapshot | undefined
): Device.Overview => {
    if (!snapshot) return device;
    let elements = device.elements ?? snapshot.elements;
    if (device.elements?.length && snapshot.elements?.length) {
        const valuesById = new Map<string, Device.Element>();
        for (const element of snapshot.elements) {
            if (element.id) valuesById.set(element.id, element);
        }
        elements = device.elements.map((element) => {
            const value = element.id ? valuesById.get(element.id) : undefined;
            return value ? { ...element, value: value.value, quality: value.quality } : element;
        });
    }
    return {
        ...device,
        connected: snapshot.connected,
        connectionState: snapshot.connectionState,
        runtimeState: snapshot.runtimeState,
        runtimeReason: snapshot.runtimeReason,
        reportTime: snapshot.reportTime,
        elements,
        edgeStatus: snapshot.edgeStatus ?? device.edgeStatus,
    };
};
/** 在线状态由服务端遥测运行投影计算，上报与到期离线均经实时推送更新。 */
export const isDeviceOnline = (device: Pick<Device.Overview, 'runtimeState'>) =>
    device.runtimeState === 'online';

export const sortDevices = (
    devices: readonly Device.Overview[],
    preferredIds?: readonly string[]
): Device.Overview[] => {
    const rank = new Map<string, number>();
    preferredIds?.forEach((id, index) => {
        if (!rank.has(id)) rank.set(id, index);
    });
    return devices.slice().sort((left, right) => {
        const leftRank = rank.get(left.id);
        const rightRank = rank.get(right.id);
        if (leftRank !== undefined || rightRank !== undefined) {
            if (leftRank === undefined) return 1;
            if (rightRank === undefined) return -1;
            if (leftRank !== rightRank) return leftRank - rightRank;
        }
        const leftOrder = left.sort_order ?? 0;
        const rightOrder = right.sort_order ?? 0;
        return leftOrder - rightOrder;
    });
};
