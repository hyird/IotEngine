import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { useMutationWithMessage, useSaveMutation } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { HttpRequestError } from '@/lib/http';
import { createQueryKeys } from '@/utils/query';
import { retainNewerRecords } from '@/utils/versioned_records';
import * as api from './device.api';
import { getDebugPackets, setDebug as saveDebugSwitch } from './device.api';
import type { Device, DeviceGroup } from './device.types';
export const getDeviceCardElements = (device: Device.Overview) => {
    const ids = device.cardPointIds && new Set(device.cardPointIds);
    return (device.elements ?? []).filter(
        (element) => element.visible !== false && (!ids || (element.id && ids.has(element.id)))
    );
};
export const getExternalIoDerivedStart = (
    device: Device.Overview,
    elements: ReturnType<typeof getDeviceCardElements>
) => {
    const count = device.element_count;
    if (
        device.protocol_type !== 'ExternalIO' ||
        count === undefined ||
        !Number.isInteger(count) ||
        count < 0 ||
        !device.elements ||
        count > device.elements.length
    ) {
        return -1;
    }
    const native = new Set(device.elements.slice(0, count));
    return elements.findIndex((element) => !native.has(element));
};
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
    return devices
        .map((device, index) => ({ device, index }))
        .sort((left, right) => {
            const leftRank = rank.get(left.device.id);
            const rightRank = rank.get(right.device.id);
            if (leftRank !== undefined || rightRank !== undefined) {
                if (leftRank === undefined) return 1;
                if (rightRank === undefined) return -1;
                if (leftRank !== rightRank) return leftRank - rightRank;
            }
            const leftOrder = left.device.sort_order ?? 0;
            const rightOrder = right.device.sort_order ?? 0;
            if (leftOrder !== rightOrder) return leftOrder - rightOrder;
            return left.index - right.index;
        })
        .map((entry) => entry.device);
};
const HISTORY_VALUE_TYPES: Record<Device.HistoryValueType, true> = {
    number: true,
    boolean: true,
    string: true,
    null: true,
    json: true,
    media: true,
};
const isPlainRecord = (value: unknown): value is Record<string, unknown> =>
    typeof value === 'object' && value !== null && !Array.isArray(value);
export const normalizeHistoryPoint = (
    point: unknown,
    fallbackName?: string
): Device.HistoryPointValue => {
    if (!isPlainRecord(point)) return { name: fallbackName, value: point };
    return {
        name: typeof point.name === 'string' && point.name.trim() ? point.name : fallbackName,
        value: Object.hasOwn(point, 'value') ? point.value : point,
        unit: typeof point.unit === 'string' ? point.unit : undefined,
        value_type:
            typeof point.value_type === 'string' &&
            Object.hasOwn(HISTORY_VALUE_TYPES, point.value_type)
                ? (point.value_type as Device.HistoryValueType)
                : undefined,
    };
};
const parseBitmaskBigInt = (value: unknown): bigint | null => {
    if (typeof value === 'bigint') return value;
    if (typeof value === 'number') {
        return Number.isFinite(value) ? BigInt(Math.trunc(value)) : null;
    }
    const textValue = typeof value === 'string' ? value.trim() : '';
    if (!textValue) return null;
    if (/^[+-]?0[xX][0-9A-Fa-f]+$/.test(textValue)) {
        try {
            return BigInt(textValue);
        } catch {
            return null;
        }
    }
    if (/^[+-]?\d+$/.test(textValue)) {
        try {
            return BigInt(textValue);
        } catch {
            return null;
        }
    }
    const parsed = Number.parseInt(textValue, /[A-Fa-f]/.test(textValue) ? 16 : 10);
    return Number.isFinite(parsed) ? BigInt(parsed) : null;
};
const parseHistoryBitLabels = (
    value: unknown,
    dictConfig: NonNullable<Device.Element['dictConfig']>
) => {
    const bitmask = parseBitmaskBigInt(value);
    if (bitmask === null) return [];
    return dictConfig.items
        .filter((item) => {
            const bitIndex = Number.parseInt(item.key, 10);
            if (!Number.isInteger(bitIndex) || bitIndex < 0 || bitIndex > 62) return false;
            const bitValue = Number((bitmask >> BigInt(bitIndex)) & 1n);
            const triggerValue = item.value || '1';
            return (
                (triggerValue === '1' && bitValue === 1) || (triggerValue === '0' && bitValue === 0)
            );
        })
        .map((item) => item.label)
        .filter(Boolean);
};
export const formatHistoryValue = (
    point: Device.HistoryPointValue | undefined,
    meta?: Pick<Device.Element, 'decimals' | 'scale' | 'dictConfig' | 'unit'>
) => {
    if (!point) return '-';
    const value = point.value;
    if (value === null || value === undefined || value === '') return '-';
    if (meta?.dictConfig?.mapType === 'VALUE') {
        const mapped = meta.dictConfig.items.find((item) => item.key === String(value))?.label;
        if (mapped) return mapped;
    }
    if (meta?.dictConfig?.mapType === 'BIT') {
        const labels = parseHistoryBitLabels(value, meta.dictConfig);
        if (labels.length) return labels.join('、');
    }
    const numeric = typeof value === 'number' ? value : Number(value);
    let formatted =
        Number.isFinite(numeric) && meta?.decimals !== undefined && meta.decimals >= 0
            ? numeric.toFixed(meta.decimals)
            : typeof value === 'object'
              ? JSON.stringify(value)
              : String(value);
    if (
        typeof value === 'number' &&
        Number.isFinite(value) &&
        (meta?.decimals === undefined || meta.decimals < 0) &&
        meta?.scale !== undefined &&
        Number.isFinite(meta.scale) &&
        meta.scale !== 0
    ) {
        const [coefficient, exponent = '0'] = Math.abs(meta.scale).toString().split('e');
        const decimals = Math.max(0, (coefficient.split('.')[1]?.length ?? 0) - Number(exponent));
        if (decimals <= 15) {
            const rounded = Number(value.toFixed(decimals));
            const tolerance = Number.EPSILON * Math.abs(value);
            if (Math.abs(value - rounded) <= tolerance) formatted = String(rounded);
        }
    }
    const unit = point.unit ?? meta?.unit;
    return unit ? `${formatted} ${unit}` : formatted;
};
export const buildHistoryPointColumns = (
    device: Pick<Device.Overview, 'elements'>,
    records: Device.HistoryRecord[]
): Device.HistoryPointColumn[] => {
    const configuredByKey = new Map<string, Device.HistoryPointColumn>();
    const configuredByName = new Map<string, Device.HistoryPointColumn>();
    device.elements?.forEach((element, index) => {
        if (element.visible === false) return;
        const label = element.name?.trim();
        const key = element.id?.trim() || label || `configured_${index}`;
        const meta: Device.HistoryPointColumn = {
            key,
            keys: [key],
            label: label || key,
            order: index,
            unit: element.unit,
            decimals: element.decimals,
            scale: element.scale,
            dictConfig: element.dictConfig,
        };
        configuredByKey.set(key, meta);
        if (label) configuredByName.set(label, meta);
    });
    const columns = new Map<string, Device.HistoryPointColumn>();
    let fallbackOrder = device.elements?.length ?? 0;
    for (const record of records) {
        for (const [pointKey, rawPoint] of Object.entries(record.values ?? {})) {
            if (
                device.elements?.some(
                    (element) => element.id === pointKey && element.visible === false
                )
            )
                continue;
            const point = normalizeHistoryPoint(rawPoint, pointKey);
            const label = point.name?.trim();
            const configured =
                configuredByKey.get(pointKey) || (label ? configuredByName.get(label) : undefined);
            const key = configured?.key ?? pointKey;
            const existing = columns.get(key);
            if (existing) {
                if (!existing.keys.includes(pointKey)) existing.keys.push(pointKey);
                continue;
            }
            columns.set(key, {
                ...(configured ?? {
                    key,
                    keys: [pointKey],
                    label: label || pointKey,
                    order: fallbackOrder++,
                }),
                keys: Array.from(new Set([...(configured?.keys ?? []), pointKey])),
                unit: point.unit ?? configured?.unit,
            });
        }
    }
    return [...columns.values()].sort(
        (a, b) => a.order - b.order || a.label.localeCompare(b.label)
    );
};
export const getHistoryPoint = (
    record: Device.HistoryRecord,
    column: Device.HistoryPointColumn
) => {
    for (const key of column.keys) {
        if (Object.hasOwn(record.values ?? {}, key)) {
            return normalizeHistoryPoint(record.values[key], column.label);
        }
    }
    return Object.entries(record.values ?? {})
        .map(([key, point]) => normalizeHistoryPoint(point, key))
        .find((point) => point.name === column.label);
};

type HistorySample = { kind: Device.HistoryChartKind; value: number } | { kind: 'text' } | null;
const DEFAULT_HISTORY_CHART_POINTS = 4;
const readHistorySample = (point: Device.HistoryPointValue): HistorySample => {
    const { value, value_type: valueType } = point;
    if (value === null || value === undefined || value === '' || valueType === 'null') return null;
    if (valueType === 'boolean' || (valueType === undefined && typeof value === 'boolean')) {
        if (typeof value === 'boolean') return { kind: 'boolean', value: value ? 1 : 0 };
        return value === 0 || value === 1 ? { kind: 'boolean', value } : { kind: 'text' };
    }
    if (
        (valueType === 'number' || valueType === undefined) &&
        typeof value === 'number' &&
        Number.isFinite(value)
    )
        return { kind: 'number', value };
    return { kind: 'text' };
};
/**
 * 从表格点位中选出可绘制的点位：全部非空样本均为布尔时画阶梯线，均为数值或布尔时画折线；
 * 出现文本、JSON、媒体样本或没有任何非空样本的点位不绘制。
 */
export const getHistoryChartPoints = (
    records: Device.HistoryRecord[],
    columns: Device.HistoryPointColumn[]
): Device.HistoryChartPoint[] =>
    columns.flatMap((column) => {
        let kind: Device.HistoryChartKind | undefined;
        for (const record of records) {
            const point = getHistoryPoint(record, column);
            const sample = point && readHistorySample(point);
            if (!sample) continue;
            if (sample.kind === 'text') return [];
            kind = kind === 'number' || sample.kind === 'number' ? 'number' : 'boolean';
        }
        return kind ? [{ ...column, kind }] : [];
    });
/** 默认勾选前几个数值点位；没有数值点位时取前几个布尔点位。 */
export const getDefaultHistoryChartKeys = (points: Device.HistoryChartPoint[]) => {
    const numeric = points.filter((point) => point.kind === 'number');
    return (numeric.length ? numeric : points)
        .slice(0, DEFAULT_HISTORY_CHART_POINTS)
        .map((point) => point.key);
};
/**
 * 按上报时间构建曲线序列：同单位数值点位共用一条 Y 轴，布尔点位共用一条 0/1 轴。
 * 记录未包含该点位时不产生样本；包含但值为空时产生 null，使曲线在缺失处断开。
 */
export const buildHistoryChartSeries = (
    records: Device.HistoryRecord[],
    points: Device.HistoryChartPoint[]
): Device.HistoryChart => {
    const axes: Device.HistoryChartAxis[] = [];
    const axisIndexes = new Map<string, number>();
    const times = records.map((record) => Date.parse(record.reportTime));
    const series = points.map((point): Device.HistoryChartSeries => {
        const axisKey = point.kind === 'boolean' ? 'boolean' : `number:${point.unit ?? ''}`;
        let axisIndex = axisIndexes.get(axisKey);
        if (axisIndex === undefined) {
            axisIndex = axes.length;
            axisIndexes.set(axisKey, axisIndex);
            axes.push({
                key: axisKey,
                kind: point.kind,
                unit: point.kind === 'number' ? point.unit || undefined : undefined,
            });
        }
        const data: Device.HistoryChartSeries['data'] = [];
        records.forEach((record, index) => {
            const value = getHistoryPoint(record, point);
            if (!value || !Number.isFinite(times[index])) return;
            const sample = readHistorySample(value);
            data.push([times[index], sample && sample.kind !== 'text' ? sample.value : null]);
        });
        return { point, axisIndex, data };
    });
    return { axes, series };
};
/** 在按上报时间升序的序列中二分查找该时刻的样本；该次上报不含此点位时返回 undefined。 */
export const getHistoryChartValue = (data: Device.HistoryChartSeries['data'], time: number) => {
    let low = 0;
    let high = data.length - 1;
    while (low <= high) {
        const middle = (low + high) >> 1;
        const sampleTime = data[middle][0];
        if (sampleTime === time) return data[middle];
        if (sampleTime < time) low = middle + 1;
        else high = middle - 1;
    }
    return undefined;
};

/** 实时推送维护的快照缓存；写入后由服务端推送更新，不做失效。 */
const deviceKeys = createQueryKeys('devices');
const deviceRealtimeSnapshotKey = [...deviceKeys.all, 'realtime'] as const;
const groupKeys = createQueryKeys('device-groups');
/** HTTP 按需查询缓存；写入成功后失效。 */
const deviceQueryKeys = createQueryKeys('device-queries');
const shareKeys = {
    all: ['device-shares'] as const,
    list: (kind: 'device' | 'group', id: string) => ['device-shares', kind, id, 'list'] as const,
    targets: (kind: 'device' | 'group', id: string) =>
        ['device-shares', kind, id, 'targets'] as const,
};

const buildDeviceGroupTree = (items: DeviceGroup.TreeItem[]) => {
    const map = new Map<string, DeviceGroup.TreeItem>();
    const roots: DeviceGroup.TreeItem[] = [];
    for (const item of items) map.set(item.id, { ...item, children: [] });
    for (const item of map.values()) {
        const parent = item.parent_id ? map.get(item.parent_id) : undefined;
        if (parent) parent.children?.push(item);
        else roots.push(item);
    }
    return roots;
};
export function useDeviceList(options?: { enabled?: boolean }) {
    return useSnapshotQuery({
        queryKey: deviceKeys.lists(),
        queryFn: () => api.getDeviceList(),
        placeholderData: keepPreviousData,
        enabled: options?.enabled ?? true,
    });
}
export function useDeviceConfigurationList(options?: { enabled?: boolean }) {
    return useQuery({
        queryKey: [...deviceQueryKeys.all, 'configuration-list'],
        queryFn: ({ signal }) => api.queryDeviceList(signal),
        enabled: options?.enabled ?? true,
        staleTime: 0,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
}
export function useDeviceOptions(options?: { enabled?: boolean }) {
    return useQuery({
        queryKey: deviceQueryKeys.options(),
        queryFn: ({ signal }) => api.getDeviceOptions(signal),
        enabled: options?.enabled ?? true,
        refetchOnWindowFocus: false,
    });
}
/** 按需加载设备详情（如下发要素），每次调用都向服务端取最新数据并合并并发请求。 */
export function useDeviceDetailLoader() {
    const client = useQueryClient();
    return useCallback(
        (id: string) =>
            client.fetchQuery({
                queryKey: deviceQueryKeys.detail(id),
                queryFn: ({ signal }) => api.getDeviceDetail(id, signal),
                staleTime: 0,
            }),
        [client]
    );
}
export function useDeviceRealtimeSnapshot(options?: { enabled?: boolean }) {
    return useSnapshotQuery({
        queryKey: deviceRealtimeSnapshotKey,
        queryFn: () => api.getDeviceRealtimeSnapshot(),
        placeholderData: keepPreviousData,
        enabled: options?.enabled ?? true,
    });
}
export function useDeviceHistory(
    deviceId: string | undefined,
    query: Device.HistoryRecordQuery,
    enabled = true
) {
    return useQuery({
        queryKey: [...deviceQueryKeys.all, 'history', deviceId ?? '', query],
        queryFn: ({ signal }) => api.getDeviceHistory(deviceId as string, query, signal),
        enabled: Boolean(deviceId) && enabled,
        refetchOnWindowFocus: false,
    });
}
/**
 * 曲线视图按时间范围加载全部历史记录。服务端超限等 4xx 结果确定，不重试；
 * 弹窗关闭后立即释放大批量记录缓存。
 */
export function useDeviceHistoryRange(
    deviceId: string | undefined,
    range: Device.HistoryRange,
    enabled = true
) {
    return useQuery({
        queryKey: [...deviceQueryKeys.all, 'history-range', deviceId ?? '', range],
        queryFn: ({ signal }) => api.getDeviceHistoryRange(deviceId as string, range, signal),
        enabled: Boolean(deviceId) && enabled,
        refetchOnWindowFocus: false,
        gcTime: 0,
        retry: (failureCount, error) =>
            failureCount < 1 && !(error instanceof HttpRequestError && error.status < 500),
    });
}
export function useDeviceSave() {
    return useSaveMutation<
        Device.CreateDto & {
            id?: string;
        },
        Device.CreateDto,
        Device.UpdateDto
    >({
        createFn: api.createDevice,
        updateFn: api.updateDevice,
        toUpdatePayload: ({ id: _id, ...data }) => data,
        createMessage: '创建成功',
        updateMessage: '更新成功',
        invalidateKeys: [deviceQueryKeys.all],
    });
}
export function useDeviceDelete() {
    return useMutationWithMessage({
        mutationFn: api.removeDevice,
        successMessage: '删除成功',
        invalidateKeys: [deviceQueryKeys.all],
    });
}
export function useDeviceReorder() {
    return useMutationWithMessage({
        mutationFn: api.reorderDevices,
        invalidateKeys: [deviceQueryKeys.all],
    });
}
export function useDeviceCommand() {
    return useMutationWithMessage({
        mutationFn: ({ deviceId, data }: { deviceId: string; data: Device.Command }) =>
            api.createDeviceCommand(deviceId, data),
        errorMessage: (error) => error.message,
    });
}
/** 同一 commands 频道切换批次时，旧快照仍可能在途。每个预期 ID 必须恰好出现一次。 */
export function matchesDeviceCommandBatch(
    commandIds: readonly string[],
    result: Device.CommandStatusesResult
) {
    if (!commandIds.length || result.statuses.length !== commandIds.length) return false;
    const remaining = new Set(commandIds);
    return result.statuses.every(({ command_id }) => remaining.delete(command_id));
}
export function useDeviceCommandResults(commandIds: string[], enabled: boolean) {
    return useSnapshotQuery({
        queryKey: [...deviceKeys.all, 'command-results', commandIds],
        streamKey: commandIds,
        queryFn: () => {
            const stream = api.getDeviceCommandStatuses(commandIds);
            return stream.filter((result) => matchesDeviceCommandBatch(commandIds, result));
        },
        enabled: enabled && commandIds.length > 0,
    });
}
export function summarizeDeviceCommandResult(result: Device.CommandStatusesResult) {
    const failed = result.statuses.find((state) =>
        ['FAILED', 'REJECTED', 'UNKNOWN', 'READBACK_MISMATCH'].includes(state.status)
    );
    if (failed) {
        const reason = failed.reason?.toLowerCase() ?? '';
        const message =
            failed.status === 'UNKNOWN'
                ? reason.includes('write_ack_missing')
                    ? '未收到写入应答，指令可能已执行；请核对设备状态，勿直接重发'
                    : reason.includes('readback')
                      ? '回读未能确认最终设备状态，请核对设备状态，勿直接重发'
                      : '指令结果未知，请核对设备状态，勿直接重发'
                : failed.status === 'READBACK_MISMATCH'
                  ? '回读值与目标不一致，请核对设备状态'
                  : failed.reason || '设备执行指令失败';
        return { failed: true, message };
    }
    if (
        result.statuses.length > 0 &&
        result.statuses.every((status) => status.reason === 'mqtt_broker_acknowledged')
    ) {
        return {
            failed: false,
            message: '控制消息已送达 Broker；设备执行结果需等待设备回执',
        };
    }
    const actualValues = result.statuses.flatMap((status) => status.actual_values ?? []);
    return {
        failed: false,
        message: actualValues.length
            ? `设备执行成功，回读：${actualValues.map((actual) => `${actual.name || actual.element_id}=${actual.value}${actual.unit || ''}`).join('，')}`
            : '设备执行成功，已收到应答',
    };
}
export function useDeviceShares(
    deviceId?: string,
    options?: {
        enabled?: boolean;
    }
) {
    return useQuery({
        queryKey: shareKeys.list('device', deviceId ?? ''),
        queryFn: ({ signal }) => api.getDeviceShares(deviceId as string, signal),
        enabled: !!deviceId && (options?.enabled ?? true),
        refetchOnWindowFocus: false,
    });
}
export function useDeviceShareTargets(
    deviceId?: string,
    options?: {
        enabled?: boolean;
    }
) {
    return useQuery({
        queryKey: shareKeys.targets('device', deviceId ?? ''),
        queryFn: ({ signal }) => api.getDeviceShareTargets(deviceId as string, signal),
        enabled: !!deviceId && (options?.enabled ?? true),
        refetchOnWindowFocus: false,
    });
}
export function useReplaceDeviceShares() {
    return useMutationWithMessage({
        mutationFn: ({ deviceId, data }: { deviceId: string; data: Device.ReplaceSharesDto }) =>
            api.replaceDeviceShares(deviceId, data),
        successMessage: '设备分享已更新',
        invalidateKeys: [shareKeys.all, deviceQueryKeys.all],
    });
}
export function useDeviceGroupShares(
    groupId?: string,
    options?: {
        enabled?: boolean;
    }
) {
    return useQuery({
        queryKey: shareKeys.list('group', groupId ?? ''),
        queryFn: ({ signal }) => api.getDeviceGroupShares(groupId as string, signal),
        enabled: !!groupId && (options?.enabled ?? true),
        refetchOnWindowFocus: false,
    });
}
export function useDeviceGroupShareTargets(
    groupId?: string,
    options?: {
        enabled?: boolean;
    }
) {
    return useQuery({
        queryKey: shareKeys.targets('group', groupId ?? ''),
        queryFn: ({ signal }) => api.getDeviceGroupShareTargets(groupId as string, signal),
        enabled: !!groupId && (options?.enabled ?? true),
        refetchOnWindowFocus: false,
    });
}
export function useReplaceDeviceGroupShares() {
    return useMutationWithMessage({
        mutationFn: ({ groupId, data }: { groupId: string; data: Device.ReplaceSharesDto }) =>
            api.replaceDeviceGroupShares(groupId, data),
        successMessage: '设备分组分享已更新',
        invalidateKeys: [shareKeys.all, deviceQueryKeys.all],
    });
}
export function useDeviceGroupTreeWithCount(options?: { enabled?: boolean }) {
    return useSnapshotQuery({
        queryKey: [...groupKeys.all, 'tree-count'],
        queryFn: () => api.getDeviceGroupsWithCount().map(buildDeviceGroupTree),
        placeholderData: keepPreviousData,
        enabled: options?.enabled ?? true,
    });
}
export function useDeviceGroupSave() {
    return useSaveMutation<
        DeviceGroup.CreateDto & {
            id?: string;
        },
        DeviceGroup.CreateDto,
        DeviceGroup.UpdateDto
    >({
        createFn: api.createDeviceGroup,
        updateFn: api.updateDeviceGroup,
        toUpdatePayload: ({ id: _id, ...data }) => data,
        createMessage: '创建成功',
        updateMessage: '更新成功',
        invalidateKeys: [deviceQueryKeys.all],
    });
}
export function useDeviceGroupDelete() {
    return useMutationWithMessage({
        mutationFn: api.removeDeviceGroup,
        successMessage: '删除成功',
        invalidateKeys: [deviceQueryKeys.all],
    });
}

export function useDeviceDebug(id: string, open: boolean) {
    const packets = useSnapshotQuery({
        queryKey: ['device-debug-packets', id],
        streamKey: id,
        queryFn: () => getDebugPackets(id),
        structuralSharing: retainNewerRecords,
        enabled: open,
    });
    const toggle = useMutationWithMessage({
        mutationFn: (enabled: boolean) => saveDebugSwitch(id, enabled),
        successMessage: '调试设置已保存',
        invalidateKeys: [deviceQueryKeys.all],
    });
    return { packets, toggle };
}
