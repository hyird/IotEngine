import request from '@/lib/http';
import { createScopedSseSnapshotStream } from '@/lib/snapshot_request';
import { SnapshotStream } from '@/lib/snapshot_stream';
import type { DebugAcquisition } from '@/types/packet_debug';
import type { PaginatedResult } from '@/types/pagination';
import { createUuid } from '@/utils/uuid';
import {
    deviceCommandSchema,
    deviceDebugSchema,
    deviceIdSchema,
    reorderDevicesSchema,
    replaceDeviceSharesSchema,
    saveDeviceGroupSchema,
    saveDeviceSchema,
} from './device.schema';
import type { Device, DeviceGroup } from './device.types';

export const setDebug = (id: string, enabled: boolean) =>
    request.put<void>(
        `/v1/devices/${deviceIdSchema.parse(id)}/debug`,
        deviceDebugSchema.parse({ enabled })
    );
const commandIdsParam = (commandIds: readonly string[]) => {
    const ids = [...new Set(commandIds.map((id) => deviceIdSchema.parse(id)))].sort();
    if (ids.length > 256) throw new Error('单次最多订阅 256 条指令');
    return ids.join(',');
};
export const getDebugPackets = (id: string) =>
    createScopedSseSnapshotStream<DebugAcquisition[]>(
        '/v1/devices/events',
        { debugDeviceId: deviceIdSchema.parse(id) },
        'packets'
    );
export const getDeviceList = () =>
    createScopedSseSnapshotStream<PaginatedResult<Device.Overview>>(
        '/v1/devices/events',
        undefined,
        'devices'
    );
export const queryDeviceList = (signal?: AbortSignal) =>
    request.get<PaginatedResult<Device.Overview>>('/v1/devices', { signal });
export const getDeviceRealtimeSnapshot = () =>
    createScopedSseSnapshotStream<PaginatedResult<Device.RealtimeSnapshot>>(
        '/v1/devices/events',
        undefined,
        'realtime'
    );
export const getDeviceOptions = (signal?: AbortSignal) =>
    request.get<Device.Option[]>('/v1/devices/options', { signal });
export const getDeviceDetail = (id: string, signal?: AbortSignal) =>
    request.get<Device.Overview>(`/v1/devices/${deviceIdSchema.parse(id)}`, {
        signal,
        _silent: true,
    });
export const getDeviceHistory = (
    id: string,
    query: Device.HistoryRecordQuery,
    signal?: AbortSignal
) =>
    request.get<PaginatedResult<Device.HistoryRecord>>(
        `/v1/devices/${deviceIdSchema.parse(id)}/history`,
        { params: { ...query }, signal }
    );
/** 不分页：按上报时间升序返回范围内全部记录；超出服务端上限时以 400 拒绝，错误由曲线视图就地展示。 */
export const getDeviceHistoryRange = (
    id: string,
    range: Device.HistoryRange,
    signal?: AbortSignal
) =>
    request.get<PaginatedResult<Device.HistoryRecord>>(
        `/v1/devices/${deviceIdSchema.parse(id)}/history`,
        { params: { startTime: range.startTime, endTime: range.endTime }, signal, _silent: true }
    );
export const createDevice = (data: Device.CreateDto) =>
    request.post<void>('/v1/devices', saveDeviceSchema.parse(data));
export const updateDevice = (id: string, data: Device.UpdateDto) =>
    request.put<void>(`/v1/devices/${deviceIdSchema.parse(id)}`, saveDeviceSchema.parse(data));
export const removeDevice = (id: string) =>
    request.delete<void>(`/v1/devices/${deviceIdSchema.parse(id)}`);
export const reorderDevices = (data: Device.ReorderDto) =>
    request.put<void>('/v1/devices/order', reorderDevicesSchema.parse(data));
export const createDeviceCommand = (id: string, data: Device.Command) =>
    request.post<Device.CommandCreateResult>(
        `/v1/devices/${deviceIdSchema.parse(id)}/commands`,
        {
            ...deviceCommandSchema.parse(data),
            idempotency_key: data.idempotency_key ?? createUuid(),
        },
        { _silent: true }
    );
export const getDeviceCommandStatuses = (commandIds: string[]) => {
    if (!commandIds.length)
        return SnapshotStream.value<Device.CommandStatusesResult>({ complete: true, statuses: [] });
    return createScopedSseSnapshotStream<Device.CommandStatusesResult>(
        '/v1/devices/events',
        { commandIds: commandIdsParam(commandIds) },
        'commands'
    );
};
export const getDeviceShares = (id: string, signal?: AbortSignal) =>
    request.get<Device.ShareItem[]>(`/v1/devices/${deviceIdSchema.parse(id)}/shares`, { signal });
export const getDeviceShareTargets = (id: string, signal?: AbortSignal) =>
    request.get<Device.ShareTarget[]>(`/v1/devices/${deviceIdSchema.parse(id)}/share-targets`, {
        signal,
    });
export const replaceDeviceShares = (id: string, data: Device.ReplaceSharesDto) =>
    request.put<void>(
        `/v1/devices/${deviceIdSchema.parse(id)}/shares`,
        replaceDeviceSharesSchema.parse(data)
    );
export const getDeviceGroupsWithCount = () =>
    createScopedSseSnapshotStream<DeviceGroup.TreeItem[]>(
        '/v1/devices/events',
        undefined,
        'groups'
    );
export const createDeviceGroup = (data: DeviceGroup.CreateDto) =>
    request.post<void>('/v1/devices/groups', saveDeviceGroupSchema.parse(data));
export const updateDeviceGroup = (id: string, data: DeviceGroup.UpdateDto) =>
    request.put<void>(
        `/v1/devices/groups/${deviceIdSchema.parse(id)}`,
        saveDeviceGroupSchema.parse(data)
    );
export const removeDeviceGroup = (id: string) =>
    request.delete<void>(`/v1/devices/groups/${deviceIdSchema.parse(id)}`);
export const getDeviceGroupShares = (id: string, signal?: AbortSignal) =>
    request.get<Device.ShareItem[]>(`/v1/devices/groups/${deviceIdSchema.parse(id)}/shares`, {
        signal,
    });
export const getDeviceGroupShareTargets = (id: string, signal?: AbortSignal) =>
    request.get<Device.ShareTarget[]>(
        `/v1/devices/groups/${deviceIdSchema.parse(id)}/share-targets`,
        { signal }
    );
export const replaceDeviceGroupShares = (id: string, data: Device.ReplaceSharesDto) =>
    request.put<void>(
        `/v1/devices/groups/${deviceIdSchema.parse(id)}/shares`,
        replaceDeviceSharesSchema.parse(data)
    );
