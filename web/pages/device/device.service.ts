import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { useMutationWithMessage, useSaveMutation } from '@/hooks/use_mutation';
import { createQueryKeys } from '@/utils/query';
import * as api from './device.api';
import type { Device } from './device.types';

/** 实时推送维护的快照缓存；写入后由服务端推送更新，不做失效。 */
export const deviceKeys = createQueryKeys('devices');
/** HTTP 按需查询缓存；写入成功后失效。 */
export const deviceQueryKeys = createQueryKeys('device-queries');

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
