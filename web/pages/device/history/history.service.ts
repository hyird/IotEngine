import { useQuery } from '@tanstack/react-query';
import { HttpRequestError } from '@/lib/http';
import * as api from '../device.api';
import { deviceQueryKeys } from '../device.service';
import type { Device } from '../device.types';

const retryHistory = (failureCount: number, error: Error) =>
    failureCount < 1 && !(error instanceof HttpRequestError && error.status < 500);

export function useDeviceHistory(
    deviceId: string | undefined,
    query: Device.HistoryRecordQuery,
    enabled = true
) {
    return useQuery({
        queryKey: [...deviceQueryKeys.all, 'history', deviceId ?? '', query],
        queryFn: ({ signal }) => api.getDeviceHistory(deviceId as string, query, signal),
        retry: retryHistory,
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
        retry: retryHistory,
    });
}
