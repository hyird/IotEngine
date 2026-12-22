import { keepPreviousData } from '@tanstack/react-query';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { retainNewerRecords } from '@/utils/versioned_records';
import * as api from '../device.api';
import { deviceKeys, deviceQueryKeys } from '../device.service';

const deviceRealtimeSnapshotKey = [...deviceKeys.all, 'realtime'] as const;

export function useDeviceList(options?: { enabled?: boolean }) {
    return useSnapshotQuery({
        queryKey: deviceKeys.lists(),
        queryFn: () => api.getDeviceList(),
        placeholderData: keepPreviousData,
        enabled: options?.enabled ?? true,
    });
}

export function useDeviceRealtimeSnapshot(options?: { enabled?: boolean }) {
    return useSnapshotQuery({
        queryKey: deviceRealtimeSnapshotKey,
        queryFn: () => api.getDeviceRealtimeSnapshot(),
        placeholderData: keepPreviousData,
        enabled: options?.enabled ?? true,
    });
}

export function useDeviceReorder() {
    return useMutationWithMessage({
        mutationFn: api.reorderDevices,
        invalidateKeys: [deviceQueryKeys.all],
    });
}

export function useDeviceDebug(id: string, open: boolean) {
    const packets = useSnapshotQuery({
        queryKey: ['device-debug-packets', id],
        streamKey: id,
        queryFn: () => api.getDebugPackets(id),
        structuralSharing: retainNewerRecords,
        enabled: open,
    });
    const toggle = useMutationWithMessage({
        mutationFn: (enabled: boolean) => api.setDebug(id, enabled),
        successMessage: '调试设置已保存',
        invalidateKeys: [deviceQueryKeys.all],
    });
    return { packets, toggle };
}
