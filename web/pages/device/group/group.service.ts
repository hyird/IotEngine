import { keepPreviousData } from '@tanstack/react-query';
import { useMutationWithMessage, useSaveMutation } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { createQueryKeys } from '@/utils/query';
import * as api from '../device.api';
import { deviceQueryKeys } from '../device.service';
import type { DeviceGroup } from '../device.types';

const groupKeys = createQueryKeys('device-groups');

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
