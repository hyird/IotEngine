import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import {
    deleteEnrollment,
    observeEdgeDetail,
    setEnrollment,
    syncDeviceConfig,
} from '../edge_node.api';
import { edgeLiveQueryKeys, edgeQueryKeys } from '../edge_node.types';

export const useEdgeDetail = (nodeId?: string) =>
    useSnapshotQuery({
        queryKey: edgeLiveQueryKeys.detail(nodeId),
        streamKey: nodeId ?? null,
        queryFn: () => observeEdgeDetail(nodeId ?? ''),
        enabled: Boolean(nodeId),
    });
export function useEnrollmentMutation() {
    return useMutationWithMessage({
        mutationFn: (value: { id: string; status: 'approved'; name?: string }) =>
            setEnrollment(value.id, value.status, value.name),
        successMessage: '注册状态已更新',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
export function useEdgeDeleteMutation() {
    return useMutationWithMessage({
        mutationFn: deleteEnrollment,
        successMessage: '注册申请已删除，节点需要重新注册',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
export function useDeviceConfigSyncMutation() {
    return useMutationWithMessage({
        mutationFn: syncDeviceConfig,
        successMessage: '设备配置已生成并下发',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
