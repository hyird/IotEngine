import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { deleteDtuChannel, observeDtuChannels, saveDtuChannel } from '../edge_node.api';
import type { Edge } from '../edge_node.types';
import { edgeLiveQueryKeys } from '../edge_node.types';

export const useDtuChannels = (nodeId?: string, enabled = true) =>
    useSnapshotQuery({
        queryKey: edgeLiveQueryKeys.dtu(nodeId),
        streamKey: nodeId ?? null,
        queryFn: () => observeDtuChannels(nodeId ?? ''),
        enabled: enabled && Boolean(nodeId),
    });
// DTU channels are pushed over SSE after each write; there is no HTTP cache to invalidate.
export const useDtuSave = (id: string) =>
    useMutationWithMessage({
        mutationFn: (data: Edge.DtuChannel) => saveDtuChannel(id, data),
        successMessage: '透传配置已保存并提交下发',
    });
export const useDtuDelete = (id: string) =>
    useMutationWithMessage({
        mutationFn: (channelId: string) => deleteDtuChannel(id, channelId),
        successMessage: '透传通道已删除并提交下发',
    });
