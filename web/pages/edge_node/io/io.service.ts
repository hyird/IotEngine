import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { controlIo, observeIoState } from '../edge_node.api';
import type { Edge } from '../edge_node.types';
import { edgeLiveQueryKeys } from '../edge_node.types';

export const useEdgeIo = (nodeId?: string, enabled = true) =>
    useSnapshotQuery({
        queryKey: edgeLiveQueryKeys.io(nodeId),
        streamKey: nodeId ?? null,
        queryFn: () => observeIoState(nodeId ?? ''),
        enabled: enabled && Boolean(nodeId),
    });
export const useIoControl = (id: string) =>
    useMutationWithMessage({
        mutationFn: (data: Edge.IoControl) => controlIo(id, data),
        successMessage: 'IO 控制已提交，请以执行结果和实时状态为准',
    });
