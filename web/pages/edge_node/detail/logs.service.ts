import { useMutation } from '@tanstack/react-query';
import { useEffect } from 'react';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { captureLogs, getLogs, setLogLevel } from '../edge_node.api';
import type { Edge } from '../edge_node.types';
import { edgeLiveQueryKeys, edgeQueryKeys } from '../edge_node.types';

export function useLogSnapshot(id: string, logs: Edge.LogsQuery, enabled: boolean) {
    const stream = useSnapshotQuery({
        queryKey: edgeLiveQueryKeys.logs(id, logs),
        streamKey: [id, logs],
        queryFn: () => getLogs(id, logs),
        enabled,
    });
    const {
        mutate: capture,
        error: captureError,
        isPending,
    } = useMutation({ mutationFn: captureLogs });
    // A filter change only changes the live scope, not the node's capture request.
    useEffect(() => {
        if (enabled) capture(id);
    }, [capture, enabled, id]);
    const streamError = stream.error ?? stream.connectionError;
    return {
        lines: stream.data?.lines,
        loading: stream.isFetching || isPending,
        error: enabled ? (streamError ?? captureError) : null,
        refresh: async () => {
            if (!enabled) return;
            if (streamError && (await stream.refetch()).isError) return;
            capture(id);
        },
    };
}

export function useSetEdgeLogLevel() {
    return useMutationWithMessage({
        mutationFn: (value: { id: string; data: Edge.LogLevelDto }) =>
            setLogLevel(value.id, value.data),
        successMessage: '日志等级已下发',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
