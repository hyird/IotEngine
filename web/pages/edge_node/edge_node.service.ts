import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { fetchAllPages } from '@/utils/pagination';
import { getEdgeDetail, queryEdgeList } from './edge_node.api';
import { edgeQueryKeys } from './edge_node.types';

export const queryEdgeSelectionList = (signal?: AbortSignal) =>
    fetchAllPages(100, (page, pageSize) => queryEdgeList({ page, pageSize }, signal));
export const useEdgeSelectionList = (enabled: boolean) =>
    useQuery({
        queryKey: edgeQueryKeys.selection(),
        queryFn: ({ signal }) => queryEdgeSelectionList(signal),
        enabled,
        staleTime: 0,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
export const useEdgeConfigurationDetail = (nodeId?: string) =>
    useQuery({
        queryKey: edgeQueryKeys.configuration(nodeId),
        queryFn: ({ signal }) => getEdgeDetail(nodeId ?? '', signal),
        enabled: Boolean(nodeId),
        refetchOnWindowFocus: false,
    });
/** Reads the current reported configuration of a node over HTTP, sharing its query cache. */
export function useFetchEdgeConfiguration() {
    const client = useQueryClient();
    return useCallback(
        (nodeId: string) =>
            client.fetchQuery({
                queryKey: edgeQueryKeys.configuration(nodeId),
                queryFn: ({ signal }) => getEdgeDetail(nodeId, signal),
            }),
        [client]
    );
}
