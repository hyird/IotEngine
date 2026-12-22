import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { getList, getPublicIp, remove } from '../link.api';
import { linkQueryKeys } from '../link.service';
import type { Link } from '../link.types';

export function useLinkList(params?: Link.Query, options?: { enabled?: boolean }) {
    return useSnapshotQuery({
        queryKey: linkQueryKeys.list(params),
        queryFn: () => getList(params),
        placeholderData: keepPreviousData,
        enabled: options?.enabled ?? true,
    });
}
export function usePublicIp(options?: { enabled?: boolean }) {
    return useQuery({
        queryKey: linkQueryKeys.publicIp,
        queryFn: ({ signal }) => getPublicIp(signal),
        enabled: options?.enabled ?? true,
        staleTime: 5 * 60 * 1000,
        retry: false,
    });
}
export function useLinkDelete() {
    return useMutationWithMessage({
        mutationFn: remove,
        successMessage: '删除成功',
        invalidateKeys: [linkQueryKeys.options],
    });
}
