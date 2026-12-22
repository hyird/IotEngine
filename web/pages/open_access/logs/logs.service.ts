import { useQuery } from '@tanstack/react-query';
import { getLogs } from '../open_access.api';
import { accessQueryKeys } from '../open_access.service';
import type { Access } from '../open_access.types';

export const useOpenLogs = (query: Access.LogQuery, options?: { enabled?: boolean }) =>
    useQuery({
        queryKey: [...accessQueryKeys.logs, query],
        queryFn: ({ signal }) => getLogs(query, signal),
        enabled: options?.enabled ?? true,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
