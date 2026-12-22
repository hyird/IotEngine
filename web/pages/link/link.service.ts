import { type UseQueryOptions, useQuery } from '@tanstack/react-query';
import { fetchAllPages } from '@/utils/pagination';
import { createQueryKeys } from '@/utils/query';
import { queryList } from './link.api';
import type { Link } from './link.types';

const keys = createQueryKeys('links');
/** `list` 与 `debug` 是 SSE 快照缓存，只随推送更新；写入后只失效 HTTP 查询。 */
export const linkQueryKeys = {
    list: (params?: Link.Query) => [...keys.lists(), params] as const,
    debug: (id: string) => [...keys.all, 'debug', id] as const,
    enums: [...keys.all, 'enums'] as const,
    publicIp: [...keys.all, 'public-ip'] as const,
    options: keys.options(),
};
const LINK_OPTIONS_PAGE_SIZE = 100;

export function useLinkOptions(
    options?: Omit<UseQueryOptions<Link.Item[]>, 'queryKey' | 'queryFn'>
) {
    return useQuery({
        queryKey: linkQueryKeys.options,
        queryFn: ({ signal }) =>
            fetchAllPages(LINK_OPTIONS_PAGE_SIZE, (page, pageSize) =>
                queryList({ page, pageSize }, signal)
            ),
        ...options,
        enabled: options?.enabled ?? true,
    });
}
