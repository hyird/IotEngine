import { useState } from 'react';
import { useDebounceFn } from '@/hooks/use_debounce_fn';
import { useLinkList, usePublicIp } from './list.service';

export function useLinkOverview(canQuery: boolean) {
    const [keyword, setKeyword] = useState('');
    const [pagination, setPagination] = useState({ page: 1, pageSize: 10 });
    const doSearch = (value: string) => {
        setKeyword(value);
        setPagination((current) => ({ ...current, page: 1 }));
    };
    const { run: debouncedSearch } = useDebounceFn(doSearch, 300);
    const { data: publicIp } = usePublicIp({ enabled: canQuery });
    const listParams = { ...pagination, keyword: keyword || undefined };
    const list = useLinkList(listParams, { enabled: canQuery });
    return { list, publicIp, pagination, setPagination, doSearch, debouncedSearch };
}
