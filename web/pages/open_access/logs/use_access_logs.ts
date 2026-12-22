import { useState } from 'react';
import type { TablePaginationConfig } from '@/components/ui/data_table';
import type { Access } from '../open_access.types';
import { useOpenLogs } from './logs.service';

export function useAccessLogs(active: boolean) {
    const [keyword, setKeyword] = useState('');
    const [logQuery, setLogQuery] = useState<Access.LogQuery>({ page: 1, pageSize: 20 });
    const query = useOpenLogs(logQuery, { enabled: active });
    const updateLogQuery = (patch: Partial<Access.LogQuery>) => {
        setLogQuery((previous) => ({ ...previous, ...patch, page: 1 }));
    };
    const handleLogTableChange = (pagination: TablePaginationConfig) => {
        setLogQuery((previous) => ({
            ...previous,
            page: pagination.current ?? Number(previous.page ?? 1),
            pageSize: pagination.pageSize ?? Number(previous.pageSize ?? 20),
        }));
    };
    function reset() {
        setKeyword('');
        setLogQuery({ page: 1, pageSize: Number(logQuery.pageSize ?? 20) });
    }
    return { keyword, setKeyword, query, logQuery, updateLogQuery, handleLogTableChange, reset };
}
