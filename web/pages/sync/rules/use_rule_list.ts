import { App } from 'antd';
import { useState } from 'react';
import { useDebounceFn } from '@/hooks/use_debounce_fn';
import { useSyncRuleDelete, useSyncRuleList, useSyncRuleSave } from '../sync.service';
import type { Sync } from '../sync.types';
import { toRuleDto } from './rule_payload';

export function useRuleList(canQuery: boolean) {
    const [keyword, setKeyword] = useState('');
    const [pagination, setPagination] = useState({ page: 1, pageSize: 20 });
    const { modal } = App.useApp();
    const { run: search } = useDebounceFn((value: string) => {
        setKeyword(value.trim());
        setPagination((current) => ({ ...current, page: 1 }));
    }, 300);
    const query = useSyncRuleList(
        { ...pagination, keyword: keyword || undefined },
        { enabled: canQuery }
    );
    const toggle = useSyncRuleSave();
    const remove = useSyncRuleDelete();

    const toggleStatus = (rule: Sync.RuleItem, enabled: boolean) => {
        toggle.mutate({
            ...toRuleDto(rule),
            status: enabled ? 'enabled' : 'disabled',
            id: rule.id,
        });
    };
    const confirmDelete = (rule: Sync.RuleItem) => {
        modal.confirm({
            title: `确认删除同步规则「${rule.name}」吗？`,
            content: '删除后源点位变化将不再写入目标点位。',
            okButtonProps: { danger: true },
            onOk: () => remove.mutateAsync(rule.id),
        });
    };
    return {
        query,
        pagination,
        setPagination,
        search,
        toggleStatus,
        confirmDelete,
        togglingId: toggle.isPending ? toggle.variables?.id : undefined,
    };
}
