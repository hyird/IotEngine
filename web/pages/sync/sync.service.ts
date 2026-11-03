import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { useMutationWithMessage, useSaveMutation } from '@/hooks/use_mutation';
import { HttpRequestError } from '@/lib/http';
import { validateProtocolExpression } from '../protocol/protocol.service';
import { createQueryKeys } from '@/utils/query';
import * as syncApi from './sync.api';
import { SYNC_FORMULA_VARIABLES } from './sync.schema';
import type { Sync } from './sync.types';

const keys = createQueryKeys('sync');
export const syncKeys = {
    ruleLists: keys.lists(),
    rules: (params: Sync.RuleQuery) => [...keys.lists(), params] as const,
    points: (deviceId: string) => [...keys.all, 'points', deviceId] as const,
};

export function useSyncRuleList(params: Sync.RuleQuery, options?: { enabled?: boolean }) {
    return useQuery({
        queryKey: syncKeys.rules(params),
        queryFn: ({ signal }) => syncApi.getRules(params, signal),
        placeholderData: keepPreviousData,
        enabled: options?.enabled ?? true,
    });
}
export function useSyncPoints(deviceId: string | undefined, options?: { enabled?: boolean }) {
    return useQuery({
        queryKey: syncKeys.points(deviceId ?? ''),
        queryFn: ({ signal }) => syncApi.getPoints(deviceId ?? '', signal),
        enabled: !!deviceId && (options?.enabled ?? true),
        refetchOnWindowFocus: false,
    });
}
export function useSyncRuleSave() {
    return useSaveMutation<Sync.RuleDto & { id?: string }, Sync.RuleDto, Sync.RuleDto>({
        createFn: syncApi.createRule,
        updateFn: syncApi.updateRule,
        toUpdatePayload: ({ id: _id, ...data }) => data,
        createMessage: '创建成功',
        updateMessage: '更新成功',
        invalidateKeys: [syncKeys.ruleLists],
    });
}
export function useSyncRuleDelete() {
    return useMutationWithMessage({
        mutationFn: syncApi.deleteRule,
        successMessage: '删除成功',
        invalidateKeys: [syncKeys.ruleLists],
    });
}

/**
 * 用后端表达式解析器校验同步公式（validate-expression）。只有公式被拒绝（400）才抛出；
 * 无协议查询权限或网络错误不阻止编辑，保存接口仍做最终校验。
 */
export async function validateSyncFormula(expression: string, signal?: AbortSignal): Promise<void> {
    try {
        await validateProtocolExpression(expression, SYNC_FORMULA_VARIABLES, signal);
    } catch (error) {
        if (error instanceof HttpRequestError && error.status === 400) throw error;
    }
}
